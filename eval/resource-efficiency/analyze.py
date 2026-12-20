#!/usr/bin/env python3
"""Derive metrics from measured guest records; never synthesize observations."""
import argparse,csv,gzip,json,math,pathlib,statistics
from codec import lines
from functools import lru_cache

def percentile(xs,p):
    x=sorted(xs); q=(len(x)-1)*p; i=int(q)
    return x[i]+(x[min(i+1,len(x)-1)]-x[i])*(q-i) if x else None

@lru_cache(None)
def expected(rounds):
    result=[]; mask=(1<<64)-1
    for i in range(8):
        x=(0x123456789abcdef+i)^42
        for _ in range(rounds):
            x=(x^(x<<13))&mask; x^=x>>7; x=(x^(x<<17))&mask
            x=x*0x9e3779b97f4a7c15&mask
        result.append(x)
    return result

def load(path): return json.loads(path.read_text())

def placement(cfg):
    """Server CPUs each VM may run on, from the trial's scenario.json. Trials
    recorded before the layout was saved used workload CPUs 2-9 and helper 10."""
    cores=cfg.get('cores') or dict(workload=list(range(2,10)),helper=10); w=cores['workload']
    fixed2=cfg['configuration']=='fixed2'
    return dict(hp=set(w[:2]) if fixed2 else set(w),peer={cores['helper']},
        lp=set(w[2:]) if fixed2 else (set() if cfg['configuration']=='fixed8' else set(w)))

def vm_names(cfg):
    """VM names by Fluxion id, in creation order. Two-host runs have no peer VM."""
    return ['hp','lp'] if cfg.get('peer')=='host' else ['hp','peer','lp']

def records(p):
    info=load(p/'info-start.json'); hz=info['host_tsc_freq_hz']
    offsets={}; host_peer=load(p/'scenario.json').get('peer')=='host'
    # A two-host run's peer is peer-host on the client. Its stamps are already
    # mapped to this host's TSC (offset zero), but only to within the measured
    # bound, so cross-host orderings may be off by up to that many ticks.
    skew=math.ceil(load(p/'peer-clock.json')['max_error_ns']*hz/1e9) if host_peer else 0
    for n in ['hp','lp','peer']:
        if n=='peer' and host_peer: offsets[n]={0:0}; continue
        vs=load(p/f'{n}-clocks.json')['vcpus']; offsets[n]={v['vcpu_id']:v['tsc_offset'] for v in vs}
        if len(set(offsets[n].values()))>1: raise ValueError('per-vCPU offsets differ; additional endpoint IDs required')
    off={n:next(iter(v.values())) for n,v in offsets.items()}
    rows=[];window=None
    checked=expected(load(p/'scenario.json')['rounds'])
    for l in lines(p/'peer.log'):
        if l.startswith('WINDOW,'):
            _,a,b,count,total=l.split(',');window=(int(a)+off['peer'],int(b)+off['peer'],int(count),int(total))
        elif l.startswith('HP,'):
            _,a,b,c,d,r=l.split(',',5); r=json.loads(r)
            row=dict(id=r[0],start=int(a)+off['peer'],end=int(b)+off['peer'],io_start=r[1]+off['hp'],io_end=r[3]+off['hp'],
                     compute_start=r[5]+off['hp'],compute_end=r[7]+off['hp'],responder_us=(int(d)-int(c))/hz*1e6,
                     workers=[dict(start=r[8+i*5]+off['hp'],start_vcpu=r[9+i*5],end=r[10+i*5]+off['hp'],end_vcpu=r[11+i*5],result=r[12+i*5]) for i in range(8)])
            if [x['result'] for x in row['workers']]!=checked: raise ValueError('independent host output check failed')
            order=[row[k] for k in ['start','io_start','io_end','compute_start','compute_end','end']]
            if order[1:5]!=sorted(order[1:5]) or order[0]>order[1]+skew or order[4]>order[5]+skew:
                raise ValueError('cross-component phase timestamps are not ordered')
            row['spawn_before']=[v+off['hp'] for v in r[48:56]]
            row['spawn_after']=[v+off['hp'] for v in r[56:64]]
            row['latency_us']=(row['end']-row['start'])/hz*1e6
            row['io_us']=(r[3]-r[1])/hz*1e6;row['compute_us']=(r[7]-r[5])/hz*1e6
            row['other_us']=row['latency_us']-row['io_us']-row['compute_us']
            rows.append(row)
    if window is None or len(rows)!=window[2]: raise ValueError('missing/incomplete HP record dump')
    return hz,off,window,rows

def analyze(p):
    cfg=load(p/'scenario.json'); outcome=load(p/'outcome.json')
    base=dict(path=str(p),repetition=cfg.get('repetition'),configuration=cfg['configuration'],rounds=cfg['rounds'],wait_us=cfg['wait_us'],status=outcome['status'],trace=cfg.get('trace',True),kernel_trace=cfg.get('kernel_trace',False),telemetry=cfg.get('telemetry',True))
    if outcome['status']!='complete':return base
    hz,off,w,rows=records(p)
    # The primary interval is exactly the requested duration. Preserve the last
    # crossing invocation, but report it separately and do not enlarge LP's window.
    end=w[0]+int(cfg['seconds']*hz)
    inside=[r for r in rows if r['end']<=end]
    lp=[]
    for l in lines(p/'lp.log'):
        if not l.startswith('LP,'):continue
        _,worker,a,b,av,bv,n=l.split(',')
        lp.append(dict(worker=int(worker),start=int(a)+off['lp'],end=int(b)+off['lp'],start_vcpu=int(av),end_vcpu=int(bv),rows=int(n)))
    warmed_workers={r['worker'] for r in lp if r['end']<w[0]}
    if warmed_workers!=set(range(8)): raise ValueError('LP did not prewarm all eight workers before the measurement window')
    if w[3]<=len(rows): raise ValueError('no completed HP warmup invocation')
    completed=[r for r in lp if w[0]<=r['end']<=end]
    extra=[]
    for r in inside:
        starts=sorted((x['start'],x['start_vcpu']) for x in r['workers'] if x['start']>off['hp'])
        if starts:
            more=[t for t,v in starts if v!=starts[0][1]]
            if more:extra.append((more[0]-r['compute_start'])/hz*1e6)
    samples=load(p/'samples.json');bad=[];allowed=placement(cfg);names=vm_names(cfg)
    for sample in samples:
        for vm in sample['metrics']:
            for v in vm['vcpus']:
                if v['core_id'] is not None and v['core_id'] not in allowed[names[vm['vm_id']]]:bad.append((vm['vm_id'],v['core_id']))
    harvest=[]
    if (p/'allocation.jsonl').exists():
        for line in (p/'allocation.jsonl').open():
            event=json.loads(line)
            if event.get('kind')=='harvest_event' and w[0]<=event.get('harvest_start_tsc',0)<end:harvest.append(event)
    info_start=load(p/'info-start.json');info_end=load(p/'info-end.json')
    decisions=info_end['core_policy']['lc_harvest_grants']-info_start['core_policy']['lc_harvest_grants']
    base.update(trial_lc_harvest_grant_decisions=decisions,trial_donor_restore_faults=info_end['donor_restore_fault_total']-info_start['donor_restore_fault_total'],
        core_transfers=sum(e['cores_transferred'] for e in harvest) if (p/'allocation.jsonl').exists() else None,
        transfer_zero_events=sum(e['cores_transferred']==0 for e in harvest) if (p/'allocation.jsonl').exists() else None,transfer_failures=None,
        correctness_checked=True,hp_errors=0,hp_completed=len(inside),hp_started=len(rows),hp_crossing=len(rows)-len(inside),seconds=cfg['seconds'],
        observed_window_s=(w[1]-w[0])/hz,lp_partition_completions=len(completed),lp_rows=sum(r['rows'] for r in completed),
        lp_rows_per_s=sum(r['rows'] for r in completed)/cfg['seconds'],placement_violations=len(bad),
        latency_p50_us=percentile([r['latency_us'] for r in inside],.5),
        latency_p99_us=percentile([r['latency_us'] for r in inside],.99) if len(inside)>=10000 else None,
        other_p50_us=percentile([r['other_us'] for r in inside],.5),
        io_p50_us=percentile([r['io_us'] for r in inside],.5),compute_p50_us=percentile([r['compute_us'] for r in inside],.5),
        observed_responder_p50_us=percentile([r['responder_us'] for r in inside],.5),
        worker_payload_p50_us=percentile([(x['end']-x['start'])/hz*1e6 for r in inside for x in r['workers'] if x['start']>off['hp'] and x['end']>=x['start']],.5),
        additional_vcpu_execution_bound_p50_us=percentile(extra,.5),additional_vcpu_samples=len(extra),
        p99_sufficient=len(inside)>=10000)
    with gzip.open(p/'invocations.csv.gz','wt') as f:
        fields=[k for k in rows[0] if k not in ['workers','spawn_before','spawn_after']] if rows else ['id']
        writer=csv.DictWriter(f,fieldnames=fields,extrasaction='ignore');writer.writeheader();writer.writerows(rows)
    with gzip.open(p/'lp-progress.jsonl.gz','wt') as f:
        for r in lp:f.write(json.dumps(r)+'\n')
    return base

def main():
    p=argparse.ArgumentParser();p.add_argument('root',type=pathlib.Path);a=p.parse_args()
    rows=[]
    for path in sorted(a.root.glob('*/outcome.json')):
        try: rows.append(analyze(path.parent))
        except Exception as e: rows.append(dict(path=str(path.parent),status='analysis_error',error=repr(e)))
    (a.root/'metrics.json').write_text(json.dumps(rows,indent=2)+'\n')
    fields=sorted(set().union(*(r.keys() for r in rows)))
    with (a.root/'metrics.csv').open('w') as f:
        wr=csv.DictWriter(f,fieldnames=fields);wr.writeheader();wr.writerows(rows)
    print(json.dumps(rows,indent=2))
if __name__=='__main__':main()

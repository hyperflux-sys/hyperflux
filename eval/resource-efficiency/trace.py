#!/usr/bin/env python3
"""Correlate actual KVM execution with buffered application markers."""
import argparse,bisect,json,pathlib,re
from analyze import records,load,percentile
from codec import lines

def correlate(p):
    hz,off,w,hp=records(p)
    a,b=(load(p/f'clock-{x}.json') for x in ['start','end'])
    amid=(a['raw_before_ns']+a['raw_after_ns'])/2
    bmid=(b['raw_before_ns']+b['raw_after_ns'])/2
    slope=(bmid-amid)/(b['tsc']-a['tsc'])
    uncertainty=max(a['raw_after_ns']-a['raw_before_ns'],b['raw_after_ns']-b['raw_before_ns'])/2
    if abs(slope*hz/1e9-1)>0.0001: raise ValueError('TSC/perf clock slope differs by >100 ppm')
    def ns(t):return amid+(t-a['tsc'])*slope
    names={}
    for name in ['hp','lp','peer']:
        for v in load(p/f'{name}-clocks.json')['vcpus']:names[v['host_tid']]=(name,v['vcpu_id'])
    live={}; spans={}; pattern=re.compile(r'\s*\S+\s+\d+/(\d+)\s+\[(\d+)\]\s+(\d+)\.(\d+):\s+kvm:(kvm_entry|kvm_exit):')
    for line in (p/'execution.trace').open():
        m=pattern.match(line)
        if not m:continue
        tid,cpu,sec,frac,event=m.groups();tid=int(tid);cpu=int(cpu);stamp=int(sec)*10**9+int(frac.ljust(9,'0'))
        if tid not in names:continue
        if event=='kvm_entry':live[tid]=(stamp,cpu)
        elif tid in live:
            start,core=live.pop(tid)
            if core!=cpu:raise ValueError('vCPU migrated inside KVM span')
            spans.setdefault(names[tid],[]).append((start,stamp,core))
    starts={k:[x[0] for x in v] for k,v in spans.items()}
    def core_at(name,vcpu,t):
        key=name,vcpu
        if key not in spans:return None
        index=bisect.bisect_right(starts[key],t)-1
        if index<0:return None
        lo,hi,c=spans[key][index]
        if lo+uncertainty<=t<=hi-uncertainty:return c
        return None
    events=[]; reactions=[]
    for row in hp:
        workers=[]
        for i,worker in enumerate(row['workers']):
            core=core_at('hp',worker['start_vcpu'],ns(worker['start']))
            if core is not None:workers.append((worker['start'],core,i))
        if not workers:continue
        workers.sort();additional=[x for x in workers if x[1]!=workers[0][1]]
        event=dict(id=row['id'],io_start_ns=ns(row['io_start']),io_end_ns=ns(row['io_end']),compute_start_ns=ns(row['compute_start']),compute_end_ns=ns(row['compute_end']),
            worker_executions=[dict(host_ns=ns(t),core=c,worker=i) for t,c,i in workers])
        events.append(event)
        if len(workers)==8 and additional and row['spawn_before']:
            t=additional[0][0];lo=max(0,t-row['spawn_after'][0])/hz*1e6;hi=(t-row['spawn_before'][0])/hz*1e6
            reactions.append(dict(id=row['id'],lower_us=lo,upper_us=hi))
    if not events: raise ValueError('kernel trace does not overlap measured HP worker execution')
    cfg=load(p/'scenario.json')['configuration']; violations=[]
    for (name,vcpu),vs in spans.items():
        allowed={'hp':set(range(2,4)) if cfg=='fixed2' else set(range(2,10)),'lp':set(range(4,10)) if cfg=='fixed2' else (set() if cfg=='fixed8' else set(range(2,10))),'peer':{10}}[name]
        for lo,hi,c in vs:
            if ns(w[0])<=lo<=ns(w[1]) and c not in allowed:violations.append((name,vcpu,c,lo))
    # Report an upper bound to confirmed LP useful work after HP used the
    # same physical core. A Q1 scan end proves completed useful work; KVM entry
    # alone only proves runtime execution. Censor missing scan endpoints.
    hp_ends={c:sorted(hi for (name,v),vs in spans.items() if name=='hp' for lo,hi,core in vs if core==c) for c in range(2,10)}
    recoveries=[];scan_starts=[]
    for line in lines(p/'lp.log'):
        if not line.startswith('LP,'):continue
        _,worker,lo,hi,av,bv,n=line.split(','); stamp=ns(int(hi)+off['lp'])
        first=ns(int(lo)+off['lp']);first_core=core_at('lp',int(av),first)
        if first_core is not None:
            ends=hp_ends[first_core];index=bisect.bisect_right(ends,first)-1
            if index>=0:
                last=ends[index]
                if not any(r['core']==first_core and r['last_hp_kvm_exit_ns']==last for r in scan_starts):
                    scan_starts.append(dict(core=first_core,last_hp_kvm_exit_ns=last,lp_scan_start_ns=first,upper_bound_us=(first-last)/1000))
        core=core_at('lp',int(bv),stamp)
        if core is None:continue
        ends=hp_ends[core];index=bisect.bisect_right(ends,stamp)-1
        if index>=0:
            last=ends[index]
            # Include only the first confirmed LP scan after each HP departure.
            if not any(r['core']==core and r['last_hp_kvm_exit_ns']==last for r in recoveries):
                recoveries.append(dict(core=core,last_hp_kvm_exit_ns=last,lp_scan_end_ns=stamp,upper_bound_us=(stamp-last)/1000))
    boundaries=[]
    for (name,vcpu),vs in spans.items():
        for lo,hi,c in vs:
            lo=max(lo,ns(w[0]));hi=min(hi,ns(w[1]))
            if hi>lo:boundaries.extend([(lo,1,name,c),(hi,-1,name,c)])
    current={n:{} for n in ['hp','lp','peer']};maximum={n:0 for n in current}
    for t,delta,name,c in sorted(boundaries):
        current[name][c]=current[name].get(c,0)+delta
        maximum[name]=max(maximum[name],sum(v>0 for v in current[name].values()))
    result=dict(max_simultaneous_kvm_cores=maximum,lp_scan_start_bounds=scan_starts,lp_confirmed_progress_bounds=recoveries,clock_uncertainty_ns=uncertainty,clock_slope_ns_per_cycle=slope,events=events,reactions=reactions,physical_placement_violations=violations,
        execution_spans=[dict(vm=k[0],vcpu=k[1],start_ns=a,end_ns=b,core=c) for k,vs in spans.items() for a,b,c in vs],
        demand_to_additional_core_lower_p50_us=percentile([r['lower_us'] for r in reactions],.5),
        demand_to_additional_core_upper_p50_us=percentile([r['upper_us'] for r in reactions],.5))
    (p/'correlated-trace.json').write_text(json.dumps(result)+'\n')
    print({k:v for k,v in result.items() if k not in ['events','reactions','execution_spans','lp_confirmed_progress_bounds','lp_scan_start_bounds']})
    return result
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('trial',type=pathlib.Path);correlate(p.parse_args().trial)

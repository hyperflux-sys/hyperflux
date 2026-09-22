"""Export observed runtime diagnostics separately from request latency."""
import csv
import json
from pathlib import Path


def load(path):
    try: return json.loads(path.read_text())
    except (FileNotFoundError,json.JSONDecodeError): return {}


def delta(before,after,key):
    a=before.get(key);b=after.get(key)
    return b-a if isinstance(a,(float,int)) and isinstance(b,(float,int)) and b>=a else ''


def diagnostics(snapshot):
    before=load(snapshot/'raw/packet-info-before.json')
    after=load(snapshot/'raw/packet-info-after.json')
    out={'num_vm_cores':after.get('num_vm_cores',''), 'vm_cores':json.dumps(after.get('vm_cores',[])),
         'host_tsc_freq_hz':after.get('host_tsc_freq_hz',''), 'timing_enabled':after.get('fast_pass_timing',{}).get('enabled','')}
    for key in ['slow_pass_executions','policy_plan_executions','policy_plan_decisions',
                'donor_restore_retry_total','donor_restore_recovered_total','donor_restore_fault_total']:
        out[key]=delta(before,after,key)
    for key in ['async_grant_timeouts','cancel_timeouts','backend_faults','late_activate_after_cancel']:
        out['kflux_'+key]=delta(before.get('kflux',{}),after.get('kflux',{}),key)
    bt=before.get('fast_pass_timing',{});at=after.get('fast_pass_timing',{})
    n=delta(bt,at,'slow_pass_samples');cycles=delta(bt,at,'slow_pass_cycles');hz=after.get('host_tsc_freq_hz',0)
    out['slow_pass_duration_mean_us']=cycles/n/hz*1e6 if at.get('enabled') and n and n!='' and cycles!='' and hz else ''
    # A counter delta is not an interval distribution. Keep uninstrumented endpoints absent.
    out['policy_pass_duration_us']=''
    out['policy_execution_interval_us']=''
    out['guest_demand_to_useful_execution_us']=''
    return out


def write(root,metrics):
    rows=[]
    windows=[]
    resumes=[]
    for run in metrics:
        row={k:run.get(k,'') for k in ['trial_id','attempt','workload','axis','value','status','analysis_exclusion','result_dir']}
        if run.get('snapshot'):
            snapshot=Path(run['snapshot'])
            windows.extend(dict(row, **window) for window in policy_windows(snapshot))
            resumes.extend(dict(row, **window) for window in resume_windows(snapshot))
            row.update(diagnostics(snapshot))
        rows.append(row)
    with (root/'runtime.csv').open('w',newline='') as f:
        fields=sorted({k for row in rows for k in row})
        w=csv.DictWriter(f,fields);w.writeheader();w.writerows(rows)
    with (root/'policy-timing.csv').open('w',newline='') as f:
        fields=sorted({k for row in windows for k in row}) or ['trial_id','phase','window','policy_duration_samples']
        w=csv.DictWriter(f,fields);w.writeheader();w.writerows(windows)
    with (root/'runtime-resume.csv').open('w',newline='') as f:
        fields=sorted({k for row in resumes for k in row}) or ['trial_id','phase','endpoint']
        w=csv.DictWriter(f,fields);w.writeheader();w.writerows(resumes)


def quantile(values, q):
    if not values:
        return ''
    values = sorted(values)
    position = (len(values)-1)*q
    low = int(position)
    high = min(low+1, len(values)-1)
    return values[low] + (values[high]-values[low])*(position-low)


def policy_windows(snapshot):
    """Pure allocator samples; reject cross-window intervals and warmup."""
    info = load(snapshot/'raw/packet-info-after.json')
    timing = info.get('policy_timing', {})
    hz = info.get('host_tsc_freq_hz', 0)
    if not timing.get('enabled') or hz <= 0:
        return []
    rows = []
    phases = load(snapshot/'raw/phase_windows.json').get('phases', [])
    for phase in phases:
        if not phase.get('measured'):
            continue
        begin, end = phase['start_tsc'], phase['end_tsc']
        split = min(end, begin+hz)
        for name, start, stop in [('transition', begin, split), ('settled', split, end)]:
            duration, interval = [], []
            for a,b,previous in timing.get('samples', []):
                if start <= a < stop and a <= b <= stop:
                    duration.append((b-a)/hz*1e6)
                    if start <= previous < a:
                        interval.append((a-previous)/hz*1e6)
            row = {'phase': phase['name'], 'window': name, 'stride': timing.get('stride'),
                   'dropped_samples': timing.get('dropped', ''), 'policy_duration_samples': len(duration),
                   'policy_interval_samples': len(interval)}
            for metric, values in [('policy_duration', duration), ('policy_interval', interval)]:
                row[metric+'_mean_us'] = sum(values)/len(values) if values else ''
                for label, q in [('p50', .5), ('p99', .99)]:
                    row[metric+'_'+label+'_us'] = quantile(values, q)
            rows.append(row)
    return rows


def resume_windows(snapshot):
    """Reuse the existing token/clock validator; preserve failed transfer attempts."""
    import importlib.util
    path = Path(__file__).resolve().parents[1]/'scenarios/scripts/runtime_transfer_analysis.py'
    spec = importlib.util.spec_from_file_location('runtime_transfer_analysis', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    telemetry = snapshot/'raw/telemetry.jsonl'
    if not telemetry.exists():
        return []
    records = []
    malformed = 0
    for line in telemetry.open():
        try:
            record = json.loads(line)
            if record.get('kind') in ('runtime_transfer', 'runtime_transfer_collection'):
                records.append(record)
        except (ValueError, AttributeError):
            malformed += 1
    if not records:
        return []
    rows = []
    for phase in load(snapshot/'raw/phase_windows.json').get('phases', []):
        if not phase.get('measured'):
            continue
        report = module.summarize([r for r in records if r['kind']=='runtime_transfer_collection'
                                   or phase['start_tsc'] <= r.get('start_tsc', -1) < phase['end_tsc']])
        row = {'phase': phase['name'], 'endpoint': report['endpoint'],
               'attempts': report['attempts_retained'], 'complete': report['complete'] and malformed == 0,
               'dropped_records': report['dropped_records'], 'write_errors': report['write_errors'],
               'malformed_lines': malformed, 'outcomes': json.dumps(report['outcomes'], sort_keys=True)}
        for metric in ['guest_stamped_runtime_resume', 'host_actuation_all_terminal_attempts']:
            row.update({metric+'_'+k: v for k,v in report[metric].items()})
        rows.append(row)
    return rows

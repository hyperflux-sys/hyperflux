#!/usr/bin/env python3
"""Summarize measured pilot bounds, censoring, and all preserved trial failures."""
import argparse,json,pathlib,statistics
from analyze import percentile
p=argparse.ArgumentParser();p.add_argument('root',type=pathlib.Path);p.add_argument('--calibration',type=pathlib.Path,required=True);p.add_argument('--history',type=pathlib.Path,required=True);a=p.parse_args()
traces=[]
for f in sorted(a.calibration.glob('*/correlated-trace.json')):
 t=json.loads(f.read_text());s=json.loads((f.parent/'scenario.json').read_text())
 fully=[e for e in t['events'] if len(e['worker_executions'])==8]
 no_more=sum(len({x['core'] for x in e['worker_executions']})==1 for e in fully)
 starts=[r['upper_bound_us'] for r in t.get('lp_scan_start_bounds',[])]
 recovery=[r['upper_bound_us'] for r in t['lp_confirmed_progress_bounds']]
 traces.append(dict(trial=str(f.parent),configuration=s['configuration'],rounds=s['rounds'],wait_us=s['wait_us'],
  clock_uncertainty_ns=t['clock_uncertainty_ns'],max_simultaneous_kvm_cores=t['max_simultaneous_kvm_cores'],
  fully_mapped=len(fully),partially_mapped=len(t['events'])-len(fully),no_additional_core=no_more,reaction_samples=len(t['reactions']),
  reaction_lower_p50_us=t['demand_to_additional_core_lower_p50_us'],reaction_upper_p50_us=t['demand_to_additional_core_upper_p50_us'],
  lp_scan_start_bound_samples=len(starts),lp_scan_start_bound_p50_us=percentile(starts,.5),
  lp_recovery_upper_bound_samples=len(recovery),lp_recovery_upper_bound_p50_us=percentile(recovery,.5)))
failed=[];census=[]
manifest=json.loads((a.root/'manifest.json').read_text())
roles={a.root.resolve():'primary final sweep',a.calibration.resolve():'guarded physical diagnostics'}
for key,role in [('calibration_source','precollection calibration'),('host_telemetry_overhead_source','host instrumentation overhead'),('long_fast_smoke_source','long fast-cell smoke'),('supersedes_failed_design','abandoned memory-budget design')]:
 if manifest.get(key):roles[pathlib.Path(manifest[key]).resolve()]=role
for root in sorted(a.history.iterdir()):
 if not root.is_dir():continue
 outcomes=[]
 for f in sorted(root.glob('*/outcome.json')):
  o=json.loads(f.read_text());outcomes.append(o)
  if o['status']!='complete':
   signatures=[]
   for name in ['hp','lp','peer']:
    log=f.parent/(name+'.log')
    if log.exists():
     text=log.read_text(errors='replace')
     if 'PANIC' in text or 'panicked' in text:signatures.append(name+' panic')
   failed.append(dict(trial=str(f.parent),outcome=o,guest_failure_signatures=signatures))
 if outcomes:census.append(dict(root=str(root),role=roles.get(root.resolve(),'exploratory/debugging; excluded from final comparisons'),attempted=len(outcomes),complete=sum(o['status']=='complete' for o in outcomes),failed=sum(o['status']!='complete' for o in outcomes)))
(a.root/'diagnostics.json').write_text(json.dumps(dict(physical_traces=traces,history_census=census),indent=2)+'\n')
(a.root/'failures.json').write_text(json.dumps(failed,indent=2)+'\n')
print('physical traces',len(traces),'preserved failed trials',len(failed))

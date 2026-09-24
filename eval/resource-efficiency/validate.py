#!/usr/bin/env python3
"""Fail closed on missing trials, invalid placement, clocks, or undersampled tails."""
import argparse,json,pathlib,csv,gzip
from trace import correlate
p=argparse.ArgumentParser();p.add_argument('root',type=pathlib.Path);p.add_argument('--calibration',action='store_true');a=p.parse_args()
manifest=json.loads((a.root/'manifest.json').read_text());metrics=json.loads((a.root/'metrics.json').read_text());errors=[];traces=[]
metadata=json.loads((a.root/'metadata.json').read_text())
if len(metrics)!=len(manifest['trials']):errors.append('trial outcome count differs from frozen manifest')
for index,row in enumerate(metrics):
 path=pathlib.Path(row['path']);scenario=json.loads((path/'scenario.json').read_text())
 if metadata.get('backend')=='kflux':
  command=scenario.get('command',[])
  if scenario.get('backend')!='kflux' or '--actuation-backend' not in command or command[command.index('--actuation-backend')+1:command.index('--actuation-backend')+2]!=['kflux']:
   errors.append(f'{path.name}: kFlux backend was not explicitly selected')
  if metadata.get('live_storage',{}).get('fstype','').startswith('nfs') or 'sync' in metadata.get('live_storage',{}).get('options','').split(','):
   errors.append(f'{path.name}: live output was on network or synchronous storage')
 expected=manifest['trials'][index] if index<len(manifest['trials']) else {}
 for key in ['configuration','rounds','wait_us','seconds','trace','kernel_trace','telemetry','repetition']:
  if key in expected and scenario.get(key)!=expected[key]:errors.append(f'{path.name}: scenario differs from manifest at {key}')
 if row['status']!='complete':errors.append(f'{path.name}: {row["status"]}');continue
 with gzip.open(path/'invocations.csv.gz','rt') as f:
  for invocation in csv.DictReader(f):
   order=[int(invocation[k]) for k in ['start','io_start','io_end','compute_start','compute_end','end']]
   if order!=sorted(order):
    errors.append(f'{path.name}: inconsistent cross-component phase order');break
 if not row.get('correctness_checked'):errors.append(f'{path.name}: missing independent output check')
 if row['placement_violations']:errors.append(f'{path.name}: placement violation')
 if row['configuration']=='fixed8' and row['lp_rows']:errors.append(f'{path.name}: LP received service in 8:0')
 if row['observed_window_s']>row['seconds']+1:errors.append(f'{path.name}: >1 second completion overrun')
 if not a.calibration and not row['p99_sufficient']:errors.append(f'{path.name}: insufficient p99 samples')
 if scenario.get('kernel_trace') or (path/'execution.trace').exists():
  try:
   trace=correlate(path)
   if trace['physical_placement_violations']:errors.append(f'{path.name}: physical execution escaped partition')
   traces.append(dict(path=str(path),max_simultaneous_kvm_cores=trace['max_simultaneous_kvm_cores'],events=len(trace['events']),reactions=len(trace['reactions']),
      lower_p50_us=trace['demand_to_additional_core_lower_p50_us'],upper_p50_us=trace['demand_to_additional_core_upper_p50_us']))
  except Exception as error:errors.append(f'{path.name}: {error}')
result=dict(accepted=not errors,errors=errors,traces=traces,attempts=len(metrics),complete=sum(r['status']=='complete' for r in metrics))
(a.root/'validation.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result,indent=2));raise SystemExit(bool(errors))

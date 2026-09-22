#!/usr/bin/env python3
"""Keep instrumentation evidence separate from primary performance estimates."""
import argparse,json,pathlib,statistics
p=argparse.ArgumentParser();p.add_argument('root',type=pathlib.Path);p.add_argument('--host-overhead',type=pathlib.Path,required=True);p.add_argument('--guarded',type=pathlib.Path,required=True);p.add_argument('--logged-pilot',type=pathlib.Path,required=True);a=p.parse_args()
def groups(root,key):
 out=[]
 for enabled in [False,True]:
  rows=[]
  for r in json.loads((root/'metrics.json').read_text()):
   s=json.loads((pathlib.Path(r['path'])/'scenario.json').read_text())
   if r['status']=='complete' and not s.get('kernel_trace') and s.get(key,True)==enabled:rows.append(r)
  stats={}
  for metric in ['latency_p50_us','lp_rows_per_s']:
   v=[r[metric] for r in rows];stats[metric]=dict(median=statistics.median(v),minimum=min(v),maximum=max(v))
  out.append(dict(enabled=enabled,trials=len(rows),**stats))
 return out
logged=json.loads((a.logged_pilot/'metrics.json').read_text())
r=dict(host_logging=dict(source=str(a.host_overhead),groups=groups(a.host_overhead,'telemetry')),guarded_markers=dict(source=str(a.guarded),groups=groups(a.guarded,'trace')),
 logged_pilot=dict(source=str(a.logged_pilot),warning='Perturbed diagnostic runs; not primary latency/throughput evidence.',completed_trials=len(logged),core_transfers=sum(x.get('core_transfers',0) or 0 for x in logged),zero_transfer_events=sum(x.get('transfer_zero_events',x.get('transfer_failures',0)) or 0 for x in logged),timeout_count=None,zero_event_semantics='A zero transfer count is not proof of an actuation failure.'))
(a.root/'instrumentation.json').write_text(json.dumps(r,indent=2)+'\n')
print(a.root/'instrumentation.json')

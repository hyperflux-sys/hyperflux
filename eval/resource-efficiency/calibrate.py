#!/usr/bin/env python3
"""Predeclare calibration trials or freeze a balanced final matrix from their rates."""
import argparse,json,pathlib,random,math
p=argparse.ArgumentParser();p.add_argument('--out',type=pathlib.Path,required=True);p.add_argument('--pilot',type=pathlib.Path);p.add_argument('--seed',type=int,default=20260922);a=p.parse_args()
if a.out.exists():p.error('refusing to overwrite manifest')
rounds=[1000,10000,100000];waits=[100,1000];configs=['dynamic','fixed2','fixed8']
if a.pilot is None:
    trials=[dict(configuration=c,rounds=n,wait_us=w,seconds=2,trace=True,kernel_trace=True,telemetry=False) for n in rounds for w in waits for c in configs]
    # Paired instrumentation check at the middle work amount, separate from final runs.
    trials += [dict(configuration='dynamic',rounds=10000,wait_us=1000,seconds=2,trace=trace,kernel_trace=False,telemetry=False,instrumentation_repeat=r) for r in range(3) for trace in [False,True]]
    mode='calibration';seconds=2
else:
    validation=json.loads((a.pilot/'validation.json').read_text())
    if not validation['accepted']:p.error('calibration validation must pass before freezing the final sweep')
    metrics=json.loads((a.pilot/'metrics.json').read_text())
    good=[r for r in metrics if r['status']=='complete' and r.get('hp_completed',0)>0]
    covered={(r['configuration'],r['rounds'],r['wait_us']) for r in good}
    if covered!={(c,n,w) for c in configs for n in rounds for w in waits}:p.error('calibration must complete every cell')
    if any(r['placement_violations'] for r in good):p.error('placement violations in calibration')
    # At least 15k expected completions in the slowest pilot cell, 50% above
    # the reporting gate of 10k. Equal duration across configurations and repetitions at each work/wait point.
    durations={(n,w):max(10,math.ceil(max(15000*r['seconds']/r['hp_completed'] for r in good if r['rounds']==n and r['wait_us']==w)/5)*5) for n in rounds for w in waits}
    seconds=None
    trials=[dict(configuration=c,rounds=n,wait_us=w,seconds=durations[n,w],trace=False,kernel_trace=False,telemetry=False,repetition=r) for r in range(3) for n in rounds for w in waits for c in configs]
    mode='final'
random.Random(a.seed).shuffle(trials)
manifest=dict(schema_version=1,mode=mode,seed=a.seed,calibration_source=str(a.pilot) if a.pilot else None,
    seconds=seconds,duration_rule='same fixed duration across configurations and repetitions within each work/wait point',rounds_per_worker=rounds,worker_count=8,wait_us=waits,repetitions=3 if mode=='final' else 1,
    p99_minimum_completions=10000,tail_sample_target=15000,traffic='one persistent connection; one outstanding invocation; closed loop',
    inclusion='all attempts; no success-driven replacement; partial crossing invocation retained separately',trials=trials)
a.out.write_text(json.dumps(manifest,indent=2)+'\n');print(a.out,mode,len(trials),'trials; durations (s):',sorted({t['seconds'] for t in trials}))

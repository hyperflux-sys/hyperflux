#!/usr/bin/env python3
"""Paired instrumentation on/off audit using unchanged full-duration sweep cells."""
import argparse
import csv
import json
import os
from pathlib import Path
import random
import subprocess
import sys
from repetitions import REPO, provenance, write_json
from repetition_analysis import spread


def audit_environment(instrumentation, enabled, base):
    env = dict(base, HF_REPETITION_PHASE_ACCOUNTING='1', MINI_EMIT_WORKLOAD_METRICS='true')
    if instrumentation == 'phase-counters':
        env['HF_REPETITION_PHASE_ACCOUNTING'] = str(enabled)
    elif instrumentation == 'workload-metrics':
        env['MINI_EMIT_WORKLOAD_METRICS'] = 'true' if enabled else 'false'
    else:
        raise ValueError('Unknown instrumentation '+instrumentation)
    return env


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--out-root',required=True,type=Path)
    p.add_argument('--repetitions',type=int,default=5)
    p.add_argument('--case',default='hyperflux-alone-nospin')
    p.add_argument('--rate',type=int,default=25000)
    p.add_argument('--resume',action='store_true')
    p.add_argument('--instrumentation', choices=['phase-counters','workload-metrics'], default='phase-counters')
    a=p.parse_args()
    if a.instrumentation == 'workload-metrics' and not a.case.startswith('hyperflux-'):
        p.error('Workload-metric logging audit requires a HyperFlux case')
    root=a.out_root.resolve()
    root.mkdir(parents=True,exist_ok=True)
    if a.resume and (root/'audit-results.json').exists():
        return 0
    path=root/'audit-plan.json'
    if path.exists():
        if not a.resume:
            p.error('Audit exists; use --resume')
        plan=json.loads(path.read_text())
        if plan.get('instrumentation', 'phase-counters') != a.instrumentation:
            p.error('Cannot change instrumentation on resume')
    else:
        if a.resume or a.repetitions<1:
            p.error('No audit to resume, or invalid repetition count')
        rng=random.Random(20260922)
        order=[]
        label='counters' if a.instrumentation == 'phase-counters' else 'metrics'
        for block in range(a.repetitions):
            arms=[0,1]
            rng.shuffle(arms)
            order.extend(dict(block=block+1,enabled=enabled,id=f'block-{block+1:02d}-{label}-{enabled}') for enabled in arms)
        plan=dict(order=order,case=a.case,rate=a.rate,order_seed=20260922,instrumentation=a.instrumentation,
                  interpretation='Descriptive paired audit. Flag throughput change exceeding 5%; report p99 spread without a narrow-CI claim.',
                  provenance=provenance())
        write_json(path,plan)
    for item in plan['order']:
        dest=root/item['id']
        cmd=['bash',str(REPO/'eval/multi-runtime/run.sh'),'--campaign','--mode','full',
             '--cases',plan['case'],'--rates',str(plan['rate']),'--repetitions','1','--out-root',str(dest)]
        if (dest/'campaign.json').exists():
            cmd.append('--resume')
        result=subprocess.run(cmd,env=audit_environment(plan.get('instrumentation','phase-counters'),item['enabled'],os.environ))
        if result.returncode:
            return result.returncode
    data=[]
    for item in plan['order']:
        summary=json.loads((root/item['id']/'analysis/summary.json').read_text())[0]
        with (root/item['id']/'analysis/attempts.csv').open() as f:
            attempt=next(csv.DictReader(f))
        data.append(dict(item,completed=summary['completed'],
                         recorded_p99_us=float(attempt['p99_us']) if attempt.get('p99_us') else None,
                         ratio=summary['achieved_offered_ratio']['median'],
                         # Audit includes raw p99 even if overloaded, with validity marked.
                         latency_valid=summary['latency_valid']))
    paired=[]
    for block in sorted({r['block'] for r in data}):
        arms={r['enabled']:r for r in data if r['block']==block}
        off,on=arms[0]['ratio'],arms[1]['ratio']
        paired.append(dict(block=block,on_off_completion_ratio=on/off if on is not None and off else None))
    ratios=spread(r['on_off_completion_ratio'] for r in paired)
    write_json(root/'audit-results.json',dict(instrumentation=plan.get('instrumentation','phase-counters'),runs=data,paired=paired,
               on_off_completion_ratio=ratios,
               median_throughput_change_exceeds_five_percent=(abs(ratios['median']-1)>.05) if ratios['median'] is not None else None,
               recorded_p99_us_by_instrumentation_state={str(enabled):spread(r['recorded_p99_us'] for r in data if r['enabled']==enabled and r['completed']) for enabled in (0,1)}))
    return 0


if __name__=='__main__':
    sys.exit(main())

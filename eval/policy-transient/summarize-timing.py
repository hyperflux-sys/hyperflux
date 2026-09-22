#!/usr/bin/env python3
"""Summarize sampled allocator timing with runs as the independent units."""
import argparse
import csv
import json
import math
import re
import statistics
from collections import defaultdict
from pathlib import Path
from runtime import quantile

REPO = Path(__file__).resolve().parents[2]
METRICS = [f'{kind}_{stat}_us' for kind in ['policy_duration', 'policy_interval']
           for stat in ['sample_weighted_mean', 'median_phase_p99']]


def read(path):
    with path.open() as source:
        return list(csv.DictReader(source))


def number(value):
    try:
        result = float(value)
        return result if math.isfinite(result) else None
    except (TypeError, ValueError):
        return None


def summarize(windows, runs):
    metadata = {r['result_dir']: r for r in runs}
    groups = defaultdict(list)
    for row in windows:
        match = re.fullmatch(r'(high|low)([1-9][0-9]*)', row['phase'])
        if match:
            groups[(row['result_dir'], 'up' if match[1] == 'high' else 'down', row['window'])].append(row)
    records = []
    for (path, direction, window), group in groups.items():
        run = metadata[path]
        out = {k: run[k] for k in ['workload', 'axis', 'value', 'trial_id', 'attempt', 'status']}
        out.update(result_dir=path, direction=direction, window=window,
                   analysis_exclusion=run.get('analysis_exclusion', ''), phase_windows=len(group),
                   expected_phase_windows=int(run['cycles']), stride=group[0]['stride'])
        drops = [number(r.get('dropped_samples')) for r in group]
        out['dropped_samples'] = max(drops) if all(v is not None for v in drops) else ''
        complete = len(group) == out['expected_phase_windows'] and len({r['phase'] for r in group}) == len(group)
        for kind in ['policy_duration', 'policy_interval']:
            counts = [number(r.get(kind + '_samples')) for r in group]
            means = [number(r.get(kind + '_mean_us')) for r in group]
            tails = [number(r.get(kind + '_p99_us')) for r in group]
            valid = all(n is not None and n > 0 for n in counts) and all(v is not None for v in means + tails)
            out[kind + '_samples'] = sum(n for n in counts if n is not None)
            out[kind + '_sample_weighted_mean_us'] = sum(n*v for n,v in zip(counts, means))/sum(counts) if valid else ''
            out[kind + '_median_phase_p99_us'] = statistics.median(tails) if valid else ''
            complete = complete and valid
        out['eligible_for_timing_summary'] = bool(complete and run['status'] == 'ok'
                                                  and not out['analysis_exclusion'] and out['dropped_samples'] == 0)
        records.append(out)
    cells = defaultdict(list)
    for row in records:
        cells[tuple(row[k] for k in ['workload', 'axis', 'value', 'direction', 'window'])].append(row)
    summaries = []
    for key, group in sorted(cells.items()):
        out = dict(zip(['workload', 'axis', 'value', 'direction', 'window'], key))
        # A successful retry is still the same independent trial.
        eligible = {}
        for row in sorted(group, key=lambda r: int(r['attempt'])):
            if row['eligible_for_timing_summary']:
                eligible.setdefault(row['trial_id'], row)
        out.update(attempts=len(group), eligible_independent_runs=len(eligible),
                   ineligible_attempts=sum(not r['eligible_for_timing_summary'] for r in group))
        for metric in METRICS:
            values = [r[metric] for r in eligible.values()]
            for label, q in [('median', .5), ('p25', .25), ('p75', .75)]:
                out[metric + '_' + label] = quantile(values, q)
        summaries.append(out)
    return records, summaries


def write(path, rows):
    with path.open('w', newline='') as output:
        writer = csv.DictWriter(output, fieldnames=sorted({k for r in rows for k in r}) or ['trial_id'])
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    args = parser.parse_args()
    root = args.root.resolve()
    if not root.is_relative_to(REPO / 'results'):
        raise ValueError('output root must be under results/')
    records, summaries = summarize(read(root/'policy-timing.csv'), read(root/'metrics.csv'))
    write(root/'policy-timing-runs.csv', records)
    write(root/'policy-timing-summary.csv', summaries)
    (root/'policy-timing-summary-notes.json').write_text(json.dumps(dict(
        mean='Within-run mean weighted by retained sample count, then median and IQR across independent eligible runs.',
        tail='Median of phase p99 values within each run, then median and IQR across runs. This is not a pooled p99.',
        windows='Only high1..N and low1..N demand transitions; initial low0 and warmup are excluded.',
        eligibility='Successful non-excluded attempts with all expected phase windows, finite nonempty duration and interval samples, and no drops. Retried successes do not create additional independent runs.',
        limitations=['Deterministic subsampling can alias periodic behavior.', 'The allocator duration excludes metric collection, map construction and actuation; it is not full control-loop duration.', 'The interval is between adjacent executed allocator calls, not between retained samples.']
    ), indent=2)+'\n')
    print(f'{len(records)} run/direction/window records; {len(summaries)} cell summaries')


if __name__ == '__main__':
    main()

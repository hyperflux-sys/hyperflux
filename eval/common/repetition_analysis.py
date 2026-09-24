"""Descriptive across-attempt statistics; never pool requests across runs."""
from collections import defaultdict
import csv
import json
import math
from pathlib import Path
import subprocess
import sys
import hashlib


def csv_rows(path):
    if not path.exists():
        return []
    with path.open() as f:
        return list(csv.DictReader(f))


def write_csv(path, rows):
    fields = list(dict.fromkeys(k for row in rows for k in row))
    with path.open('w') as f:
        w = csv.DictWriter(f, fields)
        w.writeheader()
        w.writerows(rows)


def number(value):
    try:
        v = float(value)
        return v if math.isfinite(v) else None
    except (ValueError, TypeError):
        return None


def quantile(values, q):
    """Hyndman-Fan type 7: linear interpolation at (n-1)*q."""
    values = sorted(values)
    if not values:
        return None
    pos = (len(values)-1)*q
    lo = int(pos)
    return values[lo] + (values[math.ceil(pos)]-values[lo])*(pos-lo)


def spread(values):
    values = [v for x in values if (v := number(x)) is not None]
    return dict(n=len(values), values=values, median=quantile(values,.5),
                min=min(values) if values else None, q1=quantile(values,.25),
                q3=quantile(values,.75), max=max(values) if values else None)


def paired_ratios(records):
    blocks = defaultdict(dict)
    for r in records:
        if r['arm'] in blocks[r['block']]:
            raise ValueError('Duplicate arm in block '+r['block'])
        blocks[r['block']][r['arm']] = r
    output = []
    for block, arms in blocks.items():
        c, i = arms.get('colocated', {}), arms.get('isolated', {})
        cp, ip = number(c.get('p99_us')), number(i.get('p99_us'))
        valid = c.get('latency_valid') is True and i.get('latency_valid') is True and ip is not None and ip > 0 and cp is not None
        r = next(iter(arms.values()))
        output.append(dict(block=block, case=r['case'], rate=r['rate'],
            isolated_p99_us=ip, colocated_p99_us=cp, ratio=cp/ip if valid else None,
            pair_valid=valid, lp_throughput=c.get('lp_throughput'),
            lc_avg_active_cores=c.get('lc_avg_active_cores'), be_avg_active_cores=c.get('be_avg_active_cores')))
    return output


def extract(suite, attempt, run, output):
    """Re-derive into analysis output, keeping all attempt files unchanged."""
    output.mkdir(parents=True, exist_ok=True)
    repo = Path(__file__).resolve().parents[2]
    target = 'alone-measure' if attempt['arm'] in {'isolated', 'isolated-spin8'} else suite
    cmd = [sys.executable, str(repo/'eval'/target/'derive.py'), '--root', str(run)]
    if suite == 'multi-runtime':
        cmd += ['--rates', str(attempt['rate']), '--out', str(output/'metrics.csv')]
    elif suite == 'bursty':
        if not (run/'phase-plan.json').exists():
            return output
        cmd += ['--bucket-ms', '100', '--out', str(output/'timeseries.csv'),
                '--phase-out', str(output/'phase-summary.csv'), '--summary-out', str(output/'summary.csv')]
    else:
        cmd += ['--out-dir', str(output)]
    result = subprocess.run(cmd, text=True, capture_output=True)
    (output/'extraction.log').write_text(result.stdout + result.stderr)
    if result.returncode:
        (output/'extraction-error.txt').write_text(str(result.returncode))
    return output


def analyze(root):
    root = Path(root)
    campaign = json.loads((root/'campaign.json').read_text())
    suite = campaign['suite']
    out = root/'analysis'
    out.mkdir(exist_ok=True)
    records, phases, traces = [], [], {}
    for a in campaign['plan']:
        dest = root/'attempts'/a['id']
        run = dest/'run'
        finish = json.loads((dest/'finished.json').read_text()) if (dest/'finished.json').exists() else {}
        attempted = (dest/'started.json').exists()
        derived = extract(suite, a, run, out/'extracted'/a['id']) if run.exists() else run
        completed = finish.get('exit_code') == 0 and not finish.get('timed_out') and not campaign['dry_run']
        r = dict(a, attempted=attempted, completed=completed,
                 exit_code=finish.get('exit_code'), timed_out=finish.get('timed_out'),
                 status='dry_run' if campaign['dry_run'] else 'not_attempted' if not attempted else 'incomplete' if not finish else 'completed' if completed else 'failed',
                 latency_valid=False, p99_us=None, lp_throughput=None, achieved_offered_ratio=None)
        if suite == 'multi-runtime':
            matches = [x for x in csv_rows(derived/'metrics.csv') if x['config'] == a['case'] and int(x['rate']) == a['rate']]
            if matches:
                x = matches[0]
                r.update(raw_status=x['status'], p99_us=number(x.get('lc_rtt_p99_us')),
                         lp_throughput=number(x.get('be_throughput_req_s')),
                         achieved_offered_ratio=number(x['lc_goodput_pct'])/100 if number(x.get('lc_goodput_pct')) is not None else None,
                         latency_valid=completed and x.get('lc_latency_valid') == 'true')
                for key in ['lc_offered_ops','lc_total_ops','lc_errors','lc_incomplete_ops','lc_latency_valid']:
                    r[key] = x.get(key)
        elif suite == 'bursty':
            summaries = csv_rows(derived/'summary.csv')
            x = next((x for x in summaries if x['config']==a['case']), {})
            r.update(p99_us=number(x.get('p99_us')), lp_throughput=number(x.get('be_throughput_req_s')),
                     latency_valid=completed and x.get('latency_valid') == 'true')
            phase_rows = csv_rows(derived/'phase-summary.csv')
            for x in phase_rows:
                phases.append(dict(x, attempt_id=a['id'], repetition=a['repetition'],
                                   attempt_completed=completed, attempt_latency_valid=r['latency_valid']))
            if completed and len(phase_rows)==12 and all(number(x.get('p99_us')) is not None for x in phase_rows) and a['case'] not in traces:
                traces[a['case']] = a['id']
        else:
            summaries = csv_rows(derived/'summary.csv')
            if summaries:
                x = summaries[0]
                p99 = number(x.get('lc_p99_ns'))
                r.update(p99_us=p99/1000 if p99 is not None else None,
                         lp_throughput=number(x.get('be_throughput')),
                         latency_valid=completed and p99 is not None and number(x.get('lc_errors')) == 0 and x.get('lc_latency_valid','').lower() != 'false',
                         latency_valid_basis='driver_loss_adjusted' if x.get('lc_latency_valid') else 'exit_latency_and_error_checks_only',
                         achieved_offered_ratio=number(x['lc_throughput'])/a['rate'] if number(x.get('lc_throughput')) is not None else None)
                for key, value in x.items():
                    if 'cores' in key or key in ['lc_success','lc_errors','be_success','be_errors']:
                        r[key] = value
                if completed and (derived/'core_usage.csv').exists() and a['arm']=='colocated' and a['case'] not in traces:
                    traces[a['case']] = a['id']
        records.append(r)
    out = root/'analysis'
    out.mkdir(exist_ok=True)
    write_csv(out/'attempts.csv', records)
    groups = defaultdict(list)
    for r in records:
        groups[(r['case'], r['rate'], r['arm'])].append(r)
    summaries = []
    for (case, rate, arm), group in groups.items():
        summary = dict(case=case, rate=rate, arm=arm, planned=len(group),
                       attempted=sum(r['attempted'] for r in group), completed=sum(r['completed'] for r in group),
                       latency_valid=sum(r['latency_valid'] for r in group))
        for metric in ['p99_us','lp_throughput','achieved_offered_ratio']:
            eligible = [r for r in group if r['latency_valid']] if metric == 'p99_us' else [r for r in group if r['completed']]
            summary[metric] = spread(r.get(metric) for r in eligible)
        summaries.append(summary)
    (out/'summary.json').write_text(json.dumps(summaries, indent=2)+'\n')
    (out/'analysis-provenance.json').write_text(json.dumps({str(p.relative_to(Path(__file__).resolve().parents[2])): hashlib.sha256(p.read_bytes()).hexdigest() for p in [Path(__file__), Path(__file__).parents[1]/suite/'derive.py']},indent=2)+'\n')
    if phases:
        write_csv(out/'per-run-per-phase.csv', phases)
        grouped = defaultdict(list)
        for phase in phases:
            grouped[(phase['config'], phase['phase'])].append(phase)
        ps = []
        for (case, phase), group in grouped.items():
            good = [r for r in group if r['attempt_completed']]
            valid = [r for r in good if (number(r.get('achieved_offered_ratio')) or 0) >= .99]
            ps.append(dict(case=case, phase=phase, planned=campaign['repetitions'], recorded=len(group), completed=len(good),
                           latency_valid=len(valid), p99_us=spread(r['p99_us'] for r in valid),
                           recorded_p99_us=spread(r['p99_us'] for r in good),
                           achieved_offered_ratio=spread(r.get('achieved_offered_ratio') for r in good)))
        (out/'phase-summary.json').write_text(json.dumps(ps, indent=2)+'\n')
    if suite == 'colocation-sweep' and {'colocated', 'isolated'}.issubset(
            {attempt['arm'] for attempt in campaign['plan']}):
        pairs = paired_ratios(records)
        write_csv(out/'paired-ratios.csv', pairs)
        grouped = defaultdict(list)
        for r in pairs:
            grouped[(r['case'],r['rate'])].append(r)
        (out/'paired-summary.json').write_text(json.dumps([
            dict(case=k[0],rate=k[1],planned_blocks=len(g),valid_blocks=sum(r['pair_valid'] for r in g),
                 block_level_ratio=spread(r['ratio'] for r in g)) for k,g in grouped.items()], indent=2)+'\n')
    (out/'illustrative-traces.json').write_text(json.dumps(dict(rule=campaign['trace_rule'], selected=traces), indent=2)+'\n')
    (out/'REPORT.md').write_text(f'''# Repeated-run coverage

Suite: {suite}. Planned attempts: {len(records)}. Attempted: {sum(r['attempted'] for r in records)}.
Completed: {sum(r['completed'] for r in records)}. Latency-valid: {sum(r['latency_valid'] for r in records)}.

Performance summaries are conditional on completed attempts; p99 summaries additionally require latency validity.
All attempt statuses remain in attempts.csv. Quartiles use linear interpolation, Hyndman-Fan type 7.
Individual values, min/max and quartiles describe execution variability; five runs do not establish narrow confidence intervals.
''')
    return summaries

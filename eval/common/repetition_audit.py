#!/usr/bin/env python3
"""Independent raw-record checks for representative workload attempts."""
import argparse
import csv
import json
import math
import hashlib
from pathlib import Path


def tpch_check(summary_path):
    """Reconstruct scheduled phase cohorts by monotonic query IDs, not reply time."""
    summary = json.loads(summary_path.read_text())
    raw = summary_path.parent.parent/'raw/telemetry.jsonl'
    phases = summary['phases']
    if any(p['errors'] for p in phases):
        return dict(raw=str(raw), match=False, reason='TPC-H phase errors prevent exact sent-ID reconstruction')
    ranges, sent = [], 0
    for p in phases:
        end = sent + p['sent']
        if p['measured']:
            ranges.append((sent + 1, end))
        sent = end
    values, ids = [], set()
    with raw.open() as stream:
        for line in stream:
            record = json.loads(line)
            if record.get('kind') != 'workload_metric' or record.get('target') != 'q1':
                continue
            query_id = int(record['query_id'])
            if query_id in ids:
                return dict(raw=str(raw), match=False, reason='Duplicate TPC-H query ID')
            ids.add(query_id)
            if any(lo <= query_id <= hi for lo, hi in ranges):
                values.append(int(record['rtt_ns']))
    values.sort()
    actual = values[math.ceil(.99*len(values))-1] if values else None
    complete = ids == set(range(1, sent + 1))
    return dict(raw=str(raw), audit_kind='request_records', samples=len(values),
                phase_membership='query-ID ranges from per-phase sent counters; preserves queued requests crossing time boundaries',
                recomputed_p99_us=actual/1000 if actual is not None else None,
                reported_p99_us=summary['p99_ns']/1000,
                match=complete and len(values)==summary['successful_queries'] and actual==summary['p99_ns'])


def webserver_check(summary_path):
    """Check saved wrk2 display and histogram bounds, without inventing request samples."""
    import re
    from decimal import Decimal
    summary = json.loads(summary_path.read_text())
    measured = [p for p in summary['phases'] if p['measured']]
    if len(measured) != 1:
        return dict(match=False, reason='Webserver audit requires one measured phase')
    phase = measured[0]
    candidates = list((summary_path.parent/'raw').glob('wrk2-*-' + phase['name'] + '.stdout'))
    intervals = [p for p in summary.get('intervals', []) if p['measured']]
    if len(candidates) != 1 or len(intervals) > 1:
        return dict(match=False, reason='Webserver binned/native-phased output requires a different audit')
    raw = candidates[0]
    output = raw.read_text()
    display = re.search(r'^\s*99(?:\.0+)?%\s+([0-9.]+)(ns|us|ms|s)\s*$', output, re.M)
    requests = re.search(r'^\s*(\d+) requests in ', output, re.M)
    if not display or not requests:
        return dict(raw=str(raw), match=False, reason='Missing wrk2 p99 or request count')
    unit = {'ns':1, 'us':1000, 'ms':1000000, 's':1000000000}[display[2]]
    actual = int(Decimal(display[1])*unit)
    decimal_places = len(display[1].split('.')[1]) if '.' in display[1] else 0
    display_tolerance = unit/(2*10**decimal_places)
    spectrum = []
    for line in output.splitlines():
        cells = line.split()
        if len(cells) != 4:
            continue
        try:
            value, percentile, count = float(cells[0]), float(cells[1]), int(cells[2])
        except ValueError:
            continue
        if 0 <= percentile <= 1:
            spectrum.append((value*1000000, count))
    if not spectrum:
        return dict(raw=str(raw), match=False, reason='Missing wrk2 cumulative histogram spectrum')
    samples = max(count for _,count in spectrum)
    rank = math.ceil(.99*samples)
    lower = max((v for v,c in spectrum if c < rank), default=0)
    upper = min(v for v,c in spectrum if c >= rank)
    return dict(raw=str(raw), audit_kind='wrk2_raw_display_and_histogram_bound',
                raw_request_recompute=False, histogram_samples=samples,
                measured_requests=int(requests[1]),
                recomputed_display_p99_us=actual/1000,
                reported_p99_us=summary['p99_ns']/1000,
                histogram_p99_bound_us=[lower/1000,upper/1000],
                limitation='Saved output contains rounded percentile displays and cumulative spectrum points, not individual requests; wrk2 calibration can exclude requests from its latency histogram',
                match=(actual==summary['p99_ns'] and int(requests[1])==summary['measured_requests']
                       and lower-display_tolerance-500 <= actual <= upper+display_tolerance+500))


def audit(root):
    audit_source = Path(__file__).read_bytes()
    campaign=json.loads((root/'campaign.json').read_text())
    checks=[]
    selected=set()
    for a in campaign['plan']:
        key = (a['case'],a['arm']) if campaign['suite']=='colocation-sweep' else a['case']
        if key in selected:
            continue
        dest=root/'attempts'/a['id']
        finish=dest/'finished.json'
        if not finish.exists() or json.loads(finish.read_text())['exit_code'] != 0:
            continue
        if campaign['suite']=='colocation-sweep' and a['case'] in {'tpch-x264','webserver-tpch'}:
            workload = 'tpch-lc' if a['case']=='tpch-x264' else 'webserver'
            summaries = list((dest/'run').glob('**/'+workload+'/summary.json'))
            if len(summaries) != 1:
                checks.append(dict(attempt=a['id'], match=False, reason='Missing or ambiguous native summary'))
            else:
                check = tpch_check(summaries[0]) if workload=='tpch-lc' else webserver_check(summaries[0])
                checks.append(dict(attempt=a['id'], **check))
            selected.add(key)
            continue
        candidates=list((dest/'run').glob('**/memcached/raw/latency.csv')) + list((dest/'run').glob('**/driver/raw/latency.csv'))
        if not candidates:
            continue
        raw=candidates[0]
        with raw.open() as f:
            records=list(csv.DictReader(f))
        if campaign['suite']=='bursty':
            phases=json.loads((dest/'run/phase-plan.json').read_text())['phases']
            phase=next(p for p in phases if p['name']=='peak1')
            start,end=phase['start_s']*1e9,phase['end_s']*1e9
            values=sorted(int(r['rtt_ns'])/1000 for r in records if start <= int(r['submit_ns']) < end and r['status'] in {'ok','success'})
            derived=root/'analysis/extracted'/a['id']/'phase-summary.csv'
            with derived.open() as f:
                reported=next(r for r in csv.DictReader(f) if r['phase']=='peak1')
            expected=float(reported['p99_us']) if reported['p99_us'] else None
        else:
            summary=json.loads((raw.parent.parent/'summary.json').read_text())
            # All replication clean windows use 10/10/30/10 unless smoke.
            start,end=(2e9,4e9) if campaign['mode']=='smoke' else (20e9,50e9)
            values=sorted(int(r['rtt_ns'])/1000 for r in records if start <= int(r['submit_ns']) < end)
            expected=summary['p99_ns']/1000
        actual=values[math.ceil(.99*len(values))-1] if values else None
        checks.append(dict(attempt=a['id'], raw=str(raw), samples=len(values),
                           recomputed_p99_us=actual, reported_p99_us=expected,
                           match=actual is not None and expected is not None and abs(actual-expected)<.001))
        selected.add(key)
    (root/'analysis/raw-audit.json').write_text(json.dumps(checks,indent=2)+'\n')
    source_dir = root/'analysis/audit-source'
    source_dir.mkdir(exist_ok=True)
    (source_dir/'repetition_audit.py').write_bytes(audit_source)
    (root/'analysis/raw-audit-provenance.json').write_text(json.dumps(dict(
        script_snapshot='audit-source/repetition_audit.py',
        script_sha256=hashlib.sha256(audit_source).hexdigest()),indent=2)+'\n')
    return checks


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root',required=True,type=Path)
    a=p.parse_args()
    checks=audit(a.root)
    print(json.dumps(checks,indent=2))
    raise SystemExit(0 if checks and all(c['match'] for c in checks) else 1)

"""Export driver accounting without inferring missing request outcomes."""
import csv
import json
from pathlib import Path


NUMERIC_FIELDS = [
    'driver_measured_duration_s', 'driver_offered_ops', 'driver_scheduled_ops',
    'driver_sent_ops', 'driver_responses', 'driver_success_responses',
    'driver_missed_schedule_ops', 'driver_late_schedule_miss_ops',
    'driver_incomplete_ops', 'driver_errors', 'driver_http_status_errors', 'driver_response_rate_per_s',
    'driver_success_rate_per_s',
]


def extract(snapshot, workload):
    out = dict.fromkeys(NUMERIC_FIELDS, '')
    out.update(driver_latency_valid='', driver_status_counts='', driver_scope='',
               driver_timed_out_requests='', driver_application_error_count='')
    path = snapshot/workload/'summary.json'
    try:
        data = json.loads(path.read_text())
    except (OSError, ValueError):
        return out
    out['driver_summary_source'] = str(path)
    out['driver_scope'] = 'all measured phases, including low0; warmup excluded'
    if workload == 'memcached':
        mapping = {
            'duration_s': 'driver_measured_duration_s',
            'offered_ops': 'driver_offered_ops',
            'scheduled_ops': 'driver_scheduled_ops',
            'sent_ops': 'driver_sent_ops',
            'total_ops': 'driver_responses',
            'missed_schedule_ops': 'driver_missed_schedule_ops',
            'late_schedule_miss_ops': 'driver_late_schedule_miss_ops',
            'incomplete_ops': 'driver_incomplete_ops',
            'errors': 'driver_errors',
            'latency_valid': 'driver_latency_valid',
        }
        for source, target in mapping.items():
            out[target] = data.get(source, '')
        counts = data.get('status_counts')
        if isinstance(counts, dict):
            out['driver_status_counts'] = json.dumps(counts, sort_keys=True)
            # The complete status map supplies an observed zero if success is absent.
            out['driver_success_responses'] = counts.get('success', 0)
    elif workload == 'webserver':
        phases = [p for p in data.get('phases', []) if p.get('measured')]
        if phases and all('duration_s' in p and 'target_rps' in p for p in phases):
            out['driver_measured_duration_s'] = sum(p['duration_s'] for p in phases)
            out['driver_offered_ops'] = sum(p['duration_s']*p['target_rps'] for p in phases)
        out['driver_responses'] = data.get('measured_requests', '')
        # This is a socket-error total, not HTTP or application success accounting.
        out['driver_errors'] = data.get('errors', '')
        # The JSON summary drops HTTP status errors, but the original buffered
        # HF_INTERVAL records carry them. Require exact measured-bin coverage.
        expected = {(p['phase_name'], str(p['bin_index'])) for p in data.get('intervals', [])
                    if p.get('measured') and 'phase_name' in p and 'bin_index' in p}
        records = {}
        malformed = False
        try:
            lines = (snapshot/workload/'raw/wrk2-phased.stdout').read_text().splitlines()
        except OSError:
            lines = []
        for line in lines:
            if not line.startswith('HF_INTERVAL '):
                continue
            fields = dict(token.split('=', 1) for token in line.split()[1:] if '=' in token)
            if fields.get('measured') != '1':
                continue
            key = (fields.get('phase'), fields.get('bin'))
            try:
                errors = int(fields['status_errors'])
                if errors < 0 or key in records:
                    malformed = True
                records[key] = errors
            except (KeyError, ValueError):
                malformed = True
        if expected and set(records) == expected and not malformed:
            out['driver_http_status_errors'] = sum(records.values())
    duration = out['driver_measured_duration_s']
    if isinstance(duration, (int, float)) and duration > 0:
        for count, rate in [('driver_responses', 'driver_response_rate_per_s'),
                            ('driver_success_responses', 'driver_success_rate_per_s')]:
            if isinstance(out[count], (int, float)):
                out[rate] = out[count]/duration
    return out


def write(root, metrics):
    rows = []
    for run in metrics:
        row = {k: run.get(k, '') for k in ['trial_id', 'attempt', 'workload', 'axis', 'value',
                                         'status', 'analysis_exclusion', 'result_dir']}
        if run.get('snapshot'):
            row.update(extract(Path(run['snapshot']), run['workload']))
        rows.append(row)
    with (root/'request-accounting.csv').open('w', newline='') as stream:
        writer = csv.DictWriter(stream, sorted({key for row in rows for key in row}))
        writer.writeheader()
        writer.writerows(rows)

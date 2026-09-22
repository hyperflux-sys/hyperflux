#!/usr/bin/env python3
"""Audit attempted-run coverage and runtime evidence without changing outcomes."""
import argparse
import csv
import json
from collections import Counter
from pathlib import Path
from runtime import policy_windows

REPO = Path(__file__).resolve().parents[2]


def audit(root):
    plan = json.loads((root / 'plan.json').read_text())
    with (root / 'run-manifest.csv').open() as source:
        attempts = list(csv.DictReader(source))
    expected = {r['trial_id']: r for r in plan['trials']}
    requested_timing = bool(plan['options'].get('policy_timing'))
    expected_binaries = {}
    records = []
    for run in attempts:
        path = Path(run['result_dir'])
        record = {k: run[k] for k in ['trial_id', 'attempt', 'workload', 'axis', 'value', 'status']}
        issues = []
        if run['trial_id'] not in expected:
            issues.append('unplanned_trial')
        else:
            for key in ['workload', 'axis', 'value', 'poll_us', 'min_hold_us', 'cooldown_ms']:
                if str(expected[run['trial_id']][key]) != run[key]:
                    issues.append('plan_mismatch:' + key)
        if run.get('cleanup_ok') != 'True':
            issues.append('cleanup_unverified')
        if run.get('effective_verified') != 'True':
            issues.append('effective_settings_unverified')
        try:
            binaries = json.loads((path / 'binary-provenance.json').read_text())
            if not binaries:
                issues.append('empty_binary_provenance')
            baseline = expected_binaries.setdefault(run['workload'], binaries)
            if binaries != baseline:
                issues.append('binary_drift')
        except (OSError, ValueError):
            issues.append('missing_binary_provenance')
        snapshots = list(path.glob('**/raw/packet-info-after.json'))
        if len(snapshots) != 1:
            issues.append('missing_or_ambiguous_runtime_snapshot')
        else:
            info = json.loads(snapshots[0].read_text())
            timing = info.get('policy_timing', {})
            record.update(timing_enabled=timing.get('enabled'), timing_drops=timing.get('dropped'),
                          timing_samples=len(timing.get('samples', [])), timing_calls=timing.get('calls'),
                          timing_stride=timing.get('stride'))
            if requested_timing:
                windows = policy_windows(snapshots[0].parent.parent)
                record['measured_policy_windows'] = len(windows)
                record['min_measured_window_samples'] = min((w['policy_duration_samples'] for w in windows), default=0)
                record['windows_without_samples'] = [w['phase'] + ':' + w['window'] for w in windows if not w['policy_duration_samples']]
            if timing.get('enabled') != requested_timing:
                issues.append('effective_collector_mismatch')
            if requested_timing:
                if timing.get('dropped') != 0:
                    issues.append('timing_drops_or_missing_counter')
                if run['status'] == 'ok' and timing.get('calls', 0) > 0 and not timing.get('samples'):
                    issues.append('no_policy_samples')
        if run['status'] != 'ok':
            log = path / 'stderr.log'
            lines = log.read_text(errors='replace').splitlines() if log.exists() else []
            record['error_lines'] = [line for line in lines if 'ERROR:' in line or 'timed out' in line]
            if any('driver[be] ERROR:' in line and 'drain connect timed out' in line for line in lines):
                record['failure_category'] = 'lp_result_drain_timeout'
            else:
                record['failure_category'] = run['status']
        record['owned_recovery_recorded'] = (path / 'cleanup-recovery.json').exists()
        record['issues'] = issues
        records.append(record)
    observed = {r['trial_id'] for r in attempts}
    cells = Counter((r['workload'], r['axis'], str(r['value'])) for r in plan['trials'])
    return dict(planned_trials=len(expected), attempted_trials=len(observed), attempts=len(attempts),
                attempt_coverage_complete=set(expected) == observed and all(r['status'] != 'running' for r in attempts),
                statuses=dict(Counter(r['status'] for r in attempts)),
                planned_cells=[dict(workload=k[0], axis=k[1], value=k[2], repetitions=v) for k,v in sorted(cells.items())],
                evidence_issues=sum(bool(r['issues']) for r in records), records=records,
                note='This audit does not rewrite attempt status, exclusions or admission. Failed experiments remain failures even when runtime evidence is intact.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    args = parser.parse_args()
    root = args.root.resolve()
    if not root.is_relative_to(REPO / 'results'):
        raise ValueError('output root must be under results/')
    report = audit(root)
    (root / 'measurement-audit.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps({k: report[k] for k in ['planned_trials','attempted_trials','attempts','attempt_coverage_complete','statuses','evidence_issues']}, indent=2))


if __name__ == '__main__':
    main()

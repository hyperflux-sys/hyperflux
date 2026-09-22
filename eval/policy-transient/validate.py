"""Admission checks for the capacity reference and colocation pilot."""
import hashlib
import json
import math
from pathlib import Path
from accounting import extract as driver_accounting


def number(value):
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def validate(root, metrics, transitions):
    plan_path = root/'plan.json'
    plan = json.loads(plan_path.read_text()) if plan_path.exists() else {}
    kind = plan.get('options', {}).get('mode', 'unknown')
    profile = plan.get('options', {}).get('admission_profile', 'per-transition')
    checks = []
    for run in metrics:
        rows = [r for r in transitions if r['result_dir'] == run['result_dir']]
        up = [r for r in rows if r['transition'] == 'up']
        down = [r for r in rows if r['transition'] == 'down']

        def numbers(items, key):
            return [v for r in items if (v := number(r.get(key))) is not None]

        def mean(items, key):
            values = numbers(items, key)
            return sum(values)/len(values) if values else None

        cycles = int(run.get('cycles') or 0)
        expected = {f'{prefix}{i}' for i in range(1, cycles+1) for prefix in ['high', 'low']}
        complete = bool(expected) and len(rows) == len(expected) and {r['phase'] for r in rows} == expected
        required = ['first_window_s', 'second_window_s', 'first_samples', 'second_samples',
                    'first_errors', 'second_errors', 'second_goodput_pct', 'first_p99_us', 'second_p99_us']
        complete = complete and all(all(number(row.get(key)) is not None for key in required) for row in rows)
        complete = complete and all(row['first_window_s'] > 0 and row['second_window_s'] > 0 for row in rows)
        hi = mean(up, 'second_lc_active_avg')
        lo = mean(down, 'second_lc_active_avg')
        good = numbers(rows, 'second_goodput_pct')
        errors = numbers(rows, 'first_errors') + numbers(rows, 'second_errors')
        lp = mean(down, 'second_be_active_avg')
        evidence = {
            'trial_id': run.get('trial_id'), 'workload': run['workload'], 'status': run.get('status'),
            'analysis_exclusion': run.get('analysis_exclusion'), 'complete_windows': complete,
            'high_hp_cores': hi, 'low_hp_cores': lo, 'low_lp_cores': lp,
            'min_settled_goodput_pct': min(good) if good else None,
            'min_transition_samples': min(numbers(up, 'first_samples'), default=0),
            'hold_blocks': run.get('policy_min_hold_blocks'),
            'pair_cooldown_blocks': run.get('policy_pair_cooldown_blocks'),
            'lc_pair_cooldown_blocks': run.get('policy_lc_pair_cooldown_blocks'),
        }
        capacity = bool(complete and good and min(good) >= 95 and max(good) <= 105 and
                        len(errors) == 2*len(rows) and sum(errors) == 0 and
                        evidence['min_transition_samples'] >= 10000)
        if profile == 'pooled-transitions':
            direction_goodput = {}
            for direction in ['up', 'down']:
                group = [r for r in rows if r['transition'] == direction]
                offered = [number(r.get('second_offered_requests')) for r in group]
                observed = [number(r.get('second_completed_per_s')) for r in group]
                if group and all(v is not None and v > 0 for v in offered) and all(v is not None for v in observed):
                    direction_goodput[direction] = 100*sum(v*r['second_window_s'] for v,r in zip(observed, group))/sum(offered)
            pooled = number(run.get('up_pooled_first_samples'))
            evidence['pooled_high_transition_samples'] = pooled
            evidence['settled_goodput_by_direction_pct'] = direction_goodput
            capacity = bool(complete and cycles >= 5 and len(errors) == 2*len(rows) and sum(errors) == 0
                            and evidence['min_transition_samples'] >= 1000 and pooled is not None and pooled >= 10000
                            and len(direction_goodput) == 2 and all(95 <= v <= 105 for v in direction_goodput.values()))
        snapshot = Path(run['snapshot']) if run.get('snapshot') else None
        actual = {}
        if snapshot:
            try:
                actual = json.loads((snapshot/'raw/packet-info-after.json').read_text())
            except (OSError, ValueError):
                pass
        if run['workload'] == 'webserver':
            status_errors = driver_accounting(snapshot, 'webserver')['driver_http_status_errors'] if snapshot else ''
            evidence['http_status_errors'] = status_errors
            capacity = capacity and status_errors == 0
        evidence['observed_vm_core_budget'] = actual.get('num_vm_cores')
        evidence['observed_vm_count'] = actual.get('num_vms')
        if kind == 'reference':
            scenario_ok = (run.get('scenario') == 'hp-alone' and actual.get('num_vm_cores') == 8
                           and actual.get('num_vms') == 1)
        else:
            scenario_ok = bool(hi is not None and lo is not None and hi-lo >= .25 and
                               lp is not None and lp >= .5 and actual.get('num_vm_cores') == 8
                               and actual.get('num_vms') == 2)
        evidence['accepted'] = bool(run.get('status') == 'ok' and not run.get('analysis_exclusion') and
                                    capacity and scenario_ok)
        checks.append(evidence)
    expected_trials = {trial['trial_id'] for trial in plan.get('trials', [])}
    # Retries may repair a trial, but all failed attempts remain in the report and manifest.
    accepted_trials = {c['trial_id'] for c in checks if c['accepted']}
    report = {
        'kind': kind,
        'admission_profile': profile,
        'accepted': bool(expected_trials) and expected_trials.issubset(accepted_trials),
        'checks': checks,
        'manifest_sha256': hashlib.sha256((root/'run-manifest.csv').read_bytes()).hexdigest(),
        'criteria': 'Every planned trial needs one non-excluded successful attempt with all expected phase windows, finite measurements, settled completion/offered ratio 95–105%, no observed errors, and each high transition >=10000 successful requests. Colocation also requires high HP allocation to exceed low by >=0.25 sampled cores and low LP allocation >=0.5. Reference runs use HP alone with an eight-core reservation.',
        'limitations': [
            'These are admission checks, not proof of p99 precision.',
            'The HP-alone reference tests available capacity; it is not a static-partition colocation comparator.',
            'Cooldown sensitivity of HP is not established by this two-VM scenario: LC reclaim bypasses the pair gate.',
            'Demand visibility to useful execution is not instrumented.',
            'Collector overhead requires a separate paired comparison. Policy-call distributions are available only with --policy-timing; runtime resume does not establish useful application execution.',
        ],
    }
    if profile == 'pooled-transitions':
        report['criteria'] = 'Every planned trial requires a successful complete run, at least five correlated transitions, >=1000 successful requests in each high first-second window and >=10000 pooled per run, no observed errors, and aggregate settled completion/offered ratios separately for high and low phases between 95 and 105 percent. Allocation and core-budget checks are unchanged. Runs remain the independent units.'
    (root/'validation.json').write_text(json.dumps(report, indent=2)+'\n')
    return report

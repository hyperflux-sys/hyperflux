#!/usr/bin/env python3
"""Independent attempt scheduling for the existing evaluation entry points."""
from __future__ import annotations
import argparse
import csv
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import signal
import subprocess
import sys
import time

REPO = Path(__file__).resolve().parents[2]
DATA = REPO / 'plots/data'


def rows(path):
    with Path(path).open() as f:
        return list(csv.DictReader(f))


def write_json(path, value):
    with Path(path).open('x') as f:
        json.dump(value, f, indent=2, sort_keys=True)
        f.write('\n')


def capture(argv):
    p = subprocess.run(argv, cwd=REPO, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    return {'exit_code': p.returncode, 'output': p.stdout}


def output_storage(root):
    """Reject mounts that can serialize per-request telemetry on remote I/O."""
    existing = root.resolve()
    while not existing.exists():
        existing = existing.parent
    result = capture(['findmnt', '--json', '--target', str(existing),
                      '--output', 'TARGET,SOURCE,FSTYPE,OPTIONS'])
    try:
        if result['exit_code']:
            raise ValueError('findmnt failed')
        mount = json.loads(result['output'])['filesystems'][0]
        fstype = mount['fstype']
        options = mount['options'].split(',')
    except (ValueError, KeyError, IndexError, TypeError) as error:
        raise ValueError('Cannot verify output storage; choose a verified local filesystem') from error
    if (fstype in {'nfs', 'nfs4', 'cifs', 'smb3', '9p', 'ceph', 'lustre', 'afs'}
            or fstype.startswith('fuse.') or 'sync' in options):
        raise ValueError(f'Output mount {mount["target"]} ({fstype}) can block per-request '
                         'telemetry; use local asynchronous storage such as /tmp, '
                         'then archive after collection')
    return mount


def provenance():
    return dict(source_hashes={str(p.relative_to(REPO)): hashlib.sha256(p.read_bytes()).hexdigest()
                for p in list((REPO/'eval/common').glob('repetition*.py')) +
                [REPO/'eval/memcached/src/driver.rs', REPO/'bench/mini-colocation/run.sh', REPO/'scripts/run-colocation-scenario.sh'] +
                [REPO/'eval'/s/n for s in ['multi-runtime','bursty','colocation-sweep','alone-measure'] for n in ['run.sh','derive.py']]}, commit=capture(['git', 'rev-parse', 'HEAD']),
                dirty=capture(['git', 'status', '--porcelain']),
                diff=capture(['git', 'diff', '--binary']), host=platform.node(),
                kernel=platform.uname()._asdict(), cpu=capture(['lscpu']),
                affinity=sorted(os.sched_getaffinity(0)),
                command_line=Path('/proc/cmdline').read_text(),
                environment={k: v for k, v in os.environ.items() if k.startswith(
                    ('COLOCATION_', 'MINI_', 'MULTI_RUNTIME_', 'BURSTY_', 'CH_', 'FC_', 'TPCH_', 'X264_', 'FLUXION_'))
                    or k in {'SEED', 'CONNECTIONS', 'PIPELINE_WINDOW', 'PROFILE', 'KEYSPACE', 'VALUE_BYTES', 'CACHE_MB', 'COMPUTE_ITERS', 'HF_REPETITION_PHASE_ACCOUNTING', 'LIBRARY_PATH', 'RUSTFLAGS', 'PKG_CONFIG_PATH'}})


def make_plan(suite, repetitions=5, seed=20260922, mode='full', cases=None, rates=None,
              arms=None):
    cells = []
    if suite == 'multi-runtime':
        source = rows(DATA / suite / 'metrics.csv')
        cells = sorted({(r['config'], int(r['rate'])) for r in source})
        if mode in {'pilot', 'smoke'}:
            cells = [(c, r) for c, r in cells if c in {
                'hyperflux-alone-nospin', 'hyperflux-colocated', 'ch-alone-tap', 'ch-static-tap'}
                and r in {25000, 65000}]
    elif suite == 'bursty':
        manifest = dict(line.split('=', 1) for line in (DATA / suite / 'run.env').read_text().splitlines() if '=' in line)
        cells = [(c, 0) for c in manifest['cases'].split()]
    else:
        source = rows(DATA / 'colocation-sweep/summary.csv')
        selected_arms = list(arms) if arms is not None else ['colocated', 'isolated', 'isolated-spin8']
        required_settings = ({'nospin'} if 'isolated' in selected_arms else set()) | (
            {'spin8'} if 'isolated-spin8' in selected_arms else set())
        refs = {(r['app'], int(r['rate_rps']), r['setting'])
                for r in rows(DATA / 'alone-measure/summary.csv')}
        cells = sorted({(r['case'], int(r['rate_rps'])) for r in source})
        for c, r in cells:
            for setting in required_settings:
                if (c.split('-')[0], r, setting) not in refs:
                    raise ValueError(f'No historical {setting} reference for {c} {r}')
        if mode in {'pilot', 'smoke'}:
            cells = [(c, r) for c, r in cells if r == (100 if c == 'tpch-x264' else 30000)]
    if cases:
        unknown = set(cases) - {c for c, _ in cells}
        if unknown:
            raise ValueError(f'Unknown/unavailable cases: {sorted(unknown)}')
        cells = [(c, r) for c, r in cells if c in cases]
    if rates:
        cells = [(c, r) for c, r in cells if r in rates]
    if not cells:
        raise ValueError('Empty selection')
    rng = random.Random(seed)
    plan = []
    for rep in range(1, repetitions + 1):
        blocks = list(cells)
        rng.shuffle(blocks)
        for case, rate in blocks:
            block_arms = list(arms) if arms is not None else (
                ['colocated', 'isolated', 'isolated-spin8']
                if suite == 'colocation-sweep' else ['run'])
            rng.shuffle(block_arms)
            block = f'rep-{rep:02d}-{case}-{rate}'
            for arm in block_arms:
                plan.append(dict(id=f'{block}-{arm}', block=block, repetition=rep,
                                 case=case, rate=rate, arm=arm, order=len(plan)))
    return plan


def command(suite, attempt, out, smoke=False):
    case, rate, arm = attempt['case'], attempt['rate'], attempt['arm']
    target = 'alone-measure' if arm in {'isolated', 'isolated-spin8'} else suite
    cmd = ['bash', str(REPO / 'eval' / target / 'run.sh')]
    if suite == 'multi-runtime':
        cmd += ['--case', case, '--rates', str(rate), '--repetitions', '1', '--skip-plot']
    elif suite == 'bursty':
        cmd += ['--case', case, '--repetitions', '1', '--skip-plot', '--low-rate', '10000',
                '--high-rate', '30000', '--peak-rate', '50000', '--warmup-sec', '5',
                '--measured-sec', '60', '--phase-sec', '5', '--bucket-ms', '100',
                '--low-cores', '2', '--mid-cores', '4', '--high-cores', '6', '--be', 'x264',
                '--boot-vcpus', '8', '--hf-max-vcpus', '8', '--hf-lc-guaranteed-cores', '4',
                '--hf-be-guaranteed-cores', '0', '--cgroup-period-us', '1000', '--phase-model', 'bursty']
    else:
        app = case.split('-')[0]
        setting = 'spin8' if arm == 'isolated-spin8' else 'nospin'
        cmd += (['--app', app, '--setting', setting]
                if arm in {'isolated', 'isolated-spin8'} else ['--case', case])
        cmd += [f'--{app}-rates', str(rate), '--tpch-sf', '0.1']
    if suite != 'bursty':
        cmd += ['--prime', '10', '--prime-rate', '10000', '--drain', '10', '--measure', '30', '--cooldown', '10']
        if suite == 'colocation-sweep':
            cmd += ['--tpch-prime-rate', '50']
    cmd += ['--actuation', 'kflux', '--strict', '--out-root', str(out)]
    if smoke and suite != 'bursty':
        cmd += ['--prime', '1', '--drain', '1', '--measure', '2', '--cooldown', '1']
    return cmd


def preflight():
    errors = []
    if not os.access('/dev/kvm', os.R_OK | os.W_OK):
        errors.append('/dev/kvm is not readable/writable')
    if capture(['sudo', '-n', 'true'])['exit_code']:
        errors.append('passwordless sudo unavailable for existing Packet/kFlux setup')
    if not Path('/dev/kflux').exists() and not Path('/lib/modules', platform.release(), 'build').exists():
        errors.append('matching kernel headers unavailable for kFlux')
    for iface in ['hf-col-host', 'hf-col-dpdk']:
        if Path('/sys/class/net', iface).exists():
            errors.append(f'pre-existing interface {iface}')
    for proc in Path('/proc').glob('[0-9]*/comm'):
        try:
            if proc.read_text().strip() in {'fluxion', 'firecracker', 'cloud-hyperviso'}:
                errors.append(f'active VMM PID {proc.parent.name}')
        except OSError:
            pass
    return errors


def group_members(pgid):
    members = []
    for path in Path('/proc').glob('[0-9]*/stat'):
        try:
            fields = path.read_text().rsplit(')', 1)[1].split()
            if int(fields[2]) == pgid and fields[0] != 'Z':
                members.append(dict(pid=int(path.parent.name), start_ticks=int(fields[19])))
        except (OSError, ValueError, IndexError):
            pass
    return members


def finish_group(pgid):
    """Reap only the session/process group created for this attempt."""
    events = []
    for sig, delay in [(None, 1), (signal.SIGTERM, 5), (signal.SIGKILL, 2)]:
        members = group_members(pgid)
        if not members:
            return events, []
        if sig is not None:
            events.append(dict(signal=sig.name, members=members))
            try:
                os.killpg(pgid, sig)
            except ProcessLookupError:
                return events, []
            except PermissionError:
                events.append(capture(['sudo', '-n', 'kill', '-'+sig.name.removeprefix('SIG'), '--', '-'+str(pgid)]))
        deadline = time.monotonic() + delay
        while group_members(pgid) and time.monotonic() < deadline:
            time.sleep(.1)
    return events, group_members(pgid)


def binary_hashes():
    paths = ['hyperflux/target/release/fluxion', 'hyperflux/target/release/hf-ctl',
             'eval/scenarios/target/release/colocation-runner',
             'eval/memcached/target/release/memcached-driver',
             'eval/x264/target/release/x264-driver', 'hyperflux/kflux/kflux.ko']
    result = {}
    for relative in paths:
        path = REPO/relative
        if path.is_file():
            digest = hashlib.sha256()
            with path.open('rb') as stream:
                for data in iter(lambda: stream.read(1024*1024), b''):
                    digest.update(data)
            result[relative] = digest.hexdigest()
    return result


def execute(root, suite, plan, smoke=False, timeout=1200, dry=False, expected_inputs=None):
    for attempt in plan:
        dest = root / 'attempts' / attempt['id']
        if dest.exists():
            # Even interrupted or failed attempts are never run again implicitly.
            continue
        if expected_inputs:
            changed = [name for name, digest in expected_inputs.items()
                       if not (REPO/name).exists() or hashlib.sha256((REPO/name).read_bytes()).hexdigest() != digest]
            if changed:
                raise RuntimeError('Frozen execution inputs changed; use a new campaign: '+', '.join(changed))
        dest.mkdir(parents=True)
        argv = command(suite, attempt, dest / 'run', smoke)
        if dry:
            argv.append('--dry-run')
        module_before = Path('/dev/kflux').exists()
        write_json(dest / 'started.json', dict(attempt, argv=argv, started_ns=time.time_ns(),
                   provenance=provenance(), dry_run=dry, kflux_present_before=module_before))
        print(f"{attempt['order'] + 1}/{len(plan)} {attempt['id']}", flush=True)
        with (dest / 'stdout.log').open('x') as stdout, (dest / 'stderr.log').open('x') as stderr:
            child = subprocess.Popen(argv, cwd=REPO, stdout=stdout, stderr=stderr,
                                     start_new_session=True, env=dict(os.environ, SEED='1', X264_SEED='1'))
            write_json(dest/'process.json', dict(pid=child.pid, pgid=child.pid))
            timed_out = False
            try:
                rc = child.wait(timeout=timeout)
            except (subprocess.TimeoutExpired, KeyboardInterrupt):
                timed_out = True
                os.killpg(child.pid, signal.SIGTERM)
                try:
                    rc = child.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    os.killpg(child.pid, signal.SIGKILL)
                    rc = child.wait()
        cleanup_events, remaining = finish_group(child.pid)
        write_json(dest/'process-cleanup.json', dict(events=cleanup_events, remaining=remaining))
        write_json(dest / 'finished.json', dict(exit_code=rc, timed_out=timed_out, ended_ns=time.time_ns(),
                   binary_sha256=binary_hashes() if not dry else {}))
        if not dry:
            errors = preflight()
            if remaining:
                errors.append('attempt process group still has live members')
            if Path('/dev/kflux').exists() != module_before:
                errors.append('kFlux module/device state differs from before attempt')
            if errors:
                write_json(dest / 'cleanup-blocker.json', errors)
                raise RuntimeError('Cleanup needs inspection: ' + '; '.join(errors))
        if timed_out:
            raise RuntimeError('Attempt interrupted/timed out; retained. Inspect cleanup before resume.')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('suite', choices=['multi-runtime', 'bursty', 'colocation-sweep'])
    p.add_argument('--out-root', required=True, type=Path)
    p.add_argument('--mode', choices=['full', 'pilot', 'smoke'], default='full')
    p.add_argument('--repetitions', type=int, default=5)
    p.add_argument('--order-seed', type=int, default=20260922)
    p.add_argument('--cases', nargs='+')
    p.add_argument('--rates', type=int, nargs='+')
    p.add_argument('--arms', nargs='+', choices=['colocated', 'isolated', 'isolated-spin8'],
                   help='Colocation campaign arms; default: colocated isolated isolated-spin8')
    p.add_argument('--resume', action='store_true')
    p.add_argument('--analysis-only', action='store_true')
    p.add_argument('--dry-run', action='store_true')
    p.add_argument('--timeout', type=int, default=1200)
    a = p.parse_args()
    if a.repetitions < 1 or a.timeout < 1:
        p.error('repetitions and timeout must be positive')
    if a.arms and a.suite != 'colocation-sweep':
        p.error('--arms is only valid for colocation-sweep')
    if a.arms and len(a.arms) != len(set(a.arms)):
        p.error('--arms cannot contain duplicates')
    root = a.out_root.resolve()
    if root.exists() and not (root/'campaign.json').exists() and any(root.iterdir()):
        p.error('Nonempty output directory is not a repetition campaign; refusing to modify it')
    if a.analysis_only and not (root/'campaign.json').exists():
        p.error('No repetition campaign to analyze')
    if a.analysis_only:
        from repetition_analysis import analyze
        with (root/'runner.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            analyze(root)
        return
    try:
        storage = None if a.dry_run else output_storage(root)
    except ValueError as error:
        p.error(str(error))
    root.mkdir(parents=True, exist_ok=True)
    with (root / 'runner.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        path = root / 'campaign.json'
        if path.exists():
            if not a.resume:
                p.error('Campaign exists; use --resume. Existing attempts are immutable.')
            campaign = json.loads(path.read_text())
            if campaign['suite'] != a.suite or campaign['dry_run'] != a.dry_run:
                p.error('Cannot change suite or dry-run mode on resume')
            if campaign['provenance']['environment'] != provenance()['environment']:
                p.error('Recorded execution environment changed; use a new campaign and document the change')
        else:
            if a.resume:
                p.error('No campaign to resume')
            campaign = dict(schema=1, suite=a.suite, mode=a.mode, repetitions=a.repetitions,
                order_seed=a.order_seed, workload_seed=1, dry_run=a.dry_run, timeout=a.timeout,
                trace_rule='First completed, fully recorded repetition in planned order, irrespective of latency',
                plan=make_plan(a.suite, a.repetitions, a.order_seed, a.mode, a.cases, a.rates,
                               a.arms),
                output_storage=storage, provenance=provenance())
            write_json(path, campaign)
            for relative in campaign['provenance']['source_hashes']:
                copied = root/'source'/relative
                copied.parent.mkdir(parents=True, exist_ok=True)
                copied.write_bytes((REPO/relative).read_bytes())
            history = root / 'historical'
            history.mkdir()
            for source in [DATA / 'multi-runtime/run.env', DATA / 'multi-runtime/run-extra-60k-65k.env',
                           DATA / 'bursty/run.env', DATA / 'colocation-sweep/summary.csv', DATA / 'alone-measure/summary.csv']:
                (history / (source.parent.name + '-' + source.name)).write_bytes(source.read_bytes())
        execution_inputs = {name: digest for name, digest in campaign['provenance'].get('source_hashes', {}).items()
                            if name.endswith('.sh') or name.endswith('driver.rs') or name == 'eval/common/repetitions.py'}
        with open('/tmp/hyperflux-eval.lock', 'a') as host_lock:
            fcntl.flock(host_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            errors = [] if a.dry_run else preflight()
            if errors:
                print('\n'.join(errors), file=sys.stderr)
                return 2
            execute(root, a.suite, campaign['plan'], campaign['mode'] == 'smoke', campaign.get('timeout', a.timeout), a.dry_run, execution_inputs)
    if not a.dry_run:
        from repetition_analysis import analyze
        analyze(root)
    return 0


if __name__ == '__main__':
    sys.exit(main())

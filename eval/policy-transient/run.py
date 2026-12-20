#!/usr/bin/env python3
"""Reproducible policy sweeps using the existing mini-colocation runner."""
import argparse
import csv
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import re
import shutil
import signal
import subprocess
import sys
import time
import uuid

from cleanup_owned import owned_daemons

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
DEFAULTS = {'min-hold': 100, 'policy-interval': 10, 'cooldown': 500}
FIELDS = {'min-hold': 'min_hold_us', 'policy-interval': 'poll_us', 'cooldown': 'cooldown_ms'}
ENV = {'poll_us': 'FLUXION_POLL_US', 'min_hold_us': 'FLUXION_MIN_HOLD_US', 'cooldown_ms': 'FLUXION_COOLDOWN_MS'}
HEADER = ['workload', 'axis', 'value', 'unit', 'repetition', 'poll_us', 'min_hold_us', 'cooldown_ms',
          'low_rate_rps', 'high_rate_rps', 'phase_s', 'cycles', 'exit_code', 'result_dir',
          'scenario', 'admission_profile', 'trial_id', 'attempt', 'status', 'seed', 'execution_order', 'effective_verified', 'cleanup_ok']
STOP = False


def dump(path, data):
    temp = path.with_suffix(path.suffix + '.tmp')
    temp.write_text(json.dumps(data, indent=2) + '\n')
    temp.replace(path)


def capture(cmd):
    result = subprocess.run(cmd, cwd=REPO, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    return {'returncode': result.returncode, 'output': result.stdout}


def sha(path):
    with path.open('rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()


def effective_settings(directory):
    records = []
    for path in directory.rglob('*fluxion*.log'):
        for line in path.read_text(errors='replace').splitlines():
            line = re.sub(r'\x1b\[[0-9;]*m', '', line)
            if 'OrchestratorConfig overridden' in line:
                values = {k: int(v) for k, v in re.findall(r'(poll_us|min_hold_us|cooldown_ms|grant_ns|warmup_ms)=(\d+)', line)}
                records.append({'source': str(path), **values})
    return records


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--workload', choices=['all', 'memcached', 'webserver'], default='all')
    p.add_argument('--axis', choices=['all', *DEFAULTS], default='all')
    p.add_argument('--out-root', '--output-root', type=Path)
    p.add_argument('--mode', choices=['pilot', 'reference', 'full', 'single'], default='full')
    p.add_argument('--quick', action='store_true', help='Alias for pilot; retains 4 s warmup and 2 s phases')
    p.add_argument('--value', type=int, help='Single mode value; requires one axis')
    p.add_argument('--repetitions', type=int, default=5)
    p.add_argument('--timing-diagnostics', action='store_true', help='Pilot-only existing slow-pass timing; compare overhead against an uninstrumented pilot')
    p.add_argument('--policy-timing', action='store_true', help='Bounded samples of pure policy calls and adjacent execution intervals')
    p.add_argument('--runtime-transfer-telemetry', action='store_true', help='Existing correlated guest-runtime-resume evidence; not useful app execution')
    p.add_argument('--memcached-connections', type=int, default=64)
    p.add_argument('--memcached-pipeline-window', type=int, default=1)
    p.add_argument('--admission-profile', choices=['per-transition', 'pooled-transitions'], default='per-transition')
    p.add_argument('--pilot-cycles', type=int, default=1, help='Repeated transitions in the pilot; default preserves the quick smoke')
    p.add_argument('--reference-root', type=str, help='Full runs require a matching HP-alone capacity reference')
    p.add_argument('--pilot-root', type=str, help='Full runs require an accepted pilot validation.json')
    p.add_argument('--seed', type=int, default=20260922)
    p.add_argument('--max-attempts', type=int, default=1, help='Total attempts per trial, including retries')
    p.add_argument('--resume', action='store_true', help='Use saved plan; never replace an earlier attempt')
    p.add_argument('--timeout-sec', type=int, default=900)
    p.add_argument('--phase-sec', type=int, default=2)
    p.add_argument('--warmup', type=int, default=4)
    p.add_argument('--cycles', type=int, default=3)
    p.add_argument('--bucket-ms', type=int, default=100, help='Legacy option; quantiles use raw request windows')
    p.add_argument('--webserver-bin-sec', type=int, choices=[1], default=1)
    for workload, high in [('memcached', 60000), ('webserver', 50000)]:
        p.add_argument('--'+workload+'-low', type=int, default=10000)
        p.add_argument('--'+workload+'-high', type=int, default=high)
    p.add_argument('--min-hold-values', default='0 25 50 100 200 500 1000')
    p.add_argument('--poll-values', default='0 10 50 100 250 500 1000 2000 5000')
    p.add_argument('--cooldown-values', default='0 50 100 250 500 1000 2000')
    for flag in ['dry-run', 'skip-build', 'skip-plot', 'extract-only', 'analysis-only', 'plot-only']:
        p.add_argument('--'+flag, action='store_true')
    return p


def make_plan(a):
    if a.quick:
        a.mode = 'pilot'
    if min(a.repetitions, a.max_attempts, a.cycles, a.timeout_sec) < 1 or a.phase_sec < 2 or a.warmup < 4:
        raise ValueError('positive repetitions/attempts/cycles/timeout, phase >=2 s and warmup >=4 s required')
    if a.pilot_cycles < 1:
        raise ValueError('pilot cycles must be positive')
    if a.admission_profile == 'pooled-transitions' and (a.pilot_cycles if a.mode == 'pilot' else a.cycles) < 5:
        raise ValueError('pooled-transitions admission requires at least five cycles per run')
    if min(a.memcached_connections, a.memcached_pipeline_window) < 1:
        raise ValueError('Memcached connection and pipeline counts must be positive')
    if a.mode == 'full' and a.timing_diagnostics:
        raise ValueError('timing diagnostics are pilot/single only, not final sweep data')
    if a.mode == 'full' and a.repetitions < 5:
        raise ValueError('full sweeps require at least five independent repetitions')
    if a.mode == 'single' and (a.axis == 'all' or a.value is None or a.value < 0):
        raise ValueError('single requires --axis and nonnegative --value')
    values = dict(zip(DEFAULTS, [a.min_hold_values, a.poll_values, a.cooldown_values]))
    trials = []
    workloads = ['memcached', 'webserver'] if a.workload == 'all' else [a.workload]
    axes = list(DEFAULTS) if a.axis == 'all' else [a.axis]
    if a.mode in ('pilot', 'reference'):
        axes = ['policy-interval']  # One physical default per workload, not three duplicate cells.
    for w in workloads:
        low, high = getattr(a, w+'_low'), getattr(a, w+'_high')
        if not 0 < low < high:
            raise ValueError('require 0 < low offered rate < high offered rate')
        for axis in axes:
            vs = sorted(set(int(v) for v in values[axis].replace(',', ' ').split()) | {DEFAULTS[axis]})
            if a.mode in ('pilot', 'reference'):
                vs = [DEFAULTS[axis]]
            elif a.mode == 'single':
                vs = [a.value]
            if any(v < 0 or v > 2**64-1 for v in vs):
                raise ValueError('policy values must be unsigned 64-bit integers')
            for value in vs:
                for rep in range(1, (1 if a.mode == 'pilot' else a.repetitions)+1):
                    settings = {FIELDS[k]: v for k, v in DEFAULTS.items()}
                    settings[FIELDS[axis]] = value
                    trials.append(dict(workload=w, axis=axis, value=value, unit='ms' if axis=='cooldown' else 'us',
                                       repetition=rep, admission_profile=a.admission_profile, scenario='hp-alone' if a.mode=='reference' else 'colocation', **settings, low_rate_rps=low, high_rate_rps=high,
                                       phase_s=a.phase_sec, cycles=a.pilot_cycles if a.mode=='pilot' else a.cycles))
    rng = random.Random(a.seed)
    rng.shuffle(trials)
    for i, trial in enumerate(trials):
        trial.update(trial_id=f'trial-{i+1:04d}', seed=rng.randrange(1, 2**31))
    return {'schema_version': 1, 'options': vars(a) | {'out_root': str(a.out_root)}, 'trials': trials,
            'placement': placement(),
            'retry_rule': 'At most max_attempts total; original outcomes stay in manifest. No success-driven replacement.'}


def verify_source_defaults():
    source = (REPO/'hyperflux/hyperflux-vmm/src/orchestrator.rs').read_text()
    source = source.split('impl Default for OrchestratorConfig', 1)[1].split('impl ', 1)[0]
    patterns = {'poll_us': r'poll_interval_us: (\d+)', 'min_hold_us': r'min_hold_time: Duration::from_micros\((\d+)\)', 'cooldown_ms': r'cooldown_ms: (\d+)'}
    found = {k: int(re.search(pattern, source)[1]) for k, pattern in patterns.items()}
    if found != {FIELDS[k]: v for k,v in DEFAULTS.items()}:
        raise ValueError('Source defaults changed; revise experiment defaults before running')
    return found


def plot_python():
    return os.environ.get('PLOT_PYTHON') or sys.executable


def can_plot():
    return subprocess.run([plot_python(), '-c', 'import matplotlib'], stderr=subprocess.DEVNULL).returncode == 0


def placement():
    topology = json.loads(capture(['lscpu','-J','-e=CPU,CORE,SOCKET,ONLINE'])['output'])['cpus']
    allowed = os.sched_getaffinity(0)
    physical = {}
    for row in topology:
        cpu = int(row['cpu'])
        if cpu in allowed and row['online'] in (True, 'yes'):
            physical.setdefault((row['socket'], row['core']), []).append(cpu)
    groups = sorted(physical.values(), key=min)
    if len(groups) < 11:
        raise ValueError('need 10 distinct physical cores for Fluxion plus a disjoint driver core')
    return {'COLOCATION_ALLOWED_CORES': ','.join(str(min(g)) for g in groups[:10]),
            'COLOCATION_HOST_CORES': ','.join(str(c) for g in groups[10:] for c in g)}


def preflight(a):
    errors = []
    for proc in Path('/proc').glob('[0-9]*/comm'):
        try:
            if proc.read_text().strip() == 'fluxion':
                errors.append('another Fluxion process is active: PID '+proc.parent.name)
        except (OSError, ProcessLookupError):
            pass
    for cmd in ['ip', 'sudo', 'taskset', 'make', 'cargo', 'pkg-config', 'timeout']:
        if not shutil.which(cmd):
            errors.append('missing command '+cmd)
    if not os.access('/dev/kvm', os.R_OK | os.W_OK):
        errors.append('/dev/kvm not readable/writable')
    if shutil.which('sudo') and capture(['sudo', '-n', 'true'])['returncode']:
        errors.append('passwordless sudo required by the existing Packet/kFlux setup')
    if not Path('/dev/kflux').exists() and not Path('/lib/modules', platform.release(), 'build').exists():
        errors.append('matching kernel headers unavailable for the kFlux build')
    for iface in ['hf-col-host', 'hf-col-dpdk']:
        if Path('/sys/class/net', iface).exists():
            errors.append(f'{iface} already exists; refusing delegated cleanup of pre-existing interfaces')
    if a.skip_build:
        for path in ['hyperflux/target/release/fluxion', 'hyperflux/target/release/hf-ctl', 'eval/scenarios/target/release/colocation-runner']:
            if not os.access(REPO/path, os.X_OK):
                errors.append('missing executable '+path)
    if a.skip_build and (REPO/'hyperflux/target/release/fluxion').exists():
        if '--dpdk-af-packet-iface' not in capture([str(REPO/'hyperflux/target/release/fluxion'), '--help'])['output']:
            errors.append('Fluxion binary lacks dpdk-net; rebuild without --skip-build')
    return errors


def command(trial, a, directory):
    phases = [f'warmup:{a.warmup}:{trial["low_rate_rps"]}:false:false',
              f'low0:{a.phase_sec}:{trial["low_rate_rps"]}:true:false']
    for i in range(1, trial['cycles']+1):
        phases.extend([f'high{i}:{a.phase_sec}:{trial["high_rate_rps"]}:true:true',
                       f'low{i}:{a.phase_sec}:{trial["low_rate_rps"]}:true:false'])
    reference = trial.get('scenario') == 'hp-alone'
    cmd = [str(REPO/'bench/mini-colocation/run.sh'), '--mode', 'hyperflux-alone' if reference else 'hyperflux', '--lc', trial['workload'],
           '--be', 'tpch', '--rate-phases', ','.join(phases), '--be-phase', 'full', '--actuation', 'kflux',
           '--hf-lc-max-cores', '8', '--hf-lc-guaranteed-cores', '8' if reference else '4', '--hf-lc-spinning-vcpus', '0',
           '--hf-be-max-cores', '8', '--hf-be-guaranteed-cores', '0', '--hf-be-spinning-vcpus', '0',
           '--out-root', str(directory)]
    if getattr(a, 'runtime_transfer_telemetry', False):
        cmd += ['--runtime-transfer-telemetry']
    if trial['workload'] == 'webserver':
        cmd += ['--webserver-telemetry-interval', '1']
    if a.dry_run:
        cmd += ['--dry-run']
    return cmd


def run_attempt(trial, attempt, order, a, root):
    directory = root/'raw'/trial['trial_id']/f'attempt-{attempt:02d}'
    directory.mkdir(parents=True, exist_ok=False)
    env = os.environ.copy()
    # Pin the experiment contract. Other ambient tuning overrides are rejected in main.
    env.update({ENV[k]: str(trial[k]) for k in ENV})
    env.update(WARMUP_SECONDS='0', COLOCATION_SKIP_BUILD=str(int(a.skip_build)),
               COLOCATION_SKIP_EVALUATE='1', COLOCATION_BOUNDED_CORES='10',
               COLOCATION_TIMEOUT_SECONDS=str(a.timeout_sec), SEED=str(trial['seed']),
               COLOCATION_FAILURE_ROOT=str(directory/'failure-telemetry'))
    env['MEMCACHED_CONNECTIONS'] = str(getattr(a, 'memcached_connections', 64))
    env['MEMCACHED_PIPELINE_WINDOW'] = str(getattr(a, 'memcached_pipeline_window', 1))
    saved_plan = json.loads((root/'plan.json').read_text())
    env.update(saved_plan.get('placement', placement()))
    if a.timing_diagnostics:
        env['FLUXION_FAST_PASS_TIMING'] = '1'
    if getattr(a, 'policy_timing', False):
        env['FLUXION_POLICY_TIMING'] = '1'
    cmd = command(trial, a, directory)
    record = dict(trial, attempt=attempt, execution_order=order, result_dir=str(directory),
                  status='running', exit_code='', effective_verified=False, cleanup_ok=False)
    dump(directory/'attempt.json', record)
    dump(directory/'requested.json', {'command': cmd, 'environment': {k:v for k,v in env.items() if k.startswith(('COLOCATION_', 'FLUXION_', 'HF_', 'HYPERFLUX_', 'MEMCACHED_')) or k in ('SEED', 'LIBRARY_PATH', 'RUSTFLAGS', 'PKG_CONFIG_PATH')}})
    before_kflux = Path('/dev/kflux').exists()
    record['kflux_present_before'] = before_kflux
    dump(directory/'attempt.json', record)
    started = time.monotonic()
    with (directory/'stdout.log').open('w') as out, (directory/'stderr.log').open('w') as err:
        proc = subprocess.Popen(cmd, cwd=REPO, env=env, stdout=out, stderr=err, start_new_session=True)
        record['process_group'] = proc.pid
        dump(directory/'attempt.json', record)
        timed_out = False
        captured_daemons = []
        while proc.poll() is None:
            if STOP or time.monotonic()-started > a.timeout_sec+90:
                timed_out = not STOP
                captured_daemons = owned_daemons(proc.pid)
                dump(directory/'owned-daemons-before-stop.json', captured_daemons)
                saved = directory/'pre-stop-daemon'
                saved.mkdir(exist_ok=True)
                for daemon in captured_daemons:
                    try:
                        args = (Path('/proc')/str(daemon['pid'])/'cmdline').read_bytes().decode().split('\0')
                        telemetry = Path(args[args.index('--telemetry-output')+1])
                        for path in [telemetry, telemetry.with_suffix('.log'), telemetry.with_suffix('.pid')]:
                            if path.is_file():
                                shutil.copyfile(path, saved/f'{daemon["pid"]}-{path.name}')
                    except (OSError, ValueError, IndexError):
                        pass  # The daemon may have already exited; retain any copied evidence.
                os.killpg(proc.pid, signal.SIGTERM)
                try:
                    proc.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait()
                break
            time.sleep(.2)
    # Recover only daemons from this attempt's isolated process group. Fatal
    # exit can strand TASK_UNINTERRUPTIBLE kFlux waiters after the leader dies.
    remaining_daemons = owned_daemons(proc.pid) if not a.dry_run else []
    recovery = []
    for daemon in remaining_daemons:
        expected = next((d for d in captured_daemons if d['pid'] == daemon['pid']), daemon)
        recovery.append(capture(['sudo', '-n', sys.executable, str(HERE/'cleanup_owned.py'),
                                 '--pid', str(expected['pid']), '--pgid', str(expected['pgid']),
                                 '--start-ticks', str(expected['start_ticks'])]))
    if recovery:
        dump(directory/'cleanup-recovery.json', {'daemon_recovery': recovery})
        if all(r['returncode'] == 0 for r in recovery) and not before_kflux and Path('/dev/kflux').exists():
            unloaded = capture(['sudo', '-n', 'rmmod', 'kflux'])
            dump(directory/'cleanup-recovery.json', {'daemon_recovery': recovery, 'module_unload': unloaded})
    # Kernel device removal and orphan reaping can lag a successful teardown.
    # Bound this settling wait, and retain the actual conditions observed.
    deadline = time.monotonic()+5
    observations = []
    while True:
        try:
            os.killpg(proc.pid, 0)
            group_gone = False
        except ProcessLookupError:
            group_gone = True
        state = dict(process_group_gone=group_gone, kflux_present=Path('/dev/kflux').exists(),
                     interfaces_present=[name for name in ['hf-col-host','hf-col-dpdk']
                                         if Path('/sys/class/net', name).exists()])
        if not observations or state != observations[-1]:
            observations.append(state)
        clean = group_gone and (a.dry_run or (state['kflux_present'] == before_kflux and not state['interfaces_present']))
        if clean or time.monotonic() >= deadline:
            break
        time.sleep(.05)
    dump(directory/'cleanup-verification.json', {'verified': clean, 'observations': observations})
    effective = effective_settings(directory)
    verified = bool(effective) and all(all(rec.get(k) == trial[k] for k in ENV) for rec in effective)
    binaries = [REPO/'hyperflux/target/release/fluxion', REPO/'eval/scenarios/target/release/colocation-runner']
    binaries += [REPO/'hyperflux/target/release/hf-ctl', REPO/'deps/wrk2/wrk']
    for scenario_path in directory.rglob('scenario.json'):
        for vm in json.loads(scenario_path.read_text()).get('vms', []):
            if vm.get('guest_elf'):
                binaries.append(REPO/vm['guest_elf'])
    dump(directory/'binary-provenance.json', {str(p): sha(p) for p in binaries if p.exists()})
    dump(directory/'effective.json', {'verified': verified, 'records': effective})
    record.update(exit_code=proc.returncode, elapsed_s=time.monotonic()-started,
                  cleanup_ok=clean, effective_verified=verified,
                  status='interrupted' if STOP else 'timeout' if timed_out else 'dry_run' if a.dry_run and proc.returncode == 0 else
                  'ok' if proc.returncode==0 and verified and clean else 'failed')
    dump(directory/'attempt.json', record)
    return record


def write_manifest(root):
    records = [json.loads(p.read_text()) for p in sorted((root/'raw').glob('*/attempt-*/attempt.json'))]
    records.sort(key=lambda r:r['execution_order'])
    with (root/'run-manifest.csv').open('w', newline='') as f:
        writer = csv.DictWriter(f, HEADER, extrasaction='ignore')
        writer.writeheader()
        writer.writerows(records)
    return records


def analyze(root, plot=True):
    subprocess.run([sys.executable, str(HERE/'analyze.py'), '--root', str(root)], check=True)
    if plot and not can_plot():
        print(f'skipping plots: {plot_python()} cannot import matplotlib (set PLOT_PYTHON to one that can)', file=sys.stderr)
    elif plot:
        subprocess.run([plot_python(), str(HERE/'plot.py'), '--root', str(root)], check=True)


def admission_errors(evidence_root, current_root, options, kind):
    """Check design, completeness and provenance before using an admission report."""
    errors = []
    evidence_root = evidence_root.resolve()
    report = json.loads((evidence_root/'validation.json').read_text())
    plan = json.loads((evidence_root/'plan.json').read_text())
    if plan['options']['mode'] != kind or report.get('kind') != kind:
        errors.append(f'{kind} root contains a different experiment kind')
    for key in ['memcached_low', 'memcached_high', 'webserver_low', 'webserver_high', 'phase_sec', 'warmup']:
        if plan['options'][key] != getattr(options, key):
            errors.append(f'{kind} configuration mismatch: {key}')
    for key, default in [('admission_profile', 'per-transition'), ('memcached_connections', 64), ('memcached_pipeline_window', 1)]:
        if plan['options'].get(key, default) != getattr(options, key, default):
            errors.append(f'{kind} workload mismatch: {key}')
    for key in ['policy_timing', 'runtime_transfer_telemetry']:
        if bool(plan['options'].get(key)) != bool(getattr(options, key, False)):
            errors.append(f'{kind} instrumentation mismatch: {key}')
    if plan['options'].get('timing_diagnostics'):
        errors.append(f'instrumented {kind} cannot admit an uninstrumented full sweep')
    needed = {'memcached', 'webserver'} if options.workload == 'all' else {options.workload}
    if not needed.issubset({r['workload'] for r in report['checks']}):
        errors.append(f'{kind} did not validate every requested workload')
    if plan.get('placement') != json.loads((current_root/'plan.json').read_text()).get('placement'):
        errors.append(f'{kind} placement differs from full-sweep placement')
    current_metadata = json.loads((current_root/'metadata.json').read_text())
    previous_metadata = json.loads((evidence_root/'metadata.json').read_text())
    for key in ['host', 'kernel', 'commit', 'source_hashes']:
        if previous_metadata.get(key) != current_metadata.get(key):
            errors.append(f'{kind} {key} differs from current metadata')
    source_patch = evidence_root/'source.patch'
    if not source_patch.exists() or source_patch.read_bytes() != (current_root/'source.patch').read_bytes():
        errors.append(f'source diff differs from the validated {kind}')
    provenance = False
    for trial in plan['trials']:
        if trial['workload'] not in needed:
            continue
        paths = list((evidence_root/'raw'/trial['trial_id']).glob('attempt-*/binary-provenance.json'))
        if not paths:
            errors.append(f'{kind} binary provenance is missing for {trial["trial_id"]}')
        for path in paths:
            hashes = json.loads(path.read_text())
            if not hashes:
                errors.append(f'{kind} binary provenance is empty: {path}')
            provenance = provenance or bool(hashes)
            for binary, digest in hashes.items():
                if not Path(binary).exists() or sha(Path(binary)) != digest:
                    errors.append(f'{kind} binary changed: {binary}')
    if not provenance:
        errors.append(f'{kind} binary provenance is missing')
    if not report.get('accepted'):
        errors.append(f'{kind} did not pass workload validation')
    if report.get('manifest_sha256') != sha(evidence_root/'run-manifest.csv'):
        errors.append(f'{kind} validation is stale; regenerate analysis')
    return errors


def main():
    a = parser().parse_args()
    offline = a.analysis_only or a.extract_only or a.plot_only
    if (offline or a.resume) and not a.out_root:
        raise ValueError('analysis/plot/resume requires --out-root')
    root = (a.out_root or REPO/'results/policy-transient'/ (time.strftime('%Y%m%dT%H%M%SZ',time.gmtime())+'-'+uuid.uuid4().hex[:8])).resolve()
    if not root.is_relative_to((REPO/'results').resolve()):
        raise ValueError('all new output roots must be under repository results/')
    if offline:
        with (root/'runner.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if a.plot_only:
                subprocess.run([plot_python(),str(HERE/'plot.py'),'--root',str(root)],check=True)
            else:
                analyze(root, not a.skip_plot)
        return 0
    if a.resume:
        plan = json.loads((root/'plan.json').read_text())
        a = argparse.Namespace(**(vars(parser().parse_args([])) | plan['options']))
        a.out_root = root
    else:
        a.out_root = root
        plan = make_plan(a)
        root.mkdir(parents=True, exist_ok=False)
        dump(root/'plan.json', plan)
    print(f'Results: {root}', flush=True)
    with (root/'runner.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        # The existing colocation runner uses fixed Packet addresses; serialize live sweeps.
        if not a.dry_run:
            host_lock = open('/tmp/hyperflux-eval.lock', 'a')
            fcntl.flock(host_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if not (root/'source.patch').exists():
            (root/'source.patch').write_text(capture(['git','diff','--','hyperflux','scripts','eval/policy-transient'])['output'])
        if not (root/'metadata.json').exists():
            dump(root/'metadata.json', {'host': platform.node(), 'kernel': platform.release(), 'date_utc': time.strftime('%FT%TZ',time.gmtime()),
                 'commit': capture(['git','rev-parse','HEAD']), 'dirty': capture(['git','status','--short']),
                 'topology': capture(['lscpu','-J']), 'affinity': sorted(os.sched_getaffinity(0)),
                 'source_hashes': {str(p.relative_to(REPO)):sha(p) for p in [HERE/'run.py',HERE/'analyze.py',HERE/'runtime.py',HERE/'validate.py',HERE/'cleanup_owned.py',REPO/'hyperflux/fluxion/src/main.rs',REPO/'hyperflux/fluxion/src/dataplane.rs',REPO/'hyperflux/fluxion/src/dataplane/policy_timing.rs',REPO/'hyperflux/hyperflux-vmm/src/orchestrator.rs']}})
        errors = [] if a.dry_run else preflight(a)
        # Do not inherit hidden policy changes while claiming verified defaults.
        allowed = set()
        errors += [f'unset ambient tuning override {k}' for k in os.environ if k.startswith(('FLUXION_', 'COLOCATION_', 'HF_LC_', 'HF_BE_', 'HYPERFLUX_')) and k not in allowed]
        if plan.get('placement') != placement():
            errors.append('current CPU topology/affinity differs from the saved placement')
        defaults = verify_source_defaults()
        dump(root/'source-defaults.json', defaults)
        if a.mode == 'full' and not a.dry_run:
            for kind, option in [('pilot', a.pilot_root), ('reference', a.reference_root)]:
                if not option:
                    errors.append(f'full mode requires --{kind}-root with matching accepted validation')
                else:
                    errors.extend(admission_errors(Path(option), root, a, kind))
        dump(root/'preflight.json', {'errors': errors, 'dry_run': a.dry_run})
        if errors:
            (root/'summary.md').write_text('# Preflight blocked\n\n'+'\n'.join('- '+e for e in errors)+'\nNo VM trials executed.\n')
            print('\n'.join(errors), file=sys.stderr)
            return 2
        records = write_manifest(root)
        for rec in records:
            if rec['status'] == 'running':
                if not rec.get('process_group'):
                    raise ValueError('cannot reconcile an old running attempt without a process-group record')
                try:
                    os.killpg(rec['process_group'], 0)
                    raise ValueError('previous attempt process group is still alive; refusing overlapping execution')
                except ProcessLookupError:
                    pass
                clean = Path('/dev/kflux').exists() == rec.get('kflux_present_before') and not any(Path('/sys/class/net', x).exists() for x in ['hf-col-host','hf-col-dpdk'])
                rec.update(status='interrupted',exit_code=130,cleanup_ok=clean)
                dump(Path(rec['result_dir'])/'attempt.json',rec)
                if not clean:
                    raise ValueError('previous interrupted attempt has unverified cleanup')
        records = write_manifest(root)
        for trial in plan['trials']:
            previous = [r for r in records if r['trial_id']==trial['trial_id']]
            if any(r['status'] in ('ok','dry_run') for r in previous):
                continue
            for attempt in range(len(previous)+1, a.max_attempts+1):
                print(f'{trial["trial_id"]} {trial["workload"]} {trial["axis"]}={trial["value"]} repetition={trial["repetition"]} attempt={attempt}', flush=True)
                rec = run_attempt(trial, attempt, len(records)+1, a, root)
                records = write_manifest(root)
                if STOP or not rec['cleanup_ok']:
                    analyze(root, not a.skip_plot)
                    return 130 if STOP else 3
                if rec['status'] in ('ok','dry_run'):
                    break
        analyze(root, not a.skip_plot)
        return int(any(r['status'] not in ('ok','dry_run') for r in records))


def stop(signum, frame):
    global STOP
    STOP = True


if __name__ == '__main__':
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    try:
        sys.exit(main())
    except (ValueError, OSError, subprocess.CalledProcessError) as exc:
        print(f'policy-transient: {exc}', file=sys.stderr)
        sys.exit(2)

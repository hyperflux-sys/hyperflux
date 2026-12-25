"""Offline contract tests; no KVM or network mutations."""
import argparse
import csv
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import subprocess
import sys
import threading
import time

HERE = Path(__file__).resolve().parent

def module(name):
    spec=importlib.util.spec_from_file_location(name,HERE/(name+'.py'))
    value=importlib.util.module_from_spec(spec);spec.loader.exec_module(value);return value

runner=module('run')
analysis=module('analyze')
validation=module('validate')
accounting=module('accounting')
runtime=module('runtime')
cleanup=module('cleanup_owned')

# A plan needs 10 physical cores for Fluxion and one for the drivers. This fixed
# placement lets the tests make plans on a machine that has fewer.
PLACEMENT={'COLOCATION_ALLOWED_CORES':'0,1,2,3,4,5,6,7,8,9','COLOCATION_HOST_CORES':'10,11'}
RUN=[sys.executable,'-c',f'import sys; sys.path.insert(0,{str(HERE)!r}); import run; '
     f'run.placement=lambda: {PLACEMENT!r}; sys.exit(run.main())']

def setUpModule():
    # Runs must write below results/, which a fresh checkout does not have.
    (runner.REPO/'results').mkdir(exist_ok=True)
    fixed=patch.object(runner,'placement',return_value=PLACEMENT)
    fixed.start()
    unittest.addModuleCleanup(fixed.stop)

class HarnessTests(unittest.TestCase):
    def test_full_default_coverage_and_random_order(self):
        a=runner.parser().parse_args([])
        plan=runner.make_plan(a)
        self.assertEqual(len(plan['trials']),230)
        self.assertEqual(plan,runner.make_plan(a))
        cells={}
        for trial in plan['trials']:
            cells.setdefault((trial['workload'],trial['axis'],trial['value']),[]).append(trial)
            for axis,default in runner.DEFAULTS.items():
                if trial['axis']!=axis: self.assertEqual(trial[runner.FIELDS[axis]],default)
        self.assertTrue(all(len(v)==5 for v in cells.values()))
        self.assertNotEqual([t['axis'] for t in plan['trials']], sorted(t['axis'] for t in plan['trials']))
        self.assertEqual(len({t['seed'] for t in plan['trials']}),230)

    def test_defaults_added_and_pilot_has_settled_window(self):
        plan=runner.make_plan(runner.parser().parse_args(['--poll-values','50']))
        self.assertIn(10,{t['value'] for t in plan['trials'] if t['axis']=='policy-interval'})
        plan=runner.make_plan(runner.parser().parse_args(['--quick']))
        self.assertEqual(len(plan['trials']),2)
        self.assertGreaterEqual(plan['options']['warmup'],4)
        self.assertGreaterEqual(plan['options']['phase_sec'],2)

    def test_effective_settings_require_daemon_evidence(self):
        with tempfile.TemporaryDirectory(dir=runner.REPO/'results') as tmp:
            root=Path(tmp)
            self.assertEqual(runner.effective_settings(root),[])
            (root/'fluxion-a.log').write_text('\x1b[32mOrchestratorConfig overridden via env vars (sweep mode) poll_us=0 min_hold_us=100 cooldown_ms=500\x1b[0m\n')
            self.assertEqual(runner.effective_settings(root)[0]['poll_us'],0)

    def test_failed_trials_never_enter_performance_and_retries_not_independent(self):
        base=dict(workload='memcached',axis='policy-interval',value='10',unit='us',exit_code='0',
                  snapshot='/x',phase_summary_present=1,status='ok',trial_id='t1',up_first_p99_us=100)
        rows=[base,base|{'attempt':2,'up_first_p99_us':900},base|{'trial_id':'t2','exit_code':3,'status':'failed','up_first_p99_us':10000}]
        row=analysis.median_rows(rows)[0]
        self.assertEqual(row['ok_repetitions'],1)
        self.assertEqual(row['independent_trials'],2)
        self.assertEqual(row['up_first_p99_us_median'],100)
        self.assertEqual(row['failed_attempts'],1)
        row=analysis.median_rows([rows[-1]])[0]
        self.assertEqual(row['up_first_p99_us_median'],'')

    def test_exact_window_boundaries_errors_and_empty_are_distinct(self):
        rows=[dict(t_s=t,latency_us=10,ok=ok) for t,ok in [(0,True),(1,True),(1.5,False),(2,True)]]
        result=analysis.sample_window('memcached',rows,1,2,2)
        self.assertEqual(result['samples'],1)
        self.assertEqual(result['errors'],1)
        self.assertEqual(result['goodput_pct'],50)
        self.assertEqual(analysis.sample_window('memcached',[],1,2,2)['p99_us'],'')
        self.assertEqual(analysis.transition_rows_for_run({'snapshot':''}),[])
        self.assertEqual(analysis.policy_for_phase({},'high1')['policy_min_hold_blocks'],'')

    def test_reaction_endpoint_excludes_failed_harvests(self):
        events=[dict(t_s=1.01,recipient_role='latency_critical',cores=0),dict(t_s=1.02,recipient_role='latency_critical',cores=1)]
        self.assertAlmostEqual(analysis.first_harvest_us(events,'up',1,2),20000)
        self.assertEqual(analysis.first_harvest_us(events,'down',1,2),'')

    def test_command_pins_budget_and_seed_contract(self):
        a=runner.parser().parse_args(['--quick','--dry-run']);t=runner.make_plan(a)['trials'][0]
        cmd=runner.command(t,a,Path('/tmp/example'))
        self.assertIn('--dry-run',cmd)
        self.assertEqual(cmd[cmd.index('--actuation')+1],'kflux')
        self.assertEqual(cmd[cmd.index('--hf-lc-guaranteed-cores')+1],'4')
        self.assertIn('warmup:4:10000:false:false',cmd[cmd.index('--rate-phases')+1])

    def test_resume_dry_run_preserves_attempts_and_rejects_overwrite(self):
        with tempfile.TemporaryDirectory(dir=runner.REPO/'results') as tmp:
            root=Path(tmp)/'run'
            cmd=RUN+['--quick','--dry-run','--skip-plot','--out-root',str(root)]
            first=subprocess.run(cmd,capture_output=True,text=True)
            self.assertEqual(first.returncode,0,first.stderr)
            before={str(p):p.read_bytes() for p in root.glob('raw/*/attempt-*/*') if p.is_file()}
            resumed=subprocess.run(RUN+['--resume','--out-root',str(root)],capture_output=True,text=True)
            self.assertEqual(resumed.returncode,0,resumed.stderr)
            self.assertEqual(before,{str(p):p.read_bytes() for p in root.glob('raw/*/attempt-*/*') if p.is_file()})
            self.assertNotEqual(subprocess.run(cmd,capture_output=True).returncode,0)
            with (root/'run-manifest.csv').open() as f:
                self.assertEqual(len(list(csv.DictReader(f))),2)

    def test_attempt_failure_is_durable_before_aggregation(self):
        with tempfile.TemporaryDirectory(dir=runner.REPO/'results') as tmp:
            root=Path(tmp);a=runner.parser().parse_args(['--quick','--dry-run','--skip-plot'])
            plan=runner.make_plan(a);runner.dump(root/'plan.json',plan)
            with patch.object(runner,'command',return_value=['bash','-c','exit 7']):
                rec=runner.run_attempt(plan['trials'][0],1,1,a,root)
            self.assertEqual(rec['exit_code'],7)
            self.assertEqual(rec['status'],'failed')
            self.assertEqual(json.loads((Path(rec['result_dir'])/'attempt.json').read_text())['exit_code'],7)
            self.assertFalse(rec['effective_verified'])

    def test_source_defaults_and_exclusion(self):
        self.assertEqual(runner.verify_source_defaults(),{'poll_us':10,'min_hold_us':100,'cooldown_ms':500})
        row=dict(workload='memcached',axis='policy-interval',value='10',unit='us',exit_code='0',
                 snapshot='/x',phase_summary_present=1,status='ok',trial_id='t1',up_first_p99_us=100,analysis_exclusion='overlap')
        result=analysis.median_rows([row])[0]
        self.assertEqual(result['ok_repetitions'],0)
        self.assertEqual(result['excluded_attempts'],1)
        self.assertEqual(result['failed_attempts'],0)

    def test_interrupt_targets_only_attempt_process_group(self):
        with tempfile.TemporaryDirectory(dir=runner.REPO/'results') as tmp:
            root=Path(tmp);a=runner.parser().parse_args(['--quick','--dry-run','--skip-plot'])
            plan=runner.make_plan(a);runner.dump(root/'plan.json',plan)
            ready=root/'ready'
            guardian=subprocess.Popen(['sleep','15'],start_new_session=True)
            def interrupt():
                for _ in range(100):
                    if ready.exists():
                        runner.stop(None,None)
                        return
                    time.sleep(.02)
            watcher=threading.Thread(target=interrupt)
            watcher.start()
            try:
                with patch.object(runner,'command',return_value=['bash','-c','trap "exit 42" TERM; touch "$1"; sleep 10','fixture',str(ready)]):
                    rec=runner.run_attempt(plan['trials'][0],1,1,a,root)
                self.assertEqual(rec['status'],'interrupted')
                self.assertIsNone(guardian.poll())
            finally:
                watcher.join();runner.STOP=False;guardian.terminate();guardian.wait()

    def test_reference_uses_existing_alone_runner_and_eight_core_reservation(self):
        a=runner.parser().parse_args(['--mode','reference','--dry-run','--skip-plot'])
        plan=runner.make_plan(a)
        self.assertEqual(len(plan['trials']),10)
        for trial in plan['trials']:
            self.assertEqual(trial['scenario'],'hp-alone')
            self.assertEqual(trial['value'],10)
            cmd=runner.command(trial,a,Path('/tmp/example'))
            self.assertEqual(cmd[cmd.index('--mode')+1],'hyperflux-alone')
            self.assertEqual(cmd[cmd.index('--hf-lc-guaranteed-cores')+1],'8')

    def test_admission_requires_every_planned_trial_and_complete_windows(self):
        with tempfile.TemporaryDirectory(dir=runner.REPO/'results') as tmp:
            root=Path(tmp)
            (root/'plan.json').write_text(json.dumps({'options':{'mode':'reference'},'trials':[{'trial_id':'t1'},{'trial_id':'t2'}]}))
            (root/'run-manifest.csv').write_text('trial_id\nt1\nt2\n')
            snapshot=root/'snapshot';(snapshot/'raw').mkdir(parents=True)
            (snapshot/'raw/packet-info-after.json').write_text(json.dumps({'num_vm_cores':8,'num_vms':1}))
            run=dict(trial_id='t1',workload='memcached',status='ok',scenario='hp-alone',cycles=1,result_dir='r1',snapshot=str(snapshot))
            window=dict(result_dir='r1',first_window_s=1,second_window_s=1,first_samples=20000,second_samples=20000,
                        first_errors=0,second_errors=0,second_goodput_pct=100,first_p99_us=50,second_p99_us=50)
            rows=[window|dict(phase='high1',transition='up'),window|dict(phase='low1',transition='down')]
            report=validation.validate(root,[run],rows)
            self.assertTrue(report['checks'][0]['accepted'])
            self.assertFalse(report['accepted'])  # The planned second trial never ran.
            runs=[run,run|dict(trial_id='t2',result_dir='r2')]
            rows += [r|dict(result_dir='r2') for r in rows]
            self.assertTrue(validation.validate(root,runs,rows)['accepted'])
            rows[-1]['second_errors']=''
            self.assertFalse(validation.validate(root,runs,rows)['accepted'])
            rows[-1]['second_errors']=0
            rows[-1]['first_p99_us']=float('nan')
            self.assertFalse(validation.validate(root,runs,rows)['accepted'])
            rows[-1]['first_p99_us']=50
            (snapshot/'raw/packet-info-after.json').write_text(json.dumps({'num_vm_cores':16,'num_vms':1}))
            self.assertFalse(validation.validate(root,runs,rows)['accepted'])

    def test_full_admission_checks_reference_kind_provenance_and_staleness(self):
        with tempfile.TemporaryDirectory(dir=runner.REPO/'results') as tmp:
            base=Path(tmp);previous=base/'reference';current=base/'full'
            previous.mkdir();current.mkdir()
            a=runner.parser().parse_args(['--workload','memcached'])
            options=vars(a)|{'mode':'reference'}
            plan={'options':options,'placement':{},'trials':[{'trial_id':'t1','workload':'memcached'}]}
            metadata={'host':'fixture','kernel':'fixture','commit':{'output':'abc'}}
            for root in [previous,current]:
                runner.dump(root/'metadata.json',metadata)
                runner.dump(root/'plan.json',plan)
                (root/'source.patch').write_text('fixture patch')
            (previous/'run-manifest.csv').write_text('fixture manifest')
            report={'kind':'reference','accepted':True,'checks':[{'workload':'memcached'}],
                    'manifest_sha256':runner.sha(previous/'run-manifest.csv')}
            runner.dump(previous/'validation.json',report)
            binary=base/'fixture-binary';binary.write_bytes(b'original')
            attempt=previous/'raw/t1/attempt-01';attempt.mkdir(parents=True)
            runner.dump(attempt/'binary-provenance.json',{str(binary):runner.sha(binary)})
            self.assertEqual(runner.admission_errors(previous,current,a,'reference'),[])
            binary.write_bytes(b'changed')
            self.assertTrue(any('binary changed' in e for e in runner.admission_errors(previous,current,a,'reference')))
            binary.write_bytes(b'original')
            (previous/'run-manifest.csv').write_text('new attempt')
            self.assertTrue(any('stale' in e for e in runner.admission_errors(previous,current,a,'reference')))
            self.assertTrue(any('different experiment kind' in e for e in runner.admission_errors(previous,current,a,'pilot')))

    def test_completion_rate_uses_completion_clock_not_submission_cohort(self):
        samples=[dict(t_s=.9,complete_s=1.1,latency_us=200000,ok=True),
                 dict(t_s=1.9,complete_s=2.1,latency_us=200000,ok=True)]
        early=analysis.sample_window('memcached',samples,0,1,1)
        late=analysis.sample_window('memcached',samples,1,2,1)
        self.assertEqual(early['samples'],1)
        self.assertEqual(early['completed_per_s'],0)
        self.assertEqual(late['samples'],1)
        self.assertEqual(late['completed_per_s'],1)
        samples[0]['complete_s']=None
        self.assertEqual(analysis.sample_window('memcached',samples,0,1,1)['completed_per_s'],'')

    def test_memcached_accounting_preserves_missed_and_incomplete_without_timeout_inference(self):
        with tempfile.TemporaryDirectory(dir=runner.REPO/'results') as tmp:
            snapshot=Path(tmp);(snapshot/'memcached').mkdir()
            summary=dict(duration_s=2,offered_ops=200,scheduled_ops=180,sent_ops=150,total_ops=140,
                         missed_schedule_ops=50,late_schedule_miss_ops=30,incomplete_ops=10,
                         errors=3,status_counts={'success':137,'error':3},latency_valid=False)
            runner.dump(snapshot/'memcached/summary.json',summary)
            row=accounting.extract(snapshot,'memcached')
            self.assertEqual(row['driver_missed_schedule_ops'],50)
            self.assertEqual(row['driver_incomplete_ops'],10)
            self.assertEqual(row['driver_responses'],140)
            self.assertEqual(row['driver_success_rate_per_s'],68.5)
            self.assertEqual(row['driver_timed_out_requests'],'')
            self.assertFalse(row['driver_latency_valid'])
            summary.pop('scheduled_ops');runner.dump(snapshot/'memcached/summary.json',summary)
            self.assertEqual(accounting.extract(snapshot,'memcached')['driver_scheduled_ops'],'')

    def test_webserver_accounting_excludes_warmup_and_preserves_unknown_outcomes(self):
        with tempfile.TemporaryDirectory(dir=runner.REPO/'results') as tmp:
            snapshot=Path(tmp);(snapshot/'webserver').mkdir()
            runner.dump(snapshot/'webserver/summary.json',dict(duration_s=6,measured_requests=200,errors=2,
                phases=[dict(measured=False,duration_s=4,target_rps=1000),dict(measured=True,duration_s=2,target_rps=100)]))
            row=accounting.extract(snapshot,'webserver')
            self.assertEqual(row['driver_measured_duration_s'],2)
            self.assertEqual(row['driver_offered_ops'],200)
            self.assertEqual(row['driver_response_rate_per_s'],100)
            self.assertEqual(row['driver_success_responses'],'')
            self.assertEqual(row['driver_sent_ops'],'')
            self.assertEqual(row['driver_timed_out_requests'],'')

    def test_webserver_status_errors_need_complete_unique_raw_bins(self):
        with tempfile.TemporaryDirectory(dir=runner.REPO/'results') as tmp:
            snapshot=Path(tmp);raw=snapshot/'webserver/raw';raw.mkdir(parents=True)
            runner.dump(snapshot/'webserver/summary.json',dict(intervals=[
                dict(phase_name='high1',bin_index=0,measured=True),
                dict(phase_name='high1',bin_index=1,measured=True)]))
            lines=['HF_INTERVAL phase=warmup bin=0 measured=0 status_errors=99',
                   'HF_INTERVAL phase=high1 bin=0 measured=1 status_errors=2',
                   'HF_INTERVAL phase=high1 bin=1 measured=1 status_errors=3']
            (raw/'wrk2-phased.stdout').write_text('\n'.join(lines))
            self.assertEqual(accounting.extract(snapshot,'webserver')['driver_http_status_errors'],5)
            (raw/'wrk2-phased.stdout').write_text('\n'.join(lines[:-1]))
            self.assertEqual(accounting.extract(snapshot,'webserver')['driver_http_status_errors'],'')
            (raw/'wrk2-phased.stdout').write_text('\n'.join(lines+[lines[-1]]))
            self.assertEqual(accounting.extract(snapshot,'webserver')['driver_http_status_errors'],'')

    def test_allocation_stability_uses_time_order_and_reports_missing_samples(self):
        samples=[dict(role='latency_critical',t_s=t,active=n) for t,n in [(2,7),(1.8,4),(1.2,2),(1.1,2)]]
        report=analysis.allocation_stability(samples,'latency_critical',1,2)
        self.assertEqual(report['samples'],3)
        self.assertEqual(report['min'],2)
        self.assertEqual(report['max'],4)
        self.assertEqual(report['count_changes'],1)
        self.assertGreater(report['stddev'],0)
        self.assertEqual(analysis.allocation_stability(samples,'best_effort',1,2)['stddev'],'')
        self.assertEqual(analysis.allocation_stability(samples,'latency_critical',1,1.15)['count_changes'],'')

    def test_delayed_warmup_responses_do_not_enter_measured_completion_counts(self):
        with tempfile.TemporaryDirectory(dir=runner.REPO/'results') as tmp:
            snapshot=Path(tmp)
            phases=[dict(name='warmup',measured=False,start_offset_ns=0,end_offset_ns=1000000000),
                    dict(name='high1',measured=True,start_offset_ns=1000000000,end_offset_ns=3000000000,lc_rate_qps=1)]
            samples=[dict(t_s=.9,complete_s=1.2,latency_us=300000,ok=True),
                     dict(t_s=1.1,complete_s=1.3,latency_us=200000,ok=True)]
            with patch.object(analysis,'phase_windows',return_value=(phases,1,0)), patch.object(analysis,'load_memcached_samples',return_value=samples):
                rows=analysis.transition_rows_for_run(dict(snapshot=str(snapshot),workload='memcached'))
            self.assertEqual(rows[0]['first_completed_per_s'],1)
            self.assertEqual(rows[0]['first_samples'],1)

    def test_policy_timing_excludes_warmup_and_cross_window_intervals(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);(root/'raw').mkdir()
            runner.dump(root/'raw/phase_windows.json', {'phases': [
                dict(name='warmup', measured=False, start_tsc=0, end_tsc=1000),
                dict(name='high1', measured=True, start_tsc=1000, end_tsc=3000)]})
            runner.dump(root/'raw/packet-info-after.json', dict(host_tsc_freq_hz=1000,
                policy_timing=dict(enabled=True, stride=128, dropped=2,
                    samples=[[500,510,400],[1100,1110,900],[1200,1220,1190],[2100,2130,2090],[2990,3010,2980]])))
            rows=runtime.policy_windows(root)
            self.assertEqual(rows[0]['policy_duration_samples'],2)
            self.assertEqual(rows[0]['policy_interval_samples'],1)
            self.assertEqual(rows[0]['policy_duration_mean_us'],15000)
            self.assertEqual(rows[1]['policy_duration_samples'],1)
            self.assertEqual(rows[1]['dropped_samples'],2)

    def test_observed_capacity_requires_baseline_and_actual_increase(self):
        rows=[dict(role='latency_critical', t_s=t, active=n) for t,n in [(0.9,1),(1.1,1),(1.2,2),(1.3,3)]]
        self.assertAlmostEqual(analysis.observed_capacity_increase(rows,'latency_critical',1,2),200000)
        self.assertEqual(analysis.observed_capacity_increase(rows,'best_effort',1,2),'')
        self.assertEqual(analysis.observed_capacity_increase(rows,'latency_critical',0,0.5),'')

    def test_pooled_transition_profile_requires_longer_runs(self):
        args=['--workload','memcached','--admission-profile','pooled-transitions']
        with self.assertRaises(ValueError):runner.make_plan(runner.parser().parse_args(args))
        plan=runner.make_plan(runner.parser().parse_args(args+['--mode','pilot','--pilot-cycles','5']))
        self.assertEqual(plan['trials'][0]['cycles'],5)
        self.assertEqual(plan['trials'][0]['admission_profile'],'pooled-transitions')
        self.assertEqual(len(plan['trials']),1)

    def test_pooled_memcached_quantile_uses_requests_not_phase_quantiles(self):
        samples=[dict(t_s=t,latency_us=value,ok=ok) for t,value,ok in
                 [(0.9,9999,True),(1,1,True),(1.9,2,True),(2,900,True),(5,100,True),(5.2,1000,False),(6,500,True)]]
        transitions=[dict(transition='up',phase_start_s=t,first_window_s=1,second_window_s=1) for t in [1,5]]
        with patch.object(analysis,'load_memcached_samples',return_value=samples):
            result=analysis.pooled_memcached_windows(Path('/unused'),transitions)
        self.assertEqual(result['up_pooled_first_samples'],3)
        self.assertAlmostEqual(result['up_pooled_first_p99_us'],98.04)
        self.assertEqual(result['up_pooled_second_samples'],2)
        self.assertEqual(result['down_pooled_first_samples'],0)
        self.assertEqual(result['down_pooled_first_p99_us'],'')

    def test_pooled_admission_retains_run_and_window_requirements(self):
        with tempfile.TemporaryDirectory(dir=runner.REPO/'results') as tmp:
            root=Path(tmp);snap=root/'snapshot';(snap/'raw').mkdir(parents=True)
            runner.dump(root/'plan.json',{'options':{'mode':'reference','admission_profile':'pooled-transitions'},'trials':[{'trial_id':'t1'}]})
            (root/'run-manifest.csv').write_text('trial_id\nt1\n')
            runner.dump(snap/'raw/packet-info-after.json',{'num_vm_cores':8,'num_vms':1})
            run=dict(trial_id='t1',workload='memcached',status='ok',scenario='hp-alone',cycles=5,result_dir='r1',snapshot=str(snap),up_pooled_first_samples=12500)
            rows=[]
            for i in range(1,6):
                for direction,prefix,rate in [('up','high',2500),('down','low',500)]:
                    rows.append(dict(result_dir='r1',phase=f'{prefix}{i}',transition=direction,first_window_s=1,second_window_s=3,
                        first_samples=rate,second_samples=rate*3,first_errors=0,second_errors=0,second_goodput_pct=100,
                        first_p99_us=50,second_p99_us=50,second_offered_requests=rate*3,second_completed_per_s=rate))
            self.assertTrue(validation.validate(root,[run],rows)['accepted'])
            run['up_pooled_first_samples']=9999
            self.assertFalse(validation.validate(root,[run],rows)['accepted'])
            run['up_pooled_first_samples']=12500
            rows[0]['first_samples']=999
            self.assertFalse(validation.validate(root,[run],rows)['accepted'])
            rows[0]['first_samples']=2500
            for row in rows:
                if row['transition']=='down':row['second_completed_per_s']=400
            self.assertFalse(validation.validate(root,[run],rows)['accepted'])

    def test_dry_run_does_not_claim_preexisting_network_resources(self):
        with tempfile.TemporaryDirectory(dir=runner.REPO/'results') as tmp:
            root=Path(tmp)
            a=runner.parser().parse_args(['--quick','--dry-run','--skip-plot','--out-root',str(root)])
            plan=runner.make_plan(a);runner.dump(root/'plan.json',plan)
            exists=Path.exists
            def preexisting(path):
                if str(path) in ['/sys/class/net/hf-col-host','/sys/class/net/hf-col-dpdk']:return True
                return exists(path)
            with patch.object(runner,'command',return_value=['/bin/true']),patch.object(Path,'exists',preexisting):
                result=runner.run_attempt(plan['trials'][0],1,1,a,root)
            self.assertEqual(result['status'],'dry_run')
            self.assertTrue(result['cleanup_ok'])

    def test_cleanup_identity_rejects_reused_pid_and_other_process_groups(self):
        expected=dict(pid=123,pgid=100,start_ticks=456)
        actual=expected|dict(comm='fluxion',state='Z')
        self.assertTrue(cleanup.matches(actual,expected))
        for changed in [dict(start_ticks=457),dict(pgid=101),dict(comm='unrelated')]:
            self.assertFalse(cleanup.matches(actual|changed,expected))
        self.assertFalse(cleanup.matches(None,expected))
        with patch.object(cleanup,'identity',return_value=actual|dict(start_ticks=457)),patch.object(cleanup.os,'pidfd_open') as opened:
            with self.assertRaises(ValueError):cleanup.recover(expected)
            opened.assert_not_called()

    def test_cleanup_missing_daemon_does_not_open_device_or_signal(self):
        with patch.object(cleanup,'identity',return_value=None),patch.object(cleanup.os,'open') as opened,patch.object(cleanup.os,'pidfd_open') as pidfd:
            result=cleanup.recover(dict(pid=123,pgid=100,start_ticks=456))
        self.assertEqual(result['outcome'],'already_gone')
        opened.assert_not_called();pidfd.assert_not_called()

if __name__=='__main__': unittest.main()

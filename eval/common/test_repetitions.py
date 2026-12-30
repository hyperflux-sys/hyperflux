import importlib.util
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).parent))
import repetitions as rep
import repetition_analysis as analysis
spec = importlib.util.spec_from_file_location('bursty', Path(__file__).parents[1]/'bursty/derive.py')
bursty = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bursty)


class RepetitionTests(unittest.TestCase):
    def test_storage_admission_rejects_network_and_sync_outputs(self):
        for fstype, options in [('nfs4', 'rw,relatime,sync'),
                                ('nfs', 'rw'), ('cifs', 'rw'),
                                ('ext4', 'rw,sync')]:
            with self.subTest(fstype=fstype, options=options):
                with patch.object(rep, 'capture', return_value={
                    'exit_code': 0, 'output': __import__('json').dumps({
                        'filesystems': [dict(target='/mnt', source='test',
                                             fstype=fstype, options=options)]})}):
                    with self.assertRaisesRegex(ValueError, 'local'):
                        rep.output_storage(Path('/tmp'))
        with tempfile.TemporaryDirectory() as tmp:
            storage = rep.output_storage(Path(tmp) / 'not-created' / 'results')
            self.assertIn('fstype', storage)
            self.assertFalse((Path(tmp) / 'not-created').exists())

    def test_order_and_pairing(self):
        plan = rep.make_plan('colocation-sweep', 5)
        self.assertEqual(plan, rep.make_plan('colocation-sweep', 5))
        self.assertNotEqual(plan, rep.make_plan('colocation-sweep', 5, seed=2))
        self.assertEqual(len(plan), 405)
        for i in range(0, len(plan), 3):
            block = plan[i:i+3]
            self.assertEqual({r['block'] for r in block}, {block[0]['block']})
            self.assertEqual({r['arm'] for r in block},
                             {'isolated', 'isolated-spin8', 'colocated'})
        self.assertEqual(len({r['id'] for r in plan}),len(plan))

    def test_spin_only_campaign_uses_existing_alone_runner_and_kflux(self):
        plan = rep.make_plan('colocation-sweep', 5, arms=['isolated-spin8'])
        self.assertEqual(len(plan), 135)
        self.assertEqual({r['arm'] for r in plan}, {'isolated-spin8'})
        self.assertEqual(len({r['id'] for r in plan}), len(plan))
        cmd = rep.command('colocation-sweep', plan[0], Path('/tmp/test'))
        self.assertIn('alone-measure/run.sh', cmd[1])
        self.assertEqual(cmd[cmd.index('--setting')+1], 'spin8')
        self.assertEqual(cmd[cmd.index('--actuation')+1], 'kflux')

    def test_all_hyperflux_commands_require_kflux(self):
        for suite in ['multi-runtime','bursty','colocation-sweep']:
            for attempt in rep.make_plan(suite,1,mode='pilot'):
                cmd=rep.command(suite,attempt,Path('/tmp/test'))
                self.assertEqual(cmd[cmd.index('--actuation')+1],'kflux')
                self.assertNotIn('affinity',cmd)

    def test_pilot(self):
        plan=rep.make_plan('multi-runtime',5,mode='pilot')
        self.assertEqual(len(plan),40)
        self.assertEqual({r['rate'] for r in plan},{25000,65000})
        self.assertIn('--mid-cores',rep.command('bursty',dict(case='hyperflux-colocated',rate=0,arm='run'),Path('/tmp/test')))

    def test_spread(self):
        self.assertEqual(analysis.spread([1,2,10,20,30])['median'],10)
        self.assertEqual(analysis.quantile([1,3],.25),1.5)
        self.assertEqual(analysis.spread([None,'nan'])['n'],0)

    def test_paired_ratio_not_ratio_of_medians(self):
        records=[]
        for i,(a,c) in enumerate([(1,10),(10,20),(100,30)]):
            for arm,value in [('isolated',a),('colocated',c)]:
                records.append(dict(block=str(i),case='x',rate=1,arm=arm,p99_us=value,latency_valid=True))
        ratios=analysis.paired_ratios(records)
        self.assertEqual(analysis.spread(r['ratio'] for r in ratios)['median'],2)
        records[0]['latency_valid']=False
        self.assertIsNone(analysis.paired_ratios(records)[0]['ratio'])
        self.assertIsNone(analysis.paired_ratios(records[1:])[0]['ratio'])

    def test_phase_boundary_and_crossing(self):
        records=[dict(submit_s=s,complete_s=c,ok=True) for s,c in [(4.9,5.1),(5,6),(9.9,11),(10,10.1)]]
        result=bursty.phase_counts(records,dict(start_s=5,end_s=10,rate_rps=1))
        self.assertEqual(result['completed_requests'],2)
        self.assertEqual(result['window_completions'],2)
        self.assertEqual(result['cross_boundary_completions'],1)
        self.assertEqual(result['achieved_offered_ratio'],'0.4')
        self.assertEqual(result['incomplete_requests'],'')

    def test_resume_never_retries_incomplete_attempt(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            (root/'attempts'/'attempt').mkdir(parents=True)
            with patch.object(rep.subprocess,'Popen',side_effect=AssertionError('must not execute')):
                rep.execute(root,'bursty',[dict(id='attempt')])

    def test_missing_runs_stay_in_counts(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            plan=rep.make_plan('multi-runtime',2,mode='pilot')
            (root/'campaign.json').write_text(json.dumps(dict(suite='multi-runtime',plan=plan,dry_run=False,trace_rule='first')))
            summaries=analysis.analyze(root)
            self.assertEqual(sum(s['planned'] for s in summaries),16)
            self.assertEqual(sum(s['completed'] for s in summaries),0)
            self.assertTrue(all(s['p99_us']['n']==0 for s in summaries))


class PhaseAccountingTests(unittest.TestCase):
    def test_missing_raw_is_not_zero_completions(self):
        result=bursty.phase_counts([],dict(start_s=0,end_s=5,rate_rps=10000),available=False)
        self.assertEqual(result['raw_data_status'],'missing')
        self.assertEqual(result['completed_requests'],'')
        self.assertEqual(result['offered_requests'],50000)

    def test_sent_distinguishes_incomplete_and_unsent(self):
        result=bursty.phase_counts([dict(submit_s=1,complete_s=3,ok=True)],
                                  dict(start_s=0,end_s=2,rate_rps=5),sent=3)
        self.assertEqual(result['incomplete_requests'],2)
        self.assertEqual(result['unrecorded_offers'],9)
        self.assertEqual(result['incomplete_count_status'],'recorded')


class FailureTests(unittest.TestCase):
    def test_historical_output_directory_is_not_modified(self):
        import subprocess
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            (root/'summary.csv').write_text('historical evidence')
            result=subprocess.run([sys.executable,str(Path(rep.__file__)), 'multi-runtime',
                '--out-root',str(root),'--dry-run'],capture_output=True,text=True)
            self.assertNotEqual(result.returncode,0)
            self.assertEqual([p.name for p in root.iterdir()],['summary.csv'])
            self.assertEqual((root/'summary.csv').read_text(),'historical evidence')

    def test_nonfinite_and_invalid_values_do_not_become_zero(self):
        self.assertIsNone(analysis.number(''))
        self.assertIsNone(analysis.number('inf'))
        self.assertIsNone(analysis.spread([])['median'])

    def test_changed_execution_inputs_block_unstarted_attempt(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(RuntimeError,'Frozen execution inputs changed'):
                rep.execute(Path(tmp),'bursty',[dict(id='new')],expected_inputs={'missing-input':'abc'})
            self.assertFalse((Path(tmp)/'attempts'/'new').exists())

    def test_resume_skips_finished_failure(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            attempt=root/'attempts'/'failed'
            attempt.mkdir(parents=True)
            (attempt/'finished.json').write_text(json.dumps(dict(exit_code=1)))
            with patch.object(rep.subprocess,'Popen',side_effect=AssertionError('no favorable retries')):
                rep.execute(root,'bursty',[dict(id='failed')])

    def test_phase_p99_uses_requests_not_buckets(self):
        data=[dict(ok=True,rtt_us=v,wire_us=None,server_rx_us=None) for v in [1]*99+[100]]
        self.assertEqual(bursty.aggregate(data,1,100,Path('/tmp'))['p99_us'],'1')

    def test_unsent_requests_rank_after_every_reply(self):
        replies = [dict(scheduled_us=float(i)) for i in range(1, 91)]
        complete = bursty.scheduled_latency(replies, 90, 0)
        self.assertEqual(complete['scheduled_p99_us'], '90')
        behind = bursty.scheduled_latency(replies, 90, 10)
        self.assertEqual(behind['scheduled_p50_us'], '50')
        self.assertEqual(behind['scheduled_p99_us'], 'inf')
        self.assertEqual(bursty.scheduled_latency(replies, 90, None), {})


class ProcessCleanupTests(unittest.TestCase):
    def test_cleanup_is_limited_to_owned_group(self):
        import subprocess
        unrelated = subprocess.Popen(['sleep','30'], start_new_session=True)
        owned = subprocess.Popen(['sleep','30'], start_new_session=True)
        try:
            events, remaining = rep.finish_group(owned.pid)
            self.assertFalse(remaining)
            self.assertTrue(events)
            self.assertIsNone(unrelated.poll())
        finally:
            owned.wait(timeout=2)
            unrelated.terminate()
            unrelated.wait(timeout=2)

if __name__=='__main__':
    unittest.main()

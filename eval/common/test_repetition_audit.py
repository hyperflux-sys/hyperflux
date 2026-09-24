import json
from pathlib import Path
import tempfile
import unittest

from repetition_audit import tpch_check, webserver_check


class PairedRawAuditTests(unittest.TestCase):
    def test_tpch_uses_scheduled_cohort_and_checks_complete_ids(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root/'tpch-lc').mkdir()
            (root/'raw').mkdir()
            summary = root/'tpch-lc/summary.json'
            summary.write_text(json.dumps(dict(phases=[
                dict(measured=False, sent=2, errors=0),
                dict(measured=True, sent=3, errors=0)],
                successful_queries=3, p99_ns=900)))
            raw = root/'raw/telemetry.jsonl'
            records = [dict(kind='workload_metric',target='q1',query_id=i,
                            rtt_ns=ns,submit_tsc=999999,rdtsc_at_emit=1000000)
                       for i,ns in [(3,300),(1,9999),(5,900),(2,8888),(4,600)]]
            raw.write_text(''.join(json.dumps(r)+'\n' for r in records))
            check = tpch_check(summary)
            self.assertTrue(check['match'])
            self.assertEqual(check['samples'],3)
            self.assertEqual(check['recomputed_p99_us'],.9)
            raw.write_text(''.join(json.dumps(r)+'\n' for r in records if r['query_id']!=1))
            self.assertFalse(tpch_check(summary)['match'])

    def test_tpch_rejects_duplicate_records(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root/'tpch-lc').mkdir()
            (root/'raw').mkdir()
            summary = root/'tpch-lc/summary.json'
            summary.write_text(json.dumps(dict(phases=[dict(measured=True,sent=1,errors=0)],
                                               successful_queries=1,p99_ns=100)))
            r=json.dumps(dict(kind='workload_metric',target='q1',query_id=1,rtt_ns=100))+'\n'
            (root/'raw/telemetry.jsonl').write_text(r+r)
            self.assertFalse(tpch_check(summary)['match'])

    def test_webserver_preserves_histogram_limitation_and_rejects_bad_summary(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            (root/'raw').mkdir()
            raw=root/'raw/wrk2-03-measure.stdout'
            raw.write_text(''' 99.000% 1.92ms
 1.904 0.989000 9890 90.91
 1.925 0.991000 9910 111.11
 2.640 1.000000 10000 inf
 15000 requests in 30.00s
''')
            data=dict(phases=[dict(name='measure',measured=True)],
                      intervals=[dict(measured=True)],measured_requests=15000,p99_ns=1920000)
            summary=root/'summary.json'
            summary.write_text(json.dumps(data))
            check=webserver_check(summary)
            self.assertTrue(check['match'])
            self.assertFalse(check['raw_request_recompute'])
            self.assertEqual(check['histogram_samples'],10000)
            self.assertEqual(check['histogram_p99_bound_us'],[1904,1925])
            data['p99_ns']=1910000
            summary.write_text(json.dumps(data))
            self.assertFalse(webserver_check(summary)['match'])
            data['intervals'].append(dict(measured=True))
            summary.write_text(json.dumps(data))
            self.assertFalse(webserver_check(summary)['match'])


if __name__=='__main__':
    unittest.main()

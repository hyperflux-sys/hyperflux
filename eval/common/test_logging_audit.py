"""Check the real scenario-generation boundary used by the logging audit."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
import sys

sys.path.insert(0, str(Path(__file__).parent))
import repetition_overhead as overhead

REPO = Path(__file__).resolve().parents[2]


class LoggingAuditTests(unittest.TestCase):
    def scenario(self, enabled):
        with tempfile.TemporaryDirectory() as tmp:
            env = dict(os.environ)
            env.pop('MINI_EMIT_WORKLOAD_METRICS', None)
            if enabled is not None:
                env['MINI_EMIT_WORKLOAD_METRICS'] = enabled
            run = subprocess.run([
                'bash', str(REPO/'bench/mini-colocation/run.sh'),
                '--mode', 'hyperflux-alone', '--lc', 'memcached',
                '--clean-window', '--rate', '25000', '--dry-run',
                '--out-root', tmp], cwd=REPO, env=env, capture_output=True, text=True)
            self.assertEqual(run.returncode, 0, run.stderr)
            return json.loads((Path(tmp)/'hyperflux-alone-memcached/scenario.json').read_text())

    def test_audit_arms_change_only_the_selected_instrumentation(self):
        base = {'KEEP': 'value', 'HF_REPETITION_PHASE_ACCOUNTING': '0'}
        on = overhead.audit_environment('workload-metrics', 1, base)
        off = overhead.audit_environment('workload-metrics', 0, base)
        self.assertEqual(on['HF_REPETITION_PHASE_ACCOUNTING'], '1')
        self.assertEqual(on['MINI_EMIT_WORKLOAD_METRICS'], 'true')
        self.assertEqual(off['MINI_EMIT_WORKLOAD_METRICS'], 'false')
        off['MINI_EMIT_WORKLOAD_METRICS'] = 'true'
        self.assertEqual(on, off)
        self.assertEqual(base, {'KEEP': 'value', 'HF_REPETITION_PHASE_ACCOUNTING': '0'})
        counters = overhead.audit_environment('phase-counters', 0, base)
        self.assertEqual(counters['MINI_EMIT_WORKLOAD_METRICS'], 'true')
        self.assertEqual(counters['HF_REPETITION_PHASE_ACCOUNTING'], '0')

    def test_logging_switch_only_changes_telemetry(self):
        on = self.scenario(None)
        off = self.scenario('false')
        self.assertTrue(on['telemetry']['emit_workload_metrics'])
        self.assertFalse(off['telemetry']['emit_workload_metrics'])
        for scenario in (on, off):
            scenario.pop('snapshot_root')
            for vm in scenario['vms']:
                for directory in vm.get('attached_dirs', []):
                    directory['host_path'] = '<temporary-config-path>'
        off['telemetry']['emit_workload_metrics'] = True
        self.assertEqual(on, off)
        self.assertEqual(on['actuation_mode'], 'kflux')


if __name__ == '__main__':
    unittest.main()

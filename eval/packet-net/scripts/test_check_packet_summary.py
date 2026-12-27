import copy
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

CHECK = Path(__file__).with_name("check-packet-summary.py")
MODE = "packet-af-packet"
VM = {"vm_id": 0, "effective_mtu": 1500, "mtu": 1500, "jumbo_enabled": False}
BACKEND = {
    "mode": MODE,
    "backend": "af-packet",
    "mtu": 1500,
    "max_mtu": 1500,
    "frame_capacity": 1514,
    "rx_queues": 1,
    "tx_queues": 1,
}
SUMMARY = {
    "throughput": [{"mode": MODE, "flow": "guest_to_host", "direction": "upload", "mibps": 900.0}],
    "packet_deltas": {MODE: {}},
    "phase_deltas": [{"mode": MODE, "delta": {"packet_service": {"packet_vms_after": [VM]}, "dpdk": {}}}],
    "dpdk_backends": [BACKEND],
}


class CheckPacketSummary(unittest.TestCase):
    def check(self, change=lambda summary: None):
        summary = copy.deepcopy(SUMMARY)
        change(summary)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "summary.json"
            path.write_text(json.dumps(summary))
            done = subprocess.run(
                [sys.executable, CHECK, path, "--mode", MODE, "--require-normal-mtu"],
                capture_output=True,
                text=True,
            )
        return done.returncode, done.stdout + done.stderr

    def test_clean_run_passes(self):
        code, output = self.check()
        self.assertEqual(code, 0, output)

    def test_slow_machine_passes_and_speed_is_shown(self):
        code, output = self.check(lambda s: s["throughput"][0].update(mibps=3.0))
        self.assertEqual(code, 0, output)
        self.assertIn("guest_to_host upload: 3 MiB/s", output)

    def test_full_send_queue_passes(self):
        code, output = self.check(lambda s: s["packet_deltas"][MODE].update(guest_tx_token_ring_full=5000))
        self.assertEqual(code, 0, output)

    def test_lost_frames_fail(self):
        code, output = self.check(lambda s: s["packet_deltas"][MODE].update(dropped_frames=1))
        self.assertEqual(code, 1)
        self.assertIn("dropped_frames", output)

    def test_driver_errors_fail(self):
        code, output = self.check(lambda s: s["phase_deltas"][0]["delta"]["dpdk"].update(tx_unsent_frames=1))
        self.assertEqual(code, 1)
        self.assertIn("tx_unsent_frames", output)

    def test_missing_result_fails(self):
        code, _ = self.check(lambda s: s["throughput"].clear())
        self.assertEqual(code, 1)
        code, _ = self.check(lambda s: s["throughput"][0].update(mibps=0.0))
        self.assertEqual(code, 1)

    def test_wrong_mtu_fails(self):
        code, output = self.check(lambda s: s["dpdk_backends"][0].update(mtu=9000))
        self.assertEqual(code, 1)
        self.assertIn("mtu 9000", output)


if __name__ == "__main__":
    unittest.main()

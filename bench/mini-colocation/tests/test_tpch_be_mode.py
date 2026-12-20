"""The generated scenario must boot the TPC-H program that its mode names."""

import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

REPO = Path(__file__).resolve().parents[3]


class TpchBeModeTests(unittest.TestCase):
    def dry_run(self, out, mode):
        env = {k: v for k, v in os.environ.items() if k != "TPCH_MODE"}
        if mode is not None:
            env["TPCH_MODE"] = mode
        return subprocess.run(
            ["bash", str(REPO / "bench/mini-colocation/run.sh"), "--mode", "hyperflux",
             "--lc", "memcached", "--be", "tpch", "--dry-run", "--out-root", out],
            cwd=REPO, env=env, capture_output=True, text=True)

    def test_program_matches_mode(self):
        for mode, expected_mode, program in [
            (None, "query_barrier", "tpch_q1_continuous_query"),
            ("query_barrier", "query_barrier", "tpch_q1_continuous_query"),
            ("partition_scan", "partition_scan", "tpch_q1_continuous"),
        ]:
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as out:
                run = self.dry_run(out, mode)
                self.assertEqual(run.returncode, 0, run.stderr)
                scenario = json.loads(
                    (Path(out) / "hyperflux-memcached-tpch/scenario.json").read_text())
                be = next(vm for vm in scenario["vms"] if vm["id"] == "be")
                self.assertEqual(be["mode"], expected_mode)
                self.assertEqual(Path(be["guest_elf"]).name, program)

    def test_unknown_mode_is_rejected(self):
        with tempfile.TemporaryDirectory() as out:
            run = self.dry_run(out, "partition")
            self.assertNotEqual(run.returncode, 0)
            self.assertIn("TPCH_MODE", run.stderr)


if __name__ == "__main__":
    unittest.main()

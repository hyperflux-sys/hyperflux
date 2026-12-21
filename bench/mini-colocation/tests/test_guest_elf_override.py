"""--hf-lc-guest-elf and --hf-be-guest-elf replace the guests the scenario boots."""

import json
from pathlib import Path
import subprocess
import tempfile
import unittest

REPO = Path(__file__).resolve().parents[3]


class GuestElfOverrideTests(unittest.TestCase):
    def scenario(self, *extra):
        with tempfile.TemporaryDirectory() as out:
            run = subprocess.run(
                ["bash", str(REPO / "bench/mini-colocation/run.sh"), "--mode", "hyperflux",
                 "--lc", "memcached", "--be", "x264", "--dry-run", "--out-root", out, *extra],
                cwd=REPO, capture_output=True, text=True)
            self.assertEqual(run.returncode, 0, run.stderr)
            scenario = json.loads(
                (Path(out) / "hyperflux-memcached-x264/scenario.json").read_text())
        return {vm["id"]: vm["guest_elf"] for vm in scenario["vms"]}

    def test_default_is_the_release_build(self):
        elfs = self.scenario()
        self.assertEqual(
            elfs["lc"],
            "hyperflux/apps/memcached_hyperflux/target/x86_64-unknown-none/release/memcached_hyperflux")
        self.assertEqual(
            elfs["be"], "hyperflux/apps/x264/target/x86_64-unknown-none/release/x264_hyperflux")

    def test_overrides_replace_both_guests(self):
        elfs = self.scenario("--hf-lc-guest-elf", "/tmp/layout/memcached_hyperflux",
                             "--hf-be-guest-elf", "/tmp/layout/x264_hyperflux")
        self.assertEqual(elfs, {"lc": "/tmp/layout/memcached_hyperflux",
                                "be": "/tmp/layout/x264_hyperflux"})


if __name__ == "__main__":
    unittest.main()

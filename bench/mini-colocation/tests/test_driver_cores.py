"""Load generators stay on housekeeping CPUs (bench/lib/cpu-affinity.sh)."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest

REPO = Path(__file__).resolve().parents[3]
LIB = REPO / "bench/lib/cpu-affinity.sh"


class DriverCoreTests(unittest.TestCase):
    """Two NUMA nodes of four cores each; CPU n+8 is the SMT sibling of CPU n."""

    def setUp(self):
        self.sysfs = tempfile.TemporaryDirectory()
        self.addCleanup(self.sysfs.cleanup)
        root = Path(self.sysfs.name)
        for cpu in range(16):
            core = cpu % 8
            (root / f"cpu{cpu}/topology").mkdir(parents=True)
            (root / f"cpu{cpu}/node{core // 4}").mkdir()
            (root / f"cpu{cpu}/topology/thread_siblings_list").write_text(f"{core},{core + 8}\n")
        self.kernel(isolated="", nohz_full="(null)")

    def kernel(self, isolated, nohz_full):
        for name, value in {"online": "0-15", "isolated": isolated, "nohz_full": nohz_full}.items():
            (Path(self.sysfs.name) / name).write_text(value + "\n")

    def run_lib(self, command, **env):
        # set -e and the assignment are how the launchers call these functions.
        return subprocess.run(
            ["bash", "-c", f'set -euo pipefail; source "{LIB}"; cores="$({command})"; echo "$cores"'],
            env={"PATH": os.environ["PATH"], "BENCH_CPU_SYSFS": self.sysfs.name, **env},
            capture_output=True, text=True)

    def cores(self, command, **env):
        run = self.run_lib(command, **env)
        self.assertEqual(run.returncode, 0, run.stderr)
        return run.stdout.strip()

    def refused(self, command, *words, **env):
        run = self.run_lib(command, **env)
        self.assertNotEqual(run.returncode, 0, run.stdout)
        for word in words:
            self.assertIn(word, run.stderr)

    def test_default_without_isolation_is_the_rest_of_the_node(self):
        self.assertEqual(self.cores("bench_resolve_driver_cores DRIVER 0-1"), "2-3,10-11")

    def test_default_leaves_out_isolated_and_tickless_cpus(self):
        self.kernel(isolated="2,10", nohz_full="(null)")
        self.assertEqual(self.cores("bench_resolve_driver_cores DRIVER 0-1"), "3,11")
        self.kernel(isolated="", nohz_full="2,10")
        self.assertEqual(self.cores("bench_resolve_driver_cores DRIVER 0-1"), "3,11")

    def test_default_moves_to_the_other_node_when_this_one_is_isolated(self):
        self.kernel(isolated="0-3,8-11", nohz_full="1-3,8-11")
        self.assertEqual(self.cores("bench_resolve_driver_cores DRIVER 0-1"), "4-7,12-15")
        self.assertEqual(self.cores("bench_client_cpus_outside DRIVER 0-1"), "4-7,12-15")

    def test_no_housekeeping_cpu_left_is_an_error(self):
        self.kernel(isolated="2-15", nohz_full="(null)")
        self.refused("bench_resolve_driver_cores DRIVER 0-1", "DRIVER", "0-1")
        self.refused("bench_client_cpus_outside DRIVER 0-1", "DRIVER", "0-1")

    def test_app_on_every_cpu_leaves_the_driver_unpinned(self):
        self.assertEqual(self.cores("bench_resolve_driver_cores DRIVER 0-15"), "")

    def test_explicit_mask_with_isolated_cpus_is_refused(self):
        self.kernel(isolated="2-3,10-11", nohz_full="(null)")
        self.refused("bench_resolve_driver_cores DRIVER 0-1", "DRIVER=3-7", "isolated CPUs 3,",
                     DRIVER="3-7")
        self.assertEqual(self.cores("bench_resolve_driver_cores DRIVER 0-1", DRIVER="4-7"), "4-7")
        self.assertEqual(self.cores("bench_resolve_driver_cores DRIVER 0-1", DRIVER="off"), "")

    def test_client_host_cpus_are_not_checked_here(self):
        self.kernel(isolated="2-15", nohz_full="(null)")
        self.assertEqual(
            self.cores("bench_resolve_driver_cores DRIVER 0-1", DRIVER="3-7", HF_TESTBED="pair"),
            "3-7")


if __name__ == "__main__":
    unittest.main()

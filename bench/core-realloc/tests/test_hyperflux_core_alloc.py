"""Exercise the real shell/client/CSV pipeline without changing host state."""

import csv
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import unittest


BENCH = Path(__file__).resolve().parents[1]
CLIENT = BENCH / "scripts/hyperflux-core-alloc-client.py"
SUMMARY = BENCH / "scripts/summarize-hotplug.py"
PROBES = {
    "yielding": ("park_timing_probe", "park_timing_probe: ready"),
    "non-yielding": ("forced_preempt_probe", "forced_preempt_probe: busy loop active"),
}


class FluxionServer:
    """A protocol peer recording which commands the real client actually sends."""

    def __init__(self, path, marker, cycle=None):
        self.path = path
        self.marker = marker
        self.cycle = cycle or {"success": True, "data": {"deschedule_ns": 123, "schedule_ns": 456}}
        self.commands = []
        self.errors = []
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.bind(str(path))
        self.sock.listen(1)
        self.sock.settimeout(5)
        self.thread = threading.Thread(target=self.serve, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def serve(self):
        try:
            conn, _ = self.sock.accept()
            with conn, conn.makefile("rwb") as stream:
                for line in stream:
                    cmd = json.loads(line)
                    self.commands.append(cmd)
                    name = cmd["cmd"]
                    if name in ("boot", "schedule", "destroy", "serial_output", "core_alloc_cycle"):
                        assert cmd["vm"] == {"id": 7} and "vm_id" not in cmd
                    if name == "info":
                        data = {"vm_cores": [2, 3]}
                    elif name == "create":
                        data = {"vm_id": 7}
                    elif name == "serial_output":
                        data = {"output": self.marker}
                    elif name == "core_alloc_cycle":
                        stream.write((json.dumps(self.cycle) + "\n").encode())
                        stream.flush()
                        continue
                    elif name in ("boot", "schedule", "destroy"):
                        data = {}
                    else:
                        raise AssertionError(f"unexpected command {cmd}")
                    stream.write((json.dumps({"success": True, "data": data}) + "\n").encode())
                    stream.flush()
        except Exception as exc:
            self.errors.append(exc)

    def __exit__(self, *exc):
        self.thread.join(timeout=6)
        self.sock.close()
        if self.thread.is_alive() or self.errors:
            raise AssertionError(f"protocol server failed: {self.errors}")


class CoreAllocTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="hf-core-test-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.probe = self.root / "probe"
        self.probe.write_bytes(b"test guest artifact")
        self.out = self.root / "results"
        self.socket = self.root / "fluxion.sock"

    def run_client(self, workload, marker=None, cycle=None, extra=()):
        args = [sys.executable, str(CLIENT), "--socket", str(self.socket),
                "--probe", str(self.probe), "--workload", workload,
                "--out-root", str(self.out), "--backend", "same-backend",
                "--iterations", "2", "--warmup-iterations", "1",
                "--timeout-seconds", "0.03", "--progress-every", "0", *extra]
        with FluxionServer(self.socket, marker or PROBES[workload][1], cycle) as server:
            result = subprocess.run(args, capture_output=True, text=True, timeout=10)
        return result, server.commands

    def rows(self):
        with (self.out / "samples.csv").open() as handle:
            return list(csv.DictReader(handle))

    def summarize(self, path):
        result = subprocess.run([sys.executable, str(SUMMARY), str(path)],
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        return list(csv.DictReader(result.stdout.splitlines()))

    def test_each_workload_boots_waits_measures_and_destroys(self):
        for workload, (guest, marker) in PROBES.items():
            with self.subTest(workload=workload):
                if self.socket.exists():
                    self.socket.unlink()
                result, commands = self.run_client(workload)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(commands[-1], {"cmd": "destroy", "vm": {"id": 7}})
                boot = next(c for c in commands if c["cmd"] == "boot")
                self.assertEqual(boot["elf_path"], str(self.probe))
                self.assertEqual(sum(c["cmd"] == "core_alloc_cycle" for c in commands), 3)
                rows = self.rows()
                self.assertEqual(len(rows), 6)
                self.assertEqual([r["phase"] for r in rows], ["warmup"] * 2 + ["measure"] * 4)
                self.assertEqual([r["total_ns"] for r in rows], ["123", "456"] * 3)
                self.assertTrue(all(r["workload"] == workload for r in rows))
                self.assertTrue(all(r["guest_visible_ns"] == "" for r in rows))
                selected = (self.out / "selected.env").read_text()
                for entry in (f"workload={workload}", f"guest_example={guest}",
                              f"ready_marker={marker}",
                              f"guest_elf_sha256={hashlib.sha256(self.probe.read_bytes()).hexdigest()}"):
                    self.assertIn(entry, selected)
                summary = self.summarize(self.out / "samples.csv")
                self.assertEqual(len(summary), 2)
                self.assertTrue(all(r["n"] == "2" and r["workload"] == workload for r in summary))

    def test_wrong_probe_and_armed_only_never_reach_measurement(self):
        for marker in ("park_timing_probe: ready", "forced_preempt_probe: armed"):
            with self.subTest(marker=marker):
                if self.socket.exists():
                    self.socket.unlink()
                result, commands = self.run_client("non-yielding", marker=marker)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("busy loop active", result.stderr)
                self.assertFalse(any(c["cmd"] == "core_alloc_cycle" for c in commands))
                self.assertEqual(commands[-1]["cmd"], "destroy")
                self.assertFalse((self.out / "samples.csv").exists())

    def test_failed_cycle_is_not_a_latency_sample_and_destroys_vm(self):
        result, commands = self.run_client("non-yielding", cycle={
            "success": False, "message": "park timeout"})
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("park timeout", result.stderr)
        self.assertEqual(commands[-1]["cmd"], "destroy")
        self.assertEqual([r["status"] for r in self.rows()], ["error"])
        self.assertEqual(self.summarize(self.out / "samples.csv"), [])

    def test_missing_or_invalid_timing_cannot_be_recorded_as_success(self):
        for bad in (None, -1, True, 1.5, "100"):
            with self.subTest(bad=bad):
                if self.socket.exists():
                    self.socket.unlink()
                result, commands = self.run_client("yielding", cycle={
                    "success": True, "data": {"deschedule_ns": 123, "schedule_ns": bad}})
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("invalid schedule_ns", result.stderr)
                self.assertEqual(commands[-1]["cmd"], "destroy")
                self.assertEqual(self.rows(), [])

    def test_non_yielding_rejects_extra_vcpus_before_connecting(self):
        result = subprocess.run([sys.executable, str(CLIENT), "--socket", str(self.socket),
                                 "--probe", str(self.probe), "--out-root", str(self.out),
                                 "--workload", "non-yielding", "--vcpus", "2"],
                                capture_output=True, text=True, timeout=10)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("requires VCPUS=1 TARGET_VCPU=0", result.stderr)
        self.assertFalse(self.out.exists())

    def test_summary_separates_workloads_even_with_same_backend_label(self):
        samples = self.root / "mixed.csv"
        samples.write_text("backend,workload,phase,operation,status,total_ns\n"
                           "same,yielding,measure,remove,ok,10\n"
                           "same,non-yielding,measure,remove,ok,100\n"
                           "same,yielding,warmup,remove,ok,900\n"
                           "same,non-yielding,measure,remove,error,900\n")
        rows = self.summarize(samples)
        self.assertEqual({r["workload"]: r["mean"] for r in rows},
                         {"yielding": "10.0", "non-yielding": "100.0"})
        self.assertTrue(all(r["n"] == "1" for r in rows))

    def test_historical_and_other_hotplug_csv_schema_is_preserved(self):
        samples = self.root / "old.csv"
        samples.write_text("backend,phase,operation,status,total_ns\n"
                           "kata,measure,add,ok,123\n")
        rows = self.summarize(samples)
        self.assertEqual(rows[0]["mean"], "123.0")
        self.assertNotIn("workload", rows[0])

    def test_summary_rejects_missing_workload_in_new_schema(self):
        samples = self.root / "invalid.csv"
        samples.write_text("backend,workload,phase,operation,status,total_ns\n"
                           "same,,measure,remove,ok,10\n")
        result = subprocess.run([sys.executable, str(SUMMARY), str(samples)],
                                capture_output=True, text=True, timeout=10)
        self.assertNotEqual(result.returncode, 0)

    def shell_tree(self):
        """Only replace host setup/build helpers; run the real scripts end to end."""
        root = self.root / "repo"
        shutil.copytree(BENCH, root / "bench/core-realloc", ignore=shutil.ignore_patterns("__pycache__"))
        lib = root / "bench/lib"
        lib.mkdir()
        (lib / "common.sh").write_text('''
bench_hfctl_bin() { printf /bin/true; }
build_cargo_binary() { printf 'host:%s\\n' "$1" >> "$CALLS"; }
build_guest_binary() {
  printf 'guest:%s\\n' "$1" >> "$CALLS"
  mkdir -p "${REPO_ROOT}/hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/examples"
  printf 'test guest' > "${REPO_ROOT}/hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/examples/$1"
}
ensure_kflux() { printf 'setup:kflux\\n' >> "$CALLS"; }
ensure_fluxion() { printf 'setup:fluxion\\n' >> "$CALLS"; }
bench_cleanup() { :; }
''')
        env = {k: v for k, v in os.environ.items() if k not in (
            "WORKLOAD", "PROBE_BINARY", "BACKEND_LABEL", "VCPUS", "TARGET_VCPU",
            "SKIP_BUILD", "SKIP_SETUP", "LOAD_KFLUX", "KEEP_VM")}
        env.update(OUT_ROOT=str(self.out), FLUXION_SOCKET=str(self.socket),
                   CALLS=str(self.root / "calls"), ITERATIONS="1", WARMUP_ITERATIONS="0",
                   TIMEOUT_SECONDS="0.1", PROGRESS_EVERY="0", ACTUATION_BACKEND="kflux")
        return root / "bench/core-realloc/hyperflux-core-alloc.sh", env

    def test_shell_build_selection_default_and_explicit_yielding(self):
        script, env = self.shell_tree()
        for workload, (guest, marker) in PROBES.items():
            with self.subTest(workload=workload):
                if self.socket.exists():
                    self.socket.unlink()
                calls = self.root / "calls"
                calls.unlink(missing_ok=True)
                if workload == "yielding":
                    env["WORKLOAD"] = workload
                else:
                    env.pop("WORKLOAD", None)
                with FluxionServer(self.socket, marker) as server:
                    result = subprocess.run(["bash", str(script)], env=env,
                                            capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(f"guest:{guest}", calls.read_text())
                boot = next(c for c in server.commands if c["cmd"] == "boot")
                self.assertEqual(Path(boot["elf_path"]).name, guest)
                self.assertTrue(all(r["workload"] == workload for r in self.rows()))
                run_env = (self.out / "run.env").read_text()
                self.assertIn(f"workload={workload}", run_env)
                with (self.out / "summary.csv").open() as handle:
                    self.assertTrue(all(r["workload"] == workload for r in csv.DictReader(handle)))

    def test_shell_invalid_selection_fails_before_build_or_host_setup(self):
        script, env = self.shell_tree()
        for changes in ({"WORKLOAD": "typo"}, {"WORKLOAD": "non-yielding", "VCPUS": "2"},
                        {"WORKLOAD": "non-yielding", "TARGET_VCPU": "1"}):
            with self.subTest(changes=changes):
                result = subprocess.run(["bash", str(script)], env={**env, **changes},
                                        capture_output=True, text=True, timeout=10)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse((self.root / "calls").exists())


if __name__ == "__main__":
    unittest.main()

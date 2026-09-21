"""Contract rejection and lifecycle tests for the real cross-VM client."""
import copy
import importlib.util
import json
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import unittest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
sys.path.insert(0, str(SCRIPTS))
spec = importlib.util.spec_from_file_location("cross_vm", SCRIPTS / "hyperflux-cross-vm-client.py")
client = importlib.util.module_from_spec(spec)
spec.loader.exec_module(client)


def sample(workload="non-yielding", token=1, donor=1, recipient=2):
    return {"measurement_contract": client.CONTRACT, "actuation_backend": "affinity",
            "workload": workload, "donor_vm": donor, "recipient_vm": recipient,
            "donor_vcpu": 0, "recipient_vcpu": 0, "core_id": 3,
            "donor_token": token, "recipient_token": token,
            "fresh_park_ack": True, "forced_preempt": True, "eligible": True,
            "path": "forced-preempt", "start_tsc": 100, "host_activation_observed_tsc": 200,
            "progress_observed_tsc": 300, "host_tsc_khz": 1_000_000,
            "elapsed_ns": 200, "host_activation_ns": 100}


class ContractTests(unittest.TestCase):
    def validate(self, data, tokens=None):
        client.validate_sample(data, donor=1, recipient=2, core=3,
                               workload=data["workload"], backend="affinity",
                               tokens={} if tokens is None else tokens)

    def test_rejects_stale_tokens_wrong_identity_and_invalid_timestamps(self):
        for field, value in (("measurement_contract", "old"), ("donor_vm", 2),
                             ("core_id", 4), ("actuation_backend", "kflux"),
                             ("donor_token", 0), ("recipient_token", True),
                             ("progress_observed_tsc", 150), ("elapsed_ns", 201),
                             ("host_activation_ns", None), ("eligible", "yes"),
                             ("path", "cooperative-boundary")):
            with self.subTest(field=field):
                bad = sample(); bad[field] = value
                with self.assertRaises(client.BenchmarkError):
                    self.validate(bad)
        with self.assertRaisesRegex(client.BenchmarkError, "stale token"):
            self.validate(sample(), {1: 1, 2: 1})

    def test_non_yielding_boundary_is_retained_but_excluded(self):
        data = sample(); data.update(forced_preempt=False, eligible=False, path="cooperative-boundary")
        self.validate(data)
        result = client.summarize([{"phase": "measure", "response": {"data": data}}])
        self.assertEqual(result["eligible_samples"], 0)
        self.assertEqual(result["excluded_paths"], {"cooperative-boundary": 1})
        self.assertNotIn("elapsed_ns", result)
        data["eligible"] = True
        with self.assertRaises(client.BenchmarkError):
            self.validate(data)

    def test_yielding_boundary_is_eligible_but_old_park_is_not(self):
        data = sample("yielding"); data.update(forced_preempt=False, path="cooperative-boundary")
        self.validate(data)
        data.update(fresh_park_ack=False, eligible=False, path="no-fresh-park")
        self.validate(data)

    def test_summary_excludes_warmup_and_disqualified_attempts(self):
        data = sample()
        excluded = copy.deepcopy(data)
        excluded.update(forced_preempt=False, eligible=False, path="cooperative-boundary")
        rows = [{"phase": phase, "response": {"data": row}} for phase, row in
                (("warmup", data), ("measure", data), ("measure", excluded))]
        summary = client.summarize(rows)
        self.assertEqual(summary["attempts"], 2)
        self.assertEqual(summary["eligible_samples"], 1)
        self.assertEqual(summary["elapsed_ns"]["p99"], 200)


class Server:
    def __init__(self, path, workload, failure=None):
        self.workload, self.failure = workload, failure
        self.commands, self.errors = [], []
        self.created, self.transfers = 0, 0
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.bind(str(path)); self.sock.listen(1); self.sock.settimeout(5)
        self.thread = threading.Thread(target=self.serve, daemon=True)

    def __enter__(self):
        self.thread.start(); return self

    def __exit__(self, *exc):
        self.thread.join(6); self.sock.close()
        if self.errors or self.thread.is_alive():
            raise AssertionError(self.errors)

    def serve(self):
        try:
            conn, _ = self.sock.accept()
            with conn, conn.makefile("rwb") as stream:
                for line in stream:
                    cmd = json.loads(line); self.commands.append(cmd)
                    name = cmd["cmd"]
                    if name in ("boot", "schedule", "deschedule", "destroy", "serial_output"):
                        assert set(cmd["vm"]) == {"id"} and type(cmd["vm"]["id"]) is int
                        assert "vm_id" not in cmd
                    if name == "info":
                        data = {"kflux_available": self.failure == "backend", "warm_pool_enabled": False,
                                "policy_paused": False, "vm_cores": [3]}
                    elif name == "list": data = []
                    elif name == "create":
                        self.created += 1; data = {"vm_id": self.created}
                    elif name == "serial_output":
                        data = {"output": f"core_transfer_probe: {self.workload} ready"}
                    elif name == "core_transfer":
                        self.transfers += 1
                        if self.failure == "disconnect":
                            return
                        data = sample(self.workload, self.transfers, cmd["donor_vm"]["id"], cmd["recipient_vm"]["id"])
                        if self.failure == "stale" and self.transfers == 2:
                            data.update(donor_token=1, recipient_token=1)
                        if self.failure == "boundary":
                            data.update(forced_preempt=False, eligible=False, path="cooperative-boundary")
                        if self.failure == "timeout":
                            stream.write(b'{"success":false,"message":"recipient application progress timed out"}\n')
                            stream.flush(); continue
                    elif name in ("boot", "schedule", "deschedule", "destroy", "set_policy_paused"):
                        data = {}
                    else: raise AssertionError(cmd)
                    stream.write((json.dumps({"success": True, "data": data}) + "\n").encode()); stream.flush()
        except Exception as exc:
            self.errors.append(exc)


class ClientTests(unittest.TestCase):
    def run_case(self, workload, failure=None):
        temp = tempfile.TemporaryDirectory(prefix="hf-transfer-"); self.addCleanup(temp.cleanup)
        root = Path(temp.name); probe = root / "probe"; probe.write_bytes(b"probe")
        out = root / "out"; socket_path = root / "socket"
        with Server(socket_path, workload, failure) as server:
            result = subprocess.run([sys.executable, str(SCRIPTS / "hyperflux-cross-vm-client.py"),
                "--socket", str(socket_path), "--probe", str(probe), "--out-root", str(out),
                "--workload", workload, "--backend", "affinity", "--iterations", "4",
                "--warmup-iterations", "1"], capture_output=True, text=True, timeout=10)
        return result, out, server.commands

    def test_both_workloads_alternate_the_same_core_and_restore_policy(self):
        for workload in ("yielding", "non-yielding"):
            with self.subTest(workload=workload):
                result, out, commands = self.run_case(workload)
                self.assertEqual(result.returncode, 0, result.stderr)
                transfers = [c for c in commands if c["cmd"] == "core_transfer"]
                self.assertEqual([c["donor_vm"]["id"] for c in transfers], [1, 2, 1, 2, 1])
                self.assertTrue(all(c["measure_guest_progress"] for c in transfers))
                summary = json.loads((out / "summary.json").read_text())
                self.assertEqual(summary["eligible_samples"], 4)
                self.assertEqual(summary["attempts"], 4)
                self.assertEqual(json.loads((out / "run.json").read_text())["status"], "complete")
                self.assertEqual(commands[-3:], [{"cmd": "destroy", "vm": {"id": 2}},
                    {"cmd": "destroy", "vm": {"id": 1}}, {"cmd": "set_policy_paused", "paused": False}])

    def test_failed_or_stale_measurement_retains_raw_data_and_cleans_up(self):
        for failure in ("timeout", "stale", "boundary", "disconnect"):
            with self.subTest(failure=failure):
                result, out, commands = self.run_case("non-yielding", failure)
                self.assertNotEqual(result.returncode, 0)
                self.assertTrue((out / "samples.jsonl").read_text())
                self.assertFalse((out / "summary.json").exists())
                self.assertEqual(json.loads((out / "run.json").read_text())["status"], "failed")
                if failure == "disconnect":
                    manifest = json.loads((out / "run.json").read_text())
                    self.assertIn("closed the socket", manifest["error"])
                    self.assertTrue(manifest["cleanup_errors"])
                    self.assertIn("transport_error", json.loads((out / "samples.jsonl").read_text()))
                else:
                    self.assertEqual(commands[-1], {"cmd": "set_policy_paused", "paused": False})
                    self.assertEqual(sum(c["cmd"] == "destroy" for c in commands), 2)

    def test_backend_mismatch_fails_before_host_or_vm_mutation(self):
        result, out, commands = self.run_case("non-yielding", "backend")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual([c["cmd"] for c in commands], ["info"])
        self.assertFalse((out / "summary.json").exists())


if __name__ == "__main__": unittest.main()

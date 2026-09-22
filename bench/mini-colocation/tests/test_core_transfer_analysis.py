"""Correlation and measurement-window tests."""

import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location(
    "analysis", Path(__file__).resolve().parents[1] / "analyze-core-transfers.py"
)
a = importlib.util.module_from_spec(spec)
spec.loader.exec_module(a)


def record(hid, outcome="observed", **changes):
    row = dict(
        kind="runtime_transfer",
        harvest_id=hid,
        token=hid,
        start_tsc=200,
        outcome=outcome,
        observed_tsc=400,
        last_unobserved_tsc=300,
        host_tsc_khz=1000,
        donor_vm_id=1,
        recipient_vm_id=0,
        recipient_vcpu=2,
        backend="kflux",
    )
    return row | changes


def harvest(hid, cores=1, start=200, end=350):
    return dict(
        kind="harvest_event",
        harvest_id=hid,
        cores_transferred=cores,
        harvest_start_tsc=start,
        harvest_end_tsc=end,
    )


class AnalysisTests(unittest.TestCase):
    def analyze(self, rows, suffix=""):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "raw").mkdir()
            window = dict(start_tsc=100, end_tsc=1000, measured=True, lc_pressure=True)
            (root / "raw/phase_windows.json").write_text(json.dumps({"phases": [window]}))
            (root / "raw/telemetry.jsonl").write_text(
                "".join(json.dumps(row) + "\n" for row in rows) + suffix
            )
            return a.analyze(root)

    def test_reused_ids_and_incomplete_collection(self):
        rows = []
        for daemon, start, end in [("first", 200, 250), ("second", 500, 600)]:
            rows.extend(
                [
                    record(
                        1,
                        "timeout",
                        daemon_uuid=daemon,
                        recipient_incarnation=daemon,
                        start_tsc=start,
                    ),
                    harvest(1, start=start, end=end),
                ]
            )
        rows.append(
            dict(
                kind="runtime_transfer_collection",
                daemon_uuid="first",
                dropped_records=0,
                write_errors=0,
            )
        )
        result, samples = self.analyze(rows, suffix="truncated\n")
        self.assertEqual(result["attempts"], 2)
        self.assertEqual([row["host_us"] for row in samples], [50, 100])
        self.assertEqual(result["malformed_lines"], 1)
        self.assertFalse(result["collection_closed"])
        self.assertFalse(result["complete"])

    def test_windows_recovery_and_timeout(self):
        result, samples = self.analyze(
            [
                record(1),
                harvest(1),
                record(2, "affinity_unpin_failed"),
                harvest(2, 0),
                harvest(2),
                record(3, "timeout"),
                harvest(3),
                record(4, start_tsc=50),
                harvest(4, start=50),
                record(5, observed_tsc=1100),
                harvest(5),
            ]
        )
        self.assertEqual(result["attempts"], 4)
        self.assertEqual(result["host_actuation"]["n"], 3)
        self.assertEqual(result["runtime_resume_upper_bound"]["n"], 1)
        self.assertEqual(result["outcomes"]["crosses_measurement_boundary"], 1)
        self.assertIsNone(next(row for row in samples if row["harvest_id"] == 2)["host_us"])

    def test_guest_endpoint_inside_window_survives_late_observation(self):
        result, _ = self.analyze(
            [
                record(
                    1,
                    schema_version=2,
                    observed_tsc=1100,
                    guest_resume_tsc_raw=300,
                    guest_to_host_tsc_offset=100,
                    guest_resume_host_tsc=400,
                    guest_clock_status="valid",
                ),
                harvest(1),
            ]
        )
        self.assertEqual(result["guest_stamped_runtime_resume"]["mean_us"], 200)
        self.assertEqual(result["host_observation_delay"]["mean_us"], 700)
        self.assertEqual(result["runtime_resume_upper_bound"]["n"], 0)


if __name__ == "__main__":
    unittest.main()

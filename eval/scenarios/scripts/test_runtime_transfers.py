"""Shared endpoint and failure-accounting regressions."""

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from runtime_transfer_analysis import distribution, summarize


def record(token, outcome="observed", **changes):
    return (
        dict(
            kind="runtime_transfer",
            recipient_incarnation="vm1",
            token=token,
            harvest_id=token,
            outcome=outcome,
            start_tsc=100,
            host_end_tsc=150,
            observed_tsc=200,
            last_unobserved_tsc=175,
            host_tsc_khz=1000,
        )
        | changes
    )


class SummaryTests(unittest.TestCase):
    def test_invalid_or_duplicate_evidence_preserves_host_timing(self):
        rows = [record(1), record(1), record(2, observed_tsc=1), record(3, "started")]
        result = summarize(rows)
        self.assertEqual(
            result["outcomes"], {"duplicate_terminal": 1, "invalid_timing": 1, "incomplete": 1}
        )
        self.assertEqual(result["host_actuation"]["count"], 0)
        self.assertEqual(result["host_actuation_all_terminal_attempts"]["count"], 1)

    def test_clock_mapping_excludes_polling_delay_and_legacy_records(self):
        row = record(
            1,
            schema_version=2,
            guest_resume_tsc_raw=80,
            guest_to_host_tsc_offset=100,
            guest_resume_host_tsc=180,
            guest_clock_status="valid",
        )
        for observed in [200, 9000]:
            result = summarize([row | {"observed_tsc": observed}])
            self.assertEqual(result["guest_stamped_runtime_resume"]["mean_us"], 80)
            self.assertEqual(result["host_observation_delay"]["mean_us"], observed - 180)
        for invalid, reason in [
            (row | {"guest_resume_host_tsc": 181}, "invalid_clock_mapping"),
            (record(1), "missing_clock_mapping"),
        ]:
            result = summarize([invalid])
            self.assertEqual(result["guest_stamped_runtime_resume"]["count"], 0)
            self.assertEqual(result["guest_timestamp_outcomes"], {reason: 1})
        self.assertEqual(distribution([1, 2, 3, 4])["p50_us"], 2)
        self.assertEqual(distribution(range(1, 101))["p99_us"], 99)

    def test_timeout_loss_and_missing_daemon_close_are_retained(self):
        rows = [
            record(1, "timeout", daemon_uuid="one"),
            record(2, daemon_uuid="two"),
            dict(
                kind="runtime_transfer_collection",
                daemon_uuid="one",
                dropped_records=2,
                write_errors=1,
            ),
        ]
        result = summarize(rows)
        self.assertEqual(result["host_actuation_all_terminal_attempts"]["count"], 2)
        self.assertEqual(result["dropped_records"], 2)
        self.assertEqual(result["write_errors"], 1)
        self.assertFalse(result["collection_closed"])
        self.assertFalse(result["complete"])


if __name__ == "__main__":
    unittest.main()

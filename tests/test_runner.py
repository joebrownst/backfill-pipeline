import json
import tempfile
import unittest
from pathlib import Path

from backfill_pipeline.retry import RetryPolicy
from backfill_pipeline.runner import expand_partitions, run_backfill
from backfill_pipeline.state import StateStore


class RunnerTests(unittest.TestCase):
    def test_expand_partitions_inclusive(self):
        self.assertEqual(
            expand_partitions("2026-01-01", "2026-01-03"),
            ["2026-01-01", "2026-01-02", "2026-01-03"],
        )

    def test_rerun_skips_committed_partitions(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "state.json"
            log_path = Path(tmp) / "runs.log"
            store = StateStore(state_path)
            command = f"echo {{partition}} >> {log_path}"
            first = run_backfill("events", "2026-01-01", "2026-01-02", command, store)
            self.assertEqual([r.status for r in first], ["committed", "committed"])
            self.assertEqual(len(log_path.read_text().splitlines()), 2)
            self.assertEqual(len(json.loads(state_path.read_text())), 2)

            second = run_backfill("events", "2026-01-01", "2026-01-02", command, StateStore(state_path))
            self.assertEqual([r.status for r in second], ["skipped", "skipped"])
            self.assertEqual(len(log_path.read_text().splitlines()), 2)

    def test_failure_stops_and_is_recorded(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = StateStore(Path(tmp) / "state.json")
            results = run_backfill(
                "events",
                "2026-01-01",
                "2026-01-02",
                "test {partition} = 2026-01-01",
                store,
            )
            self.assertEqual([r.status for r in results], ["committed", "failed"])
            self.assertFalse(store.is_committed("events", "2026-01-02"))
            self.assertEqual(store.status("events", "2026-01-02"), "failed")

    def test_transient_failure_succeeds_on_retry(self):
        with tempfile.TemporaryDirectory() as tmp:
            marker = Path(tmp) / "marker"
            state_path = Path(tmp) / "state.json"
            # Fails on first attempt for the partition, succeeds on second.
            command = (
                f"if [ -f {marker} ]; then exit 0; else touch {marker}; exit 1; fi"
            )
            delays = []
            results = run_backfill(
                "events",
                "2026-01-01",
                "2026-01-01",
                command,
                StateStore(state_path),
                retry=RetryPolicy(attempts=2, base_delay=0.25),
                sleep=delays.append,
            )
            self.assertEqual([r.status for r in results], ["committed"])
            self.assertEqual(delays, [0.25])
            self.assertEqual(len(json.loads(state_path.read_text())), 1)

    def test_retry_delay_caps_exponentially(self):
        policy = RetryPolicy(attempts=5, base_delay=0.5, max_delay=1.0)
        self.assertEqual(
            [policy.delay_for(n) for n in range(1, 5)],
            [0.5, 1.0, 1.0, 1.0],
        )


if __name__ == "__main__":
    unittest.main()

from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import datacenter_scheduler as scheduler


class SchedulerTest(unittest.TestCase):
    start = int(datetime(2026, 12, 26, 5, 30, tzinfo=timezone.utc).timestamp())

    def setUp(self):
        context = ExitStack()
        self.addCleanup(context.close)
        folder = context.enter_context(tempfile.TemporaryDirectory())
        context.enter_context(patch.object(scheduler, "STATE", Path(folder) / "state"))
        self.clock = context.enter_context(patch.object(scheduler, "now", return_value=self.start))
        self.qualification = context.enter_context(patch.object(scheduler, "qualify", return_value=(
            "dc-move-test", "original-digest", self.start + 120, self.start + 180,
            self.start + 360, self.start - 60, self.start + 360)))
        scheduler.queue("run-1", self.start + 180, self.start + 360)

    def test_move_runs_once_at_the_updated_time_and_preserves_evidence(self):
        self.assertEqual(scheduler.move("run-1", Path("fixture"))["scheduler_ack"], "queued")
        self.assertIsNone(scheduler.tick())
        self.clock.return_value = self.start + 120
        result = scheduler.tick()
        self.assertEqual(result["state"], "completed")
        self.assertEqual(result["started_at"], scheduler.utc(self.start + 120))
        self.assertEqual(result["original_start"], scheduler.utc(self.start + 180))
        self.assertGreater(result["result"]["processed_slots"], 0)
        self.assertEqual(scheduler.move("run-1", Path("fixture"))["scheduler_ack"], "duplicate")
        self.clock.return_value = self.start + 180
        self.assertIsNone(scheduler.tick())
        self.assertEqual(scheduler.status("run-1"), result)

    def test_same_id_with_different_input_is_rejected(self):
        scheduler.move("run-1", Path("fixture"))
        identifier, _, *window = self.qualification.return_value
        self.qualification.return_value = (identifier, "different-digest", *window)
        with self.assertRaisesRegex(ValueError, "different input"):
            scheduler.move("run-1", Path("fixture"))

    def test_expired_job_is_never_executed(self):
        self.clock.return_value = self.start + 360
        with patch.object(scheduler, "process_sample") as workload:
            self.assertEqual(scheduler.tick()["state"], "expired")
            workload.assert_not_called()

    def test_move_requires_current_validity_and_matching_queue_record(self):
        identifier, digest, target, original, deadline, _, valid_until = self.qualification.return_value
        self.qualification.return_value = (identifier, digest, target, original, deadline, self.start + 1, valid_until)
        with self.assertRaisesRegex(ValueError, "runnable window"):
            scheduler.move("run-1", Path("fixture"))
        self.qualification.return_value = (identifier, digest, target, original, deadline + 60, self.start, valid_until)
        with self.assertRaisesRegex(ValueError, "does not match"):
            scheduler.move("run-1", Path("fixture"))
        self.assertEqual(scheduler.status("run-1")["scheduled_at"], scheduler.utc(self.start + 180))


if __name__ == "__main__":
    unittest.main()

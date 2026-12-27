from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import tempfile
import unittest

from ess_scheduler import ScheduleError, Scheduler


class SchedulerTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.scheduler = Scheduler(self.directory)
        self.now = 1_800_000_000

    def schedule(self, identifier="discharge-1", approval="decision-1", kind="ess_discharge",
                 power=30, offset=30, duration=60):
        return self.scheduler.queue(identifier, approval, kind, power, self.now + offset,
                                    duration, self.now)

    def test_actual_time_window_restart_and_reverse_command(self):
        self.assertEqual(self.schedule()["ack"], "queued")
        self.schedule("charge-1", "decision-2", "ess_charge", offset=90)
        restored = Scheduler(self.directory)
        self.assertEqual(restored.status(self.now + 29)["power_kw"], 0)
        self.assertEqual(restored.status(self.now + 30)["power_kw"], 30)
        for offset in range(40, 151, 10):
            snapshot = restored.status(self.now + offset, "discharge-1")
            if offset == 90:
                self.assertEqual(snapshot["power_kw"], -30)
                self.assertEqual(snapshot["schedule"]["status"], "completed")
                self.assertAlmostEqual(snapshot["schedule"]["energy_kwh"], 0.5)
                self.assertAlmostEqual(snapshot["soc_pct"], 49.5)
        self.assertEqual(snapshot["power_kw"], 0)
        self.assertAlmostEqual(snapshot["soc_pct"], 50)
        self.assertEqual(restored.status(self.now + 150, "charge-1")["schedule"]["status"], "completed")

    def test_idempotent_and_concurrent_schedule(self):
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda _: self.schedule(), range(2)))
        self.assertEqual(sorted(result["ack"] for result in results), ["duplicate", "queued"])
        with self.assertRaisesRegex(ScheduleError, "already bound"):
            self.schedule(power=10)
        with self.assertRaisesRegex(ScheduleError, "already bound"):
            self.schedule("other", "decision-1")

    def test_passive_receipt_cannot_start_a_command(self):
        self.schedule()
        self.assertEqual(self.scheduler.receipt("discharge-1")["schedule"]["status"], "queued")
        self.scheduler.status(self.now + 30)
        self.assertEqual(self.scheduler.receipt("discharge-1")["schedule"]["status"], "running")

    def test_meter_state_unifies_assets_and_times_virtual_workload(self):
        self.schedule()
        queued = self.scheduler.queue_datacenter("dc-1", "dc-a", 12, self.now + 30, 60, self.now)
        again = self.scheduler.queue_datacenter("dc-1", "dc-a", 12, self.now + 30, 60, self.now + 1)
        self.assertEqual(again["ack"], "duplicate")
        self.assertEqual(again["ack_at"], queued["ack_at"])
        self.scheduler.publish_meter_state(self.now + 29)
        state = self.directory / "meter-state.json"
        self.assertIsNone(json.loads(state.read_text())["dc-test-01"])
        self.scheduler.publish_meter_state(self.now + 30)
        started = json.loads(state.read_text())
        self.assertEqual(started["ess-test-01"]["active"]["power_kw"], 30)
        self.assertEqual(started["dc-test-01"]["power_kw"], 12)
        for second in range(40, 91, 10):
            self.scheduler.publish_meter_state(self.now + second)
        finished = json.loads(state.read_text())
        self.assertIsNone(finished["ess-test-01"]["active"])
        self.assertIsNone(finished["dc-test-01"])
        self.assertEqual(self.scheduler.datacenter_receipt("dc-1", self.now + 90)["status"], "completed")

    def test_short_schedule_measures_only_time_inside_approved_window(self):
        self.schedule(power=2, duration=25)
        self.schedule("late", "decision-2", power=2, offset=90, duration=25)
        for second in range(29, 57):
            self.scheduler.status(self.now + second)
        for second in range(95, 117):
            self.scheduler.status(self.now + second)
        full = self.scheduler.receipt("discharge-1")["schedule"]
        late = self.scheduler.receipt("late")["schedule"]
        self.assertEqual(full["started_at"], full["start"])
        self.assertEqual(full["finished_at"], full["end"])
        self.assertAlmostEqual(full["energy_kwh"], 2 * 25 / 3600)
        self.assertEqual(late["finished_at"], late["end"])
        self.assertAlmostEqual(late["energy_kwh"], 2 * 20 / 3600)

    def test_prevents_overlap_and_checks_combined_soc(self):
        self.schedule(power=60, duration=600)
        with self.assertRaisesRegex(ScheduleError, "time window"):
            self.schedule("overlap", "decision-2", offset=31)
        with self.assertRaisesRegex(ScheduleError, "charge limits"):
            self.schedule("too-low", "decision-3", power=10, offset=631)
        with self.assertRaisesRegex(ScheduleError, "configured limit"):
            self.schedule("too-high", "decision-4", power=61, offset=631)

    def test_downtime_and_expired_commands(self):
        self.schedule()
        self.schedule("missed", "decision-2", offset=100)
        self.scheduler.status(self.now + 30)
        self.scheduler.status(self.now + 40)
        after = Scheduler(self.directory).status(self.now + 180, "discharge-1")
        self.assertEqual(after["power_kw"], 0)
        self.assertEqual(after["schedule"]["status"], "interrupted")
        self.assertAlmostEqual(after["schedule"]["energy_kwh"], 30 * 10 / 3600)
        expired = self.scheduler.status(self.now + 180, "missed")
        self.assertEqual(expired["schedule"]["status"], "expired")
        self.assertIsNone(expired["schedule"]["started_at"])

    def test_rechecks_soc_when_prior_charge_is_missed(self):
        self.schedule("charge", "decision-1", "ess_charge", 60, 30, 600)
        self.schedule("discharge", "decision-2", "ess_discharge", 60, 630, 1200)
        snapshot = self.scheduler.status(self.now + 630, "discharge")
        self.assertEqual(snapshot["schedule"]["status"], "soc_limit")
        self.assertEqual(snapshot["power_kw"], 0)
        self.assertEqual(snapshot["soc_pct"], 50)

import http.client
import json
import threading
import unittest
from unittest.mock import patch

from scheduler_bridge import Bridge, command_args


class BridgeTest(unittest.TestCase):
    ess = {"target": "ess", "operation": "approve", "id": "trial-1", "approval_id": "trial-1",
           "kind": "ess_discharge", "power_kw": 2, "duration_seconds": 20, "start": "2026-12-27T12:00:00+09:00"}
    d1 = {"target": "d1", "operation": "approve", "id": "daily-2026-12-27", "approval_id": "trial-1",
          "previous": "2026-12-27T12:05:00+09:00", "start": "2026-12-27T12:07:00+09:00"}

    def test_allowlists_both_commands_and_keeps_d1_approval_id(self):
        _, target, job, approval, args = command_args({"operator": "ops", "command": self.d1})
        self.assertEqual((target, job, approval), ("d1", self.d1["id"], "trial-1"))
        self.assertEqual(args, ["defer", self.d1["id"], self.d1["previous"], self.d1["start"], "trial-1"])
        _, target, _, approval, args = command_args({"operator": "ops", "command": self.ess})
        self.assertEqual((target, approval), ("ess", "trial-1"))
        self.assertEqual(args[0], "schedule")
        self.assertIn("20", args)

    def test_rejects_unknown_targets_commands_and_invalid_parameters(self):
        for changes in ({"id": "other-id"}, {"target": "other"}, {"kind": "other"},
                        {"id": "trial;1"}, {"power_kw": 61}, {"duration_seconds": True},
                        {"start": "2026-12-27T12:00:00"}, {"extra": "value"}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                command_args({"operator": "ops", "command": {**self.ess, **changes}})

    def test_ess_status_uses_passive_receipt(self):
        command = {"target": "ess", "operation": "status", "id": "trial-1"}
        *_, args = command_args({"operator": "ops", "command": command})
        self.assertEqual(args, ["status", "--passive", "--id", "trial-1"])

    def test_datacenter_uses_the_virtual_job_and_rejects_oversize_requests(self):
        command = {key: value for key, value in self.ess.items() if key != "kind"}
        command.update(target="datacenter", duration_seconds=120)
        _, target, _, _, args = command_args({"operator": "ops", "command": command})
        self.assertEqual(target, "datacenter")
        self.assertEqual(args[0], "schedule-datacenter")
        with self.assertRaises(ValueError):
            command_args({"operator": "ops", "command": {**command, "power_kw": 61}})

    def test_authentication_precedes_forwarding(self):
        with Bridge(("127.0.0.1", 0), b"Bearer test", "unused") as bridge:
            listener = threading.Thread(target=bridge.serve_forever, daemon=True)
            listener.start()
            try:
                def send(token):
                    headers = {"Content-Type": "application/json"}
                    if token:
                        headers["Authorization"] = token
                    client = http.client.HTTPConnection(*bridge.server_address, timeout=2)
                    try:
                        client.request("POST", "/v1/schedules", json.dumps({"operator": "ops", "command": self.ess}), headers)
                        response = client.getresponse()
                        return response.status, json.loads(response.read())
                    finally:
                        client.close()

                with patch("scheduler_bridge.run_scheduler", return_value=(200, {"ack": "queued"})) as forward:
                    self.assertEqual(send(None)[0], 401)
                    forward.assert_not_called()
                    self.assertEqual(send("Bearer test"), (200, {"ack": "queued"}))
                    forward.assert_called_once()
            finally:
                bridge.shutdown()
                listener.join()

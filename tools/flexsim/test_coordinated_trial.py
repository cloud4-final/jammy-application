import json
import math
from pathlib import Path
import unittest

from coordinated_trial import (collect, evaluate, plan_solar, solar_output, SOLAR_TARGET_KW,
                               SOLAR_BASELINE_KW, SOLAR_COMPARISON_BAND_KW, SOLAR_MINIMUM_KW)


class CoordinatedReductionTest(unittest.TestCase):
    def setUp(self):
        profile = json.loads(Path(__file__).with_name("testdata").joinpath("coordinated-reduction.json").read_text())
        self.forecast = profile["forecast_solar_kw"] * profile["repeat"]
        self.observed = profile["observed_solar_kw"] * profile["repeat"]

    def test_holds_both_minimums_with_all_three_resources(self):
        outcome = evaluate(collect(self.forecast, self.observed))
        self.assertEqual(outcome["status"], "pass")
        self.assertEqual(outcome["matching_pcc_samples"], 180)
        self.assertAlmostEqual(outcome["solar_average_reduction_kw"], SOLAR_MINIMUM_KW)
        self.assertAlmostEqual(outcome["resources_average_reduction_kw"]["solar"], -SOLAR_MINIMUM_KW)
        self.assertAlmostEqual(sum(outcome["resources_average_reduction_kw"].values()), 1.30)
        self.assertAlmostEqual(outcome["solar_max_applied_reduction_kw"], 1.0)
        self.assertAlmostEqual(outcome["solar_mae_kw"], 0.104)
        self.assertEqual(outcome["ess_restored_soc_pct"], 50.0)
        self.assertAlmostEqual(outcome["compute_shifted_kwh"], outcome["compute_resumed_kwh"])

    def test_original_band_alone_has_insufficient_solar_headroom(self):
        plan = plan_solar(self.forecast, max_bias=SOLAR_COMPARISON_BAND_KW)
        average = math.fsum(SOLAR_BASELINE_KW - solar_output(value, setpoint)
                            for value, setpoint in zip(self.observed, plan)) / len(plan)
        self.assertAlmostEqual(average, 0.9958333333)
        self.assertEqual(solar_output(2.2, SOLAR_TARGET_KW - 0.1), 2.2)

    def test_capacity_shortfall_fails_both_checks(self):
        high_generation = [3.90] * len(self.forecast)
        outcome = evaluate(collect(self.forecast, high_generation))
        self.assertEqual(outcome["status"], "fail")
        self.assertFalse(outcome["checks"]["solar_minimum"])
        self.assertFalse(outcome["checks"]["pcc_minimum_and_band"])
        self.assertTrue(outcome["checks"]["solar_authorized_cap"])

    def test_missing_and_duplicate_meters_are_held(self):
        meters = collect(self.forecast, self.observed)
        self.assertEqual(evaluate(meters[1:])["status"], "hold_missing_or_duplicate_meter_samples")
        self.assertEqual(evaluate(meters[:-1] + [meters[0]])["status"], "hold_missing_or_duplicate_meter_samples")
        meters[0]["pcc_kw"] = float("nan")
        self.assertEqual(evaluate(meters)["status"], "hold_invalid_meter_samples")


if __name__ == "__main__":
    unittest.main()

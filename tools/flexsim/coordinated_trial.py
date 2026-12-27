"""Verify a coordinated solar, storage and compute reduction on virtual equipment."""

import argparse
from hashlib import sha256
import json
from math import floor, fsum, isfinite
from pathlib import Path

from pcc_trial import (CADENCE, ESS_CAPACITY_KWH, ESS_DISPATCH_KW, ESS_EFFICIENCY,
                       ESS_RECHARGE_KW, ESS_RESERVE_KWH, ESS_START_KWH, HOLD,
                       HOURS_PER_SAMPLE, IMPORT_LIMIT_KW, RECOVERY)


SOLAR_BASELINE_KW = 3.340
SOLAR_MINIMUM_KW = 1.000
SOLAR_CAP_KW = 1.000
SOLAR_TARGET_KW = SOLAR_BASELINE_KW - SOLAR_MINIMUM_KW
SOLAR_COMPARISON_BAND_KW = 0.050
SOLAR_MAX_BIAS_KW = 0.100
PCC_MINIMUM_KW = 1.300
PCC_BAND_KW = 0.050
BUILDING_KW = 4.50
COMPUTE_BASELINE_KW = 3.00
COMPUTE_SHIFT_STEP_KW = 0.150
ESS_PLANNED_SUPPORT_KW = 0.300
BASELINE_PCC_KW = BUILDING_KW + COMPUTE_BASELINE_KW - SOLAR_BASELINE_KW
EPS = 1e-7


def solar_output(available, setpoint):
    if available < SOLAR_TARGET_KW:
        return available
    return min(available, max(available - SOLAR_CAP_KW, setpoint))


def plan_solar(forecast, max_bias=SOLAR_MAX_BIAS_KW):
    """Use the forecast before dispatch. Conserve in-band slots before allowing greater bias."""
    setpoints = [SOLAR_TARGET_KW] * len(forecast)
    outputs = [solar_output(available, SOLAR_TARGET_KW) for available in forecast]
    unmet = fsum(outputs) - len(forecast) * SOLAR_TARGET_KW
    for bias in (min(max_bias, SOLAR_COMPARISON_BAND_KW), max_bias):
        lower = [solar_output(available, SOLAR_TARGET_KW - bias) for available in forecast]
        # In the second pass, using the largest remaining headroom first minimizes
        # how many additional slots need to leave the comparison band.
        indices = sorted(range(len(forecast)), key=lambda i: lower[i] - outputs[i])
        for i in indices:
            extra = min(max(0.0, unmet), outputs[i] - lower[i])
            if extra > EPS:
                outputs[i] -= extra
                setpoints[i] = outputs[i]
                unmet -= extra
    return setpoints


def collect(forecast, observed):
    if (len(forecast) != HOLD // CADENCE or len(observed) != len(forecast)
            or any(not isfinite(kw) or kw < 0 for series in (forecast, observed) for kw in series)):
        raise ValueError("Expected a nonnegative forecast and measurement for every hold slot")
    setpoints = plan_solar(forecast)
    energy, deferred = ESS_START_KWH, 0.0
    meters = []

    def read_meter(second, solar_kw, compute_kw, storage_kw, remaining_work):
        meters.append({
            "offset_s": second, "solar_kw": round(solar_kw, 9), "compute_kw": round(compute_kw, 9),
            "ess_kw": round(storage_kw, 9), "ess_kwh": round(energy, 9),
            "pcc_kw": round(BUILDING_KW + compute_kw - solar_kw - storage_kw, 9),
            "pending_compute_kwh": round(remaining_work, 9),
        })

    for i, (expected, actual, setpoint) in enumerate(zip(forecast, observed, setpoints)):
        # Schedule flexible compute from the forecast. Size the battery response
        # from the measured generation and the scheduled compute load.
        expected_solar_loss = SOLAR_BASELINE_KW - solar_output(expected, setpoint)
        expected_offset = PCC_MINIMUM_KW + expected_solar_loss - ESS_PLANNED_SUPPORT_KW
        shift = min(COMPUTE_BASELINE_KW, max(0.0, floor(expected_offset / COMPUTE_SHIFT_STEP_KW + EPS)
                                             * COMPUTE_SHIFT_STEP_KW))
        deferred += shift * HOURS_PER_SAMPLE
        solar = solar_output(actual, setpoint)
        # Less generation increases import. Storage and compute must cover that
        # loss as well as the requested reduction at the point of connection.
        residual = PCC_MINIMUM_KW + (SOLAR_BASELINE_KW - solar) - shift
        discharge = min(max(0.0, residual), ESS_DISPATCH_KW,
                        max(0.0, energy - ESS_RESERVE_KWH) * ESS_EFFICIENCY / HOURS_PER_SAMPLE)
        energy -= discharge * HOURS_PER_SAMPLE / ESS_EFFICIENCY
        read_meter(i * CADENCE, solar, COMPUTE_BASELINE_KW - shift, discharge, deferred)
        meters[-1].update(available_solar_kw=actual, planned_solar_setpoint_kw=round(setpoint, 9))

    for second in range(HOLD, HOLD + RECOVERY, CADENCE):
        resumed = min(COMPUTE_BASELINE_KW, max(0.0, deferred) / HOURS_PER_SAMPLE)
        deferred -= resumed * HOURS_PER_SAMPLE
        charge = min(ESS_RECHARGE_KW, max(0.0, ESS_START_KWH - energy) / ESS_EFFICIENCY / HOURS_PER_SAMPLE)
        energy += charge * ESS_EFFICIENCY * HOURS_PER_SAMPLE
        read_meter(second, SOLAR_BASELINE_KW, COMPUTE_BASELINE_KW + resumed, -charge, deferred)
    return meters


def evaluate(meters):
    expected_offsets = set(range(0, HOLD + RECOVERY, CADENCE))
    if len(meters) != len(expected_offsets) or {row["offset_s"] for row in meters} != expected_offsets:
        return {"status": "hold_missing_or_duplicate_meter_samples"}
    ordered = sorted(meters, key=lambda row: row["offset_s"])
    held = ordered[:HOLD // CADENCE]
    recovery = ordered[HOLD // CADENCE:]
    shared_fields = ("solar_kw", "compute_kw", "ess_kw", "ess_kwh", "pcc_kw", "pending_compute_kwh")
    if (any(not isfinite(row[key]) for row in ordered for key in shared_fields)
            or any(not isfinite(row[key]) for row in held
                   for key in ("available_solar_kw", "planned_solar_setpoint_kw"))):
        return {"status": "hold_invalid_meter_samples"}
    count = len(held)
    contributions = {
        "solar": [row["solar_kw"] - SOLAR_BASELINE_KW for row in held],
        "ess": [row["ess_kw"] for row in held],
        "datacenter": [COMPUTE_BASELINE_KW - row["compute_kw"] for row in held],
    }
    average = {asset: fsum(values) / count for asset, values in contributions.items()}
    pcc_reductions = [BASELINE_PCC_KW - row["pcc_kw"] for row in held]
    matching = sum(PCC_MINIMUM_KW - EPS <= kw <= PCC_MINIMUM_KW + PCC_BAND_KW + EPS for kw in pcc_reductions)
    balance_error = max(abs(kw - fsum(resource[i] for resource in contributions.values()))
                        for i, kw in enumerate(pcc_reductions))
    solar_errors = [abs(row["solar_kw"] - SOLAR_TARGET_KW) for row in held]
    fixed_errors = [abs(max(0., row["available_solar_kw"] - SOLAR_CAP_KW) - SOLAR_TARGET_KW) for row in held]
    baseline_mae = fsum(fixed_errors) / count
    solar_mae = fsum(solar_errors) / count
    applied = [row["available_solar_kw"] - row["solar_kw"] for row in held]
    max_applied = max(applied)
    solar_average_reduction = -average["solar"]
    recovery_peak = max(row["pcc_kw"] for row in recovery)
    shifted = fsum(contributions["datacenter"]) * HOURS_PER_SAMPLE
    resumed = fsum(row["compute_kw"] - COMPUTE_BASELINE_KW for row in recovery) * HOURS_PER_SAMPLE
    restored = recovery[-1]["ess_kwh"]
    passes = {
        "solar_minimum": solar_average_reduction >= SOLAR_MINIMUM_KW - EPS,
        "solar_authorized_cap": min(applied) >= -EPS and max_applied <= SOLAR_CAP_KW + EPS,
        "solar_tracking_error_improved": solar_mae < baseline_mae - EPS,
        "pcc_minimum_and_band": matching == count,
        "resource_balance": balance_error <= EPS,
        "all_three_responded": all(abs(value) > EPS for value in average.values()),
        "ess_limits_and_recovery": (min(row["ess_kwh"] for row in ordered) >= ESS_RESERVE_KWH - EPS
                                     and max(row["ess_kw"] for row in held) <= ESS_DISPATCH_KW + EPS
                                     and abs(restored - ESS_START_KWH) <= EPS),
        "compute_restored_by_deadline": abs(shifted - resumed) <= EPS,
        "pcc_protection": (min(row["pcc_kw"] for row in ordered) >= -EPS
                           and max(row["pcc_kw"] for row in ordered) <= IMPORT_LIMIT_KW + EPS),
    }
    return {
        "status": "pass" if all(passes.values()) else "fail", "checks": passes,
        "held_samples": count, "matching_pcc_samples": matching,
        "solar_in_comparison_band_samples": sum(error <= SOLAR_COMPARISON_BAND_KW + EPS for error in solar_errors),
        "fixed_solar_mae_kw": baseline_mae, "solar_mae_kw": solar_mae, "solar_max_error_kw": max(solar_errors),
        "solar_average_reduction_kw": solar_average_reduction, "solar_max_applied_reduction_kw": max_applied,
        "pcc_average_reduction_kw": fsum(pcc_reductions) / count, "pcc_min_reduction_kw": min(pcc_reductions),
        "pcc_max_reduction_kw": max(pcc_reductions), "pcc_recovery_peak_kw": recovery_peak,
        "pcc_balance_max_error_kw": balance_error, "resources_average_reduction_kw": average,
        "ess_min_soc_pct": 100 * min(row["ess_kwh"] for row in ordered) / ESS_CAPACITY_KWH,
        "ess_restored_soc_pct": 100 * restored / ESS_CAPACITY_KWH,
        "compute_shifted_kwh": shifted, "compute_resumed_kwh": resumed,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    raw = args.input.read_bytes()
    profile = json.loads(raw)
    forecast = profile["forecast_solar_kw"] * profile["repeat"]
    observed = profile["observed_solar_kw"] * profile["repeat"]
    meters = collect(forecast, observed)
    result = evaluate(meters)
    receipt = {
        "equipment": "virtual_solar_ess_datacenter_pcc", "clock": "accelerated",
        "profile_sha256": sha256(raw).hexdigest(), "sample_period_s": CADENCE, "hold_s": HOLD, "recovery_s": RECOVERY,
        "solar_minimum_kw": SOLAR_MINIMUM_KW, "solar_target_kw": SOLAR_TARGET_KW,
        "solar_authorized_cap_kw": SOLAR_CAP_KW, "solar_comparison_band_kw": SOLAR_COMPARISON_BAND_KW,
        "solar_max_planned_bias_kw": SOLAR_MAX_BIAS_KW, "pcc_minimum_kw": PCC_MINIMUM_KW, "pcc_band_kw": PCC_BAND_KW,
        "baseline_pcc_kw": BASELINE_PCC_KW, "result": result, "meter_samples": meters,
    }
    args.output.write_text(json.dumps(receipt, indent=2) + "\n")
    print(json.dumps(result, indent=2))
    return 0 if result["status"] == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main())

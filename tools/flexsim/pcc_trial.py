"""Exercise signed point-of-connection metering with virtual VPP equipment."""

import argparse
from datetime import datetime, timezone
from hashlib import sha256
import json
from math import sin
from pathlib import Path
import time


CADENCE = 5
RESPONSE_LIMIT = 60
HOLD = 15 * 60
RECOVERY = 15 * 60
EXPORT_KW = 0.50
EXPORT_TOLERANCE_KW = 0.05
EXPORT_PROTECTION_KW = 0.60
IMPORT_LIMIT_KW = 11.00
IMPORT_INCREASE_KW = 0.50
ESS_CAPACITY_KWH = 2.0
ESS_RESERVE_KWH = 0.80
ESS_START_KWH = 1.0
ESS_EFFICIENCY = 0.90
ESS_DISPATCH_KW = 0.50
ESS_RECHARGE_KW = 0.62
HOURS_PER_SAMPLE = CADENCE / 3600


def collect(direction, realtime):
    """Positive PCC power imports from the grid. Positive ESS power discharges."""
    samples, energy = [], ESS_START_KWH
    started = time.monotonic()
    dispatch_after = 20
    recovery_start = RESPONSE_LIMIT + HOLD
    for second in range(-60, recovery_start + RECOVERY, CADENCE):
        if realtime:
            time.sleep(max(0, started + second + 60 - time.monotonic()))
        active = RESPONSE_LIMIT <= second < recovery_start
        recovering = second >= recovery_start
        if direction == "export":
            building_kw = 2.50
            compute_kw = 3.0 if active else 5.0 if recovering else 4.0
            baseline_compute_kw = 4.0
            available_solar_kw = 5.95 + 0.20 * sin(second / 31)
            baseline_solar_kw = 5.50
        elif direction == "import_increase":
            building_kw = 9.50 + 0.04 * sin(second / 31)
            baseline_compute_kw = 2.50
            compute_kw = 2.70 if active else 2.30 if recovering else baseline_compute_kw
            available_solar_kw = 2.28 + 0.08 * sin(second / 41)
            baseline_solar_kw = available_solar_kw
        else:
            building_kw = 6.00 if recovering else 13.60 + 0.04 * sin(second / 31)
            compute_kw = 0.0 if active else 6.0 if recovering else 3.0
            baseline_compute_kw = 3.0
            available_solar_kw = 2.28 + 0.08 * sin(second / 41)
            baseline_solar_kw = available_solar_kw

        ess_kw = 0.0
        if direction == "import_increase":
            if active:
                ess_kw = -0.30
                energy -= ess_kw * HOURS_PER_SAMPLE * ESS_EFFICIENCY
            elif recovering:
                ess_kw = min(0.25, max(0, energy - ESS_START_KWH) * ESS_EFFICIENCY / HOURS_PER_SAMPLE)
                energy -= ess_kw * HOURS_PER_SAMPLE / ESS_EFFICIENCY
        elif active:
            ess_kw = min(ESS_DISPATCH_KW, (energy - ESS_RESERVE_KWH) * ESS_EFFICIENCY / HOURS_PER_SAMPLE)
            energy -= ess_kw * HOURS_PER_SAMPLE / ESS_EFFICIENCY
        elif recovering and energy < ESS_START_KWH:
            ess_kw = -min(ESS_RECHARGE_KW, (ESS_START_KWH - energy) / ESS_EFFICIENCY / HOURS_PER_SAMPLE)
            energy -= ess_kw * HOURS_PER_SAMPLE * ESS_EFFICIENCY

        consumption_kw = building_kw + compute_kw
        solar_kw = baseline_solar_kw
        if dispatch_after <= second < recovery_start and direction == "export":
            solar_kw = min(available_solar_kw, max(0, consumption_kw + EXPORT_KW - ess_kw))
        pcc_kw = consumption_kw - solar_kw - ess_kw
        samples.append({
            "offset_s": second, "pcc_kw": round(pcc_kw, 6),
            "baseline_pcc_kw": round(building_kw + baseline_compute_kw - baseline_solar_kw, 6),
            "solar_kw": round(solar_kw, 6), "building_kw": round(building_kw, 6),
            "compute_kw": compute_kw, "baseline_compute_kw": baseline_compute_kw,
            "ess_kw": round(ess_kw, 6), "ess_soc_pct": round(100 * energy / ESS_CAPACITY_KWH, 6),
        })
    return samples


def evaluate(direction, samples):
    recovery_start = RESPONSE_LIMIT + HOLD
    required = set(range(-60, recovery_start + RECOVERY, CADENCE))
    observed = {row["offset_s"] for row in samples}
    if observed != required or len(samples) != len(required):
        return {"status": "hold_missing_or_duplicate_meter_samples"}
    response = [row for row in samples if 0 <= row["offset_s"] < recovery_start]
    hold = [row for row in response if row["offset_s"] >= RESPONSE_LIMIT]
    recovery = [row for row in samples if row["offset_s"] >= recovery_start]
    control = response + recovery

    def in_band(row):
        if direction == "export":
            return -(EXPORT_KW + EXPORT_TOLERANCE_KW) <= row["pcc_kw"] <= -(EXPORT_KW - EXPORT_TOLERANCE_KW)
        if direction == "import_increase":
            change_kw = row["pcc_kw"] - row["baseline_pcc_kw"]
            return (abs(change_kw - IMPORT_INCREASE_KW) <= EXPORT_TOLERANCE_KW
                    and row["pcc_kw"] <= IMPORT_LIMIT_KW)
        return 0 <= row["pcc_kw"] <= IMPORT_LIMIT_KW

    sustained = next((row["offset_s"] for row in reversed(response) if not in_band(row)), -CADENCE) + CADENCE
    matching = sum(in_band(row) for row in hold)
    shift_sign = -1 if direction == "import_increase" else 1
    shifted_kwh = shift_sign * sum(row["baseline_compute_kw"] - row["compute_kw"] for row in response) * HOURS_PER_SAMPLE
    resumed_kwh = shift_sign * sum(row["compute_kw"] - row["baseline_compute_kw"] for row in recovery) * HOURS_PER_SAMPLE
    delivery_kwh = sum(-row["pcc_kw"] for row in hold) * HOURS_PER_SAMPLE
    hold_min = min(row["pcc_kw"] for row in hold)
    hold_max = max(row["pcc_kw"] for row in hold)
    protection_ok = min(row["pcc_kw"] for row in control) >= -EXPORT_PROTECTION_KW
    recovery_peak = max(row["pcc_kw"] for row in recovery)
    minimum_soc = min(row["ess_soc_pct"] for row in control)
    maximum_soc = max(row["ess_soc_pct"] for row in control)
    restored_soc = recovery[-1]["ess_soc_pct"]
    passed = (
        sustained <= RESPONSE_LIMIT and matching == len(hold) and protection_ok
        and recovery_peak <= IMPORT_LIMIT_KW and minimum_soc >= 100 * ESS_RESERVE_KWH / ESS_CAPACITY_KWH
        and maximum_soc <= 80 and restored_soc == 100 * ESS_START_KWH / ESS_CAPACITY_KWH
        and 0 < shifted_kwh <= resumed_kwh
    )
    return {
        "status": "pass" if passed else "fail",
        "seconds_to_sustained_band": sustained,
        "held_samples": len(hold), "matching_samples": matching,
        "pcc_hold_min_kw": hold_min, "pcc_hold_max_kw": hold_max,
        "signed_export_during_hold_kwh": round(delivery_kwh, 6),
        "largest_export_over_target_kw": round(max(0, -hold_min - EXPORT_KW), 6) if direction == "export" else None,
        "largest_import_over_cap_kw": round(max(0, hold_max - IMPORT_LIMIT_KW), 6) if direction != "export" else None,
        "import_increase_kwh": round(sum(row["pcc_kw"] - row["baseline_pcc_kw"] for row in hold)
                                     * HOURS_PER_SAMPLE, 6) if direction == "import_increase" else None,
        "ess_min_soc_pct": minimum_soc, "ess_max_soc_pct": maximum_soc, "ess_restored_soc_pct": restored_soc,
        "shifted_compute_kwh": round(shifted_kwh, 6), "resumed_compute_kwh": round(resumed_kwh, 6),
        "recovery_peak_import_kw": recovery_peak,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--realtime", action="store_true", help="Collect at five-second wall-clock intervals")
    args = parser.parse_args()
    started = datetime.now(timezone.utc)
    trials = {}
    for direction in ("export", "import", "import_increase"):
        samples = collect(direction, args.realtime)
        trials[direction] = {"result": evaluate(direction, samples), "meter_samples": samples}
    receipt = {
        "equipment": "virtual_solar_ess_datacenter_pcc", "clock": "wall" if args.realtime else "accelerated",
        "started_at_utc": started.isoformat(), "finished_at_utc": datetime.now(timezone.utc).isoformat(),
        "sample_period_s": CADENCE, "response_limit_s": RESPONSE_LIMIT, "hold_s": HOLD, "recovery_s": RECOVERY,
        "export_target_kw": EXPORT_KW, "export_tolerance_kw": EXPORT_TOLERANCE_KW,
        "import_increase_target_kw": IMPORT_INCREASE_KW, "import_limit_kw": IMPORT_LIMIT_KW, "trials": trials,
    }
    args.output.write_text(json.dumps(receipt, indent=2) + "\n")
    result = {direction: trial["result"] for direction, trial in trials.items()}
    print(json.dumps({"receipt_sha256": sha256(args.output.read_bytes()).hexdigest(), **result}, indent=2))
    return 0 if all(trial["status"] == "pass" for trial in result.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())

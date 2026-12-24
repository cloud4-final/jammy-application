package main

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"
)

func TestFullRehearsal(t *testing.T) {
	var output bytes.Buffer
	if err := run("testdata/operating-day.json", &output); err != nil {
		t.Fatal(err)
	}
	var response TenantReport
	if err := json.Unmarshal(output.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	report := response.Report
	if !report.SampleOnly || response.TenantID != "tenant-demo" || report.Month != "2026-12" {
		t.Fatalf("report is missing its tenant or sample designation: %+v", response)
	}
	want := []string{"approval_required", "acked", "stale_epoch", "duplicate", "conflicting_instruction",
		"acked", "storage_soc_limit", "storage_power_limit", "job_deadline_or_already_running",
		"acked", "expired", "acked"}
	var got []string
	for _, delivery := range report.Deliveries {
		got = append(got, delivery.Ack)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("delivery outcomes = %v, want %v", got, want)
	}
	if len(report.Results) != 4 {
		t.Fatalf("expected exactly four performed instructions, got %v", report.Results)
	}
	charge, discharge, shift, solar := report.Results[0], report.Results[1], report.Results[2], report.Results[3]
	if charge.Kind != storageCharge || *charge.EnergyKWh != 5 || *charge.FinalSocPct != 55 ||
		discharge.Kind != storageDischarge || *discharge.EnergyKWh != 10 || *discharge.FinalSocPct != 45 {
		t.Fatalf("unexpected ESS evidence: %+v %+v", charge, discharge)
	}
	if shift.JobID != "compute-01" || !*shift.DeadlineMet || solar.ObservedKW != 20 {
		t.Fatalf("unexpected shift or curtailment evidence: %+v %+v", shift, solar)
	}
	if len(report.Recommendations) != 1 {
		t.Fatalf("expected one job recommendation, got %+v", report.Recommendations)
	}
	rec := report.Recommendations[0]
	if !rec.ApprovalRequired || !rec.DeadlineMet || rec.BaselinePeakKW != 125 || rec.RecommendedPeakKW != 90 ||
		rec.SimulatedBaselinePeakKW != 135 || rec.SimulatedRecommendedPeakKW != 100 ||
		!rec.Start.Equal(shift.EffectiveStart) {
		t.Fatalf("unexpected forecast comparison: %+v", rec)
	}
}

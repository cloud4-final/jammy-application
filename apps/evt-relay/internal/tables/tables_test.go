package tables

import (
	"strings"
	"testing"
)

func TestSubjectsAndStreams(t *testing.T) {
	for class, want := range map[string]string{
		Instruction: "jammy.evt.instruction.a",
		Sequence:    "jammy.evt.sequence.a",
		Status:      "jammy.evt.status.a",
	} {
		if got := Subject(class, "a"); got != want {
			t.Fatalf("Subject(%s) = %s, want %s", class, got, want)
		}
		if got := Stream(class); got != "evt-"+class {
			t.Fatalf("Stream(%s) = %s", class, got)
		}
	}
}

func TestEveryTableHasOneClass(t *testing.T) {
	want := map[string]string{
		"instructions": Instruction, "commands": Instruction, "compliance": Instruction,
		"leader_generation": Sequence, "site_lease_state": Sequence,
		"summary_1m": Status, "incidents": Status,
	}
	specs := All()
	if len(specs) != len(want) {
		t.Fatalf("%d specs, want %d", len(specs), len(want))
	}
	seen := map[string]bool{}
	for _, spec := range specs {
		if seen[spec.Name] {
			t.Fatalf("%s listed twice", spec.Name)
		}
		seen[spec.Name] = true
		if want[spec.Name] != spec.Class {
			t.Fatalf("%s class %q, want %q", spec.Name, spec.Class, want[spec.Name])
		}
		for _, key := range spec.Key {
			if !strings.Contains(strings.Join(spec.Row, ","), key) {
				t.Fatalf("%s key %s is not a row field", spec.Name, key)
			}
		}
		if spec.Lookback != (spec.Name == "summary_1m") || strings.Contains(spec.SQL, "$5") != spec.Lookback {
			t.Fatalf("%s lookback mismatch", spec.Name)
		}
		if !strings.Contains(spec.SQL, "FROM jammy."+spec.Name+" t") {
			t.Fatalf("%s SQL reads the wrong table:\n%s", spec.Name, spec.SQL)
		}
	}
}

func TestSelect(t *testing.T) {
	specs, err := Select([]string{"incidents", "instructions"})
	if err != nil || len(specs) != 2 || specs[0].Name != "instructions" || specs[1].Name != "incidents" {
		t.Fatalf("Select = %v, %v", specs, err)
	}
	if _, err := Select([]string{"instructions", "raw_events"}); err == nil || !strings.Contains(err.Error(), "EVT_TABLES") {
		t.Fatalf("unknown table error = %v", err)
	}
}

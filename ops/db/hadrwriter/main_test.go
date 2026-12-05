package main

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
)

func TestSummarizeFailoverWithOrphan(t *testing.T) {
	events := []Event{
		{Ev: "role", T: 0.0, Host: "h1:5433", Role: "primary"},
		{Ev: "role", T: 0.0, Host: "h2:5433", Role: "standby"},
		{Ev: "commit", T: 0.1, RunID: "r1", Seq: 1},
		{Ev: "commit", T: 0.2, RunID: "r1", Seq: 2},
		{Ev: "commit", T: 0.3, RunID: "r1", Seq: 3},
		{Ev: "fail", T: 0.5, RunID: "r1", Seq: 4},
		{Ev: "role", T: 0.6, Host: "h1:5433", Role: "down"},
		{Ev: "fail", T: 1.0, RunID: "r1", Seq: 5},
		{Ev: "role", T: 5.0, Host: "h2:5433", Role: "primary"},
		{Ev: "commit", T: 5.2, RunID: "r1", Seq: 6},
		{Ev: "commit", T: 5.3, RunID: "r1", Seq: 7},
		{Ev: "stop", T: 5.4, RunID: "r1"},
	}
	present := map[int64]bool{1: true, 2: true, 3: true, 5: true, 6: true, 7: true}
	got := Summarize(events, present)
	want := Summary{
		RunID: "r1", Attempts: 7, Commits: 5, Fails: 2,
		FirstFailT: 0.5, RecoverT: 5.2, WriteGapS: 4.9, PromotionS: 4.5,
		InitialPrimary: "h1:5433", NewPrimary: "h2:5433", PostFailCommits: 2,
		AckedMissing: []int64{}, CommitLoss: 0, OrphanCommits: 1, Recovered: true,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v\nwant %+v", got, want)
	}
}

func TestSummarizeDetectsCommitLoss(t *testing.T) {
	events := []Event{
		{Ev: "commit", T: 1, RunID: "r2", Seq: 1},
		{Ev: "commit", T: 2, RunID: "r2", Seq: 2},
		{Ev: "commit", T: 3, RunID: "r2", Seq: 3},
	}
	got := Summarize(events, map[int64]bool{1: true, 3: true})
	if got.CommitLoss != 1 || !reflect.DeepEqual(got.AckedMissing, []int64{2}) {
		t.Fatalf("got loss %d missing %v, want 1 [2]", got.CommitLoss, got.AckedMissing)
	}
}

func TestSummarizeNoRecoveryCountsTrailingGap(t *testing.T) {
	events := []Event{
		{Ev: "role", T: 0, Host: "h1:5433", Role: "primary"},
		{Ev: "commit", T: 10, RunID: "r3", Seq: 1},
		{Ev: "fail", T: 20, RunID: "r3", Seq: 2},
		{Ev: "fail", T: 21, RunID: "r3", Seq: 3},
		{Ev: "stop", T: 80, RunID: "r3"},
	}
	got := Summarize(events, map[int64]bool{1: true})
	if got.Recovered || got.PromotionS != -1 || got.WriteGapS != 70 || got.CommitLoss != 0 || got.PostFailCommits != 0 {
		t.Fatalf("got %+v", got)
	}
}

func TestSummarizeWithoutFailuresIsRecovered(t *testing.T) {
	events := []Event{
		{Ev: "commit", T: 1, RunID: "r4", Seq: 1},
		{Ev: "commit", T: 1.1, RunID: "r4", Seq: 2},
		{Ev: "stop", T: 1.2, RunID: "r4"},
	}
	got := Summarize(events, map[int64]bool{1: true, 2: true})
	if !got.Recovered || got.Fails != 0 || got.CommitLoss != 0 || got.PromotionS != -1 || got.WriteGapS != 0.1 {
		t.Fatalf("got %+v", got)
	}
}

func TestHostsFromDSNKeepsOrderAndDedupes(t *testing.T) {
	got, err := HostsFromDSN("postgres://u:p@10.0.0.1:5433,10.0.0.2:5433,10.0.0.3:5433/jammy?sslmode=prefer&target_session_attrs=read-write")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"10.0.0.1:5433", "10.0.0.2:5433", "10.0.0.3:5433"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}

func TestHostsFromDSNHidesPassword(t *testing.T) {
	_, err := HostsFromDSN("postgres://u:secretpw@h1:notaport/jammy")
	if err == nil || strings.Contains(err.Error(), "secretpw") {
		t.Fatalf("err = %v", err)
	}
}

func TestReadDSNTakesFirstNonEmptyLine(t *testing.T) {
	got, err := ReadDSN(strings.NewReader("\n  postgres://u@h/db  \nignored\n"))
	if err != nil || got != "postgres://u@h/db" {
		t.Fatalf("got %q, %v", got, err)
	}
	if _, err := ReadDSN(strings.NewReader("")); err == nil {
		t.Fatal("empty stdin must fail")
	}
}

func TestRunRejectsWriteWithoutDuration(t *testing.T) {
	var out bytes.Buffer
	code := run([]string{"-mode", "write", "-run-id", "x"}, strings.NewReader("postgres://u@h/db\n"), &out)
	if code != 2 {
		t.Fatalf("exit %d, want 2", code)
	}
}

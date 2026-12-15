package exportdb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

var errLockTimeout = fmt.Errorf("begin: %w", &pgconn.PgError{Code: "55P03"})

func TestAdvisoryLockMatchesPythonArchiver(t *testing.T) {
	if !strings.Contains(advisoryLockQuery, "hashtext('jammy'), hashtext('archive_exports')") {
		t.Fatalf("unexpected advisory lock query: %q", advisoryLockQuery)
	}
}

func TestExportKeyWithS3Prefix(t *testing.T) {
	if got := (&Exporter{}).exportKey("raw_events_2026112300"); got != "exports/direct-db/raw_events_2026112300.json" {
		t.Fatalf("default exportKey = %q", got)
	}
	if got := (&Exporter{KeyPrefix: "/site-a/"}).exportKey("raw_events_2026112300"); got != "site-a/exports/direct-db/raw_events_2026112300.json" {
		t.Fatalf("prefixed exportKey = %q", got)
	}
}

func TestLockTimeoutBackoffIsBounded(t *testing.T) {
	e := &Exporter{}
	if got := e.LockBackoff(); got != 0 {
		t.Fatalf("LockBackoff before any timeout = %v, want 0", got)
	}
	want := []time.Duration{2, 4, 8, 16, 32, 60, 60, 60}
	for i, w := range want {
		e.observe(errLockTimeout)
		if got := e.LockBackoff(); got != w*time.Second {
			t.Fatalf("LockBackoff after %d timeouts = %v, want %v", i+1, got, w*time.Second)
		}
	}
	for range 100 {
		e.observe(errLockTimeout)
	}
	if got := e.LockBackoff(); got != 60*time.Second {
		t.Fatalf("LockBackoff after many timeouts = %v, want 60s", got)
	}
}

func TestLockTimeoutKeepsPreparedExport(t *testing.T) {
	e := &Exporter{}
	prepared := &preparedExport{part: Manifest{Partition: "raw_events_2026112300"}}
	e.retain(errLockTimeout, prepared)
	if e.pending != prepared {
		t.Fatal("pending export not kept after lock timeout")
	}
	e.pending = nil
	e.retain(errors.New("other"), prepared)
	if e.pending != nil {
		t.Fatal("pending export kept after non lock timeout error")
	}
}

func TestLockTimeoutResetsOnSuccess(t *testing.T) {
	e := &Exporter{}
	e.observe(errLockTimeout)
	e.observe(errLockTimeout)
	e.observe(nil)
	if got := e.LockBackoff(); got != 0 {
		t.Fatalf("LockBackoff after success = %v, want 0", got)
	}
	e.observe(errLockTimeout)
	if got := e.LockBackoff(); got != 2*time.Second {
		t.Fatalf("LockBackoff after reset and one timeout = %v, want 2s", got)
	}
}

func TestIsLockTimeout(t *testing.T) {
	if !IsLockTimeout(errLockTimeout) {
		t.Fatal("55P03 not detected")
	}
	if IsLockTimeout(errors.New("x")) || IsLockTimeout(nil) || IsLockTimeout(&pgconn.PgError{Code: "40001"}) {
		t.Fatal("non 55P03 detected as lock timeout")
	}
}

func TestLockTimeoutAlertFromTenthConsecutive(t *testing.T) {
	e := &Exporter{}
	for i := 1; i <= 12; i++ {
		e.observe(errLockTimeout)
		if got, want := e.LockTimeoutAlert(), i >= 10; got != want {
			t.Fatalf("LockTimeoutAlert after %d timeouts = %v, want %v", i, got, want)
		}
	}
}

func TestOtherErrorResetsLockTimeoutStreak(t *testing.T) {
	e := &Exporter{}
	for range 9 {
		e.observe(errLockTimeout)
	}
	e.observe(errors.New("other"))
	e.observe(errLockTimeout)
	if got := e.LockBackoff(); got != 2*time.Second {
		t.Fatalf("LockBackoff = %v, want 2s", got)
	}
	if e.LockTimeoutAlert() {
		t.Fatal("alert raised after streak was broken")
	}
}

func TestOtherErrorAfterAlertStreakClearsAlertAndBackoff(t *testing.T) {
	e := &Exporter{}
	for range 12 {
		e.observe(errLockTimeout)
	}
	e.observe(errors.New("other"))
	if e.LockTimeoutAlert() {
		t.Fatal("alert still raised after non lock timeout error")
	}
	if got := e.LockBackoff(); got != 0 {
		t.Fatalf("LockBackoff = %v, want 0", got)
	}
}

func TestFinalResultDrivesLockTimeoutStreak(t *testing.T) {
	e := &Exporter{}
	e.next = func(context.Context) (bool, error) { return false, errLockTimeout }
	want := []time.Duration{2, 4, 8, 16, 32, 60, 60, 60, 60, 60}
	for i, w := range want {
		if _, err := e.ExportNext(context.Background()); !IsLockTimeout(err) {
			t.Fatalf("ExportNext err = %v", err)
		}
		if got := e.LockBackoff(); got != w*time.Second {
			t.Fatalf("LockBackoff after %d final timeouts = %v, want %v", i+1, got, w*time.Second)
		}
		if got, wantAlert := e.LockTimeoutAlert(), i+1 >= 10; got != wantAlert {
			t.Fatalf("LockTimeoutAlert after %d final timeouts = %v, want %v", i+1, got, wantAlert)
		}
	}
}

func TestFinalOtherErrorOrSuccessResetsStreak(t *testing.T) {
	e := &Exporter{}
	results := []error{errLockTimeout, errLockTimeout, errors.New("other"), errLockTimeout, nil}
	i := 0
	e.next = func(context.Context) (bool, error) { err := results[i]; i++; return false, err }
	for i := range 3 {
		_, err := e.ExportNext(context.Background())
		if want := i < 2; IsLockTimeout(err) != want {
			t.Fatalf("ExportNext #%d err = %v, lock timeout want %v", i+1, err, want)
		}
		if err == nil {
			t.Fatalf("ExportNext #%d err = nil, want error", i+1)
		}
	}
	if got := e.LockBackoff(); got != 0 {
		t.Fatalf("LockBackoff after other error = %v, want 0", got)
	}
	if _, err := e.ExportNext(context.Background()); !IsLockTimeout(err) {
		t.Fatalf("ExportNext #4 err = %v, want lock timeout", err)
	}
	if got := e.LockBackoff(); got != 2*time.Second {
		t.Fatalf("LockBackoff = %v, want 2s", got)
	}
	if _, err := e.ExportNext(context.Background()); err != nil {
		t.Fatalf("ExportNext #5 err = %v, want nil", err)
	}
	if got := e.LockBackoff(); got != 0 {
		t.Fatalf("LockBackoff after success = %v, want 0", got)
	}
}

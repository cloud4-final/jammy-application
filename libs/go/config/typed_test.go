package config

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func writeSetting(t *testing.T, name, content string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(name+"_FILE", path)
}

func TestDurationFallbackAndFileOverride(t *testing.T) {
	t.Setenv("JAMMY_TYPED_DUR", "")
	_ = os.Unsetenv("JAMMY_TYPED_DUR")
	if got, err := Duration("JAMMY_TYPED_DUR", "2s"); err != nil || got != 2*time.Second {
		t.Fatalf("fallback = %v, %v", got, err)
	}
	t.Setenv("JAMMY_TYPED_DUR", "5m")
	if got, err := Duration("JAMMY_TYPED_DUR", "2s"); err != nil || got != 5*time.Minute {
		t.Fatalf("env = %v, %v", got, err)
	}
	writeSetting(t, "JAMMY_TYPED_DUR", "3h\n")
	if got, err := Duration("JAMMY_TYPED_DUR", "2s"); err != nil || got != 3*time.Hour {
		t.Fatalf("file = %v, %v", got, err)
	}
	t.Setenv("JAMMY_TYPED_DUR_FILE", "/nonexistent/jammy-typed")
	if _, err := Duration("JAMMY_TYPED_DUR", "2s"); err == nil || err.Error() != "JAMMY_TYPED_DUR_FILE: cannot read setting" {
		t.Fatalf("unreadable file error = %v", err)
	}
	t.Setenv("JAMMY_TYPED_DUR_FILE", "")
	t.Setenv("JAMMY_TYPED_DUR", "3d")
	if _, err := Duration("JAMMY_TYPED_DUR", "2s"); err == nil || err.Error() != `invalid duration unit for "JAMMY_TYPED_DUR"` {
		t.Fatalf("bad unit error = %v", err)
	}
}

func TestDurationRangeBounds(t *testing.T) {
	for _, tc := range []struct {
		value, want string
		min, max    time.Duration
	}{
		{"1s", "", time.Second, 0},
		{"0s", "X must be at least 1s", time.Second, 0},
		{"0s", "", 0, time.Hour},
		{"1h", "", 0, time.Hour},
		{"61m", "X must be at most 1h0m0s", 0, time.Hour},
		{"9999h", "", 0, 0},
	} {
		t.Setenv("X", tc.value)
		_, err := DurationRange("X", "1s", tc.min, tc.max)
		switch {
		case tc.want == "" && err != nil, tc.want != "" && (err == nil || err.Error() != tc.want):
			t.Fatalf("value %q min %v max %v: err = %v, want %q", tc.value, tc.min, tc.max, err, tc.want)
		}
	}
}

func TestIntRangeBounds(t *testing.T) {
	const bad = "N must be from 1 to 10"
	for _, tc := range []struct {
		value string
		want  int64
		fail  bool
	}{
		{"1", 1, false}, {"10", 10, false}, {"+5", 5, false}, {"007", 7, false},
		{"0", 0, true}, {"11", 0, true}, {"-1", 0, true}, {"", 0, true}, {"x", 0, true}, {" 5", 0, true},
		{"99999999999999999999", 0, true},
	} {
		t.Setenv("N", tc.value)
		got, err := IntRange("N", "5", 1, 10)
		if tc.fail != (err != nil) || (err != nil && err.Error() != bad) || got != tc.want {
			t.Fatalf("value %q: got %d, %v", tc.value, got, err)
		}
	}
	_ = os.Unsetenv("N")
	if got, err := IntRange("N", "5", 1, 10); err != nil || got != 5 {
		t.Fatalf("fallback = %d, %v", got, err)
	}
	writeSetting(t, "N", "9\n")
	if got, err := IntRange("N", "5", 1, 10); err != nil || got != 9 {
		t.Fatalf("file = %d, %v", got, err)
	}
	t.Setenv("N_FILE", "/nonexistent/jammy-typed")
	if _, err := IntRange("N", "5", 1, 10); err == nil || err.Error() != "N_FILE: cannot read setting" {
		t.Fatalf("unreadable file error = %v", err)
	}
}

func TestBoolAndListParity(t *testing.T) {
	for _, value := range []string{"true", "false", "", "yes", "TRUE", " true"} {
		t.Setenv("B", value)
		got, err := Bool("B", "false")
		want, wantErr := ParseBool(value)
		if got != want || (err == nil) != (wantErr == nil) || (err != nil && err.Error() != "B: "+wantErr.Error()) {
			t.Fatalf("Bool(%q) = %v, %v; ParseBool = %v, %v", value, got, err, want, wantErr)
		}
	}
	for _, value := range []string{"a", "a,b", "", "a,,b", "a, b", ",a"} {
		t.Setenv("L", value)
		got, err := List("L", "x")
		want, wantErr := ParseList(value)
		if !slices.Equal(got, want) || (err == nil) != (wantErr == nil) || (err != nil && err.Error() != "L: "+wantErr.Error()) {
			t.Fatalf("List(%q) = %v, %v; ParseList = %v, %v", value, got, err, want, wantErr)
		}
	}
	_ = os.Unsetenv("B")
	_ = os.Unsetenv("L")
	if got, err := Bool("B", "true"); err != nil || !got {
		t.Fatalf("Bool fallback = %v, %v", got, err)
	}
	if got, err := List("L", "x,y"); err != nil || !slices.Equal(got, []string{"x", "y"}) {
		t.Fatalf("List fallback = %v, %v", got, err)
	}
	writeSetting(t, "B", "true")
	writeSetting(t, "L", "p,q")
	if got, err := Bool("B", "false"); err != nil || !got {
		t.Fatalf("Bool file = %v, %v", got, err)
	}
	if got, err := List("L", "x"); err != nil || !slices.Equal(got, []string{"p", "q"}) {
		t.Fatalf("List file = %v, %v", got, err)
	}
}

func TestRequired(t *testing.T) {
	t.Setenv("R", "")
	if _, err := Required("R"); err == nil || err.Error() != "R is required" {
		t.Fatalf("empty = %v", err)
	}
	t.Setenv("R", "v")
	if got, err := Required("R"); err != nil || got != "v" {
		t.Fatalf("set = %q, %v", got, err)
	}
	t.Setenv("R_FILE", "/nonexistent/jammy-typed")
	if _, err := Required("R"); err == nil || err.Error() != "R_FILE: cannot read setting" {
		t.Fatalf("unreadable = %v", err)
	}
}

package main

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/cloud4-final/jammy-application/apps/portal-publisher/internal/publish"
	"github.com/cloud4-final/jammy-application/libs/go/s3x"
)

var smokeError = regexp.MustCompile(`^([A-Z0-9_]+\ is\ required|invalid\ [A-Z0-9_]+(:.*)?)$`)

// isolate unsets settings so only the values a test sets apply.
func isolate(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		"SITE_ID", "INSTANCE_ID", "S3_BUCKET", "S3_PREFIX", "PORTAL_PREFIX", "PORTAL_INTERVAL_SECONDS",
	} {
		for _, key := range []string{name, name + "_FILE"} {
			t.Setenv(key, "")
			if err := os.Unsetenv(key); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestRejectsInvalidEnv(t *testing.T) {
	t.Run("smoke", func(t *testing.T) {
		isolate(t)
		t.Setenv("SITE_ID", "ci")
		_, err := load()
		if err == nil || err.Error() != "S3_BUCKET is required" || !smokeError.MatchString(err.Error()) {
			t.Fatalf("err=%v", err)
		}
	})
	for _, tc := range []struct{ name, value, want string }{
		{"INSTANCE_ID", "", "INSTANCE_ID is empty and no hostname is available"},
		{"PORTAL_INTERVAL_SECONDS", "0", "PORTAL_INTERVAL_SECONDS must be positive"},
		{"PORTAL_INTERVAL_SECONDS", "-1", "invalid PORTAL_INTERVAL_SECONDS"},
		{"PORTAL_INTERVAL_SECONDS", "1.5", "invalid PORTAL_INTERVAL_SECONDS"},
		{"PORTAL_INTERVAL_SECONDS", "19", "PORTAL_INTERVAL_SECONDS must be at least 20"},
	} {
		t.Run(tc.name+"="+tc.value, func(t *testing.T) {
			isolate(t)
			t.Setenv("SITE_ID", "site-a")
			t.Setenv("S3_BUCKET", "test-bucket")
			t.Setenv(tc.name, tc.value)
			if _, err := load(); err == nil || err.Error() != tc.want {
				t.Fatalf("err=%v want %q", err, tc.want)
			}
		})
	}
}

func TestLoadDefaultsAndPrefix(t *testing.T) {
	isolate(t)
	t.Setenv("SITE_ID", "site-a")
	t.Setenv("S3_BUCKET", "test-bucket")
	t.Setenv("S3_PREFIX", "/site-b/")
	cfg, err := load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.interval != 60 || cfg.portalPrefix != "portal" || cfg.bucket != "test-bucket" {
		t.Fatalf("cfg=%+v", cfg)
	}
	if prefix := publish.New(nil, nil, cfg.bucket, cfg.s3Prefix, cfg.portalPrefix, nil).Prefix(); prefix != "site-b/portal" {
		t.Fatalf("prefix=%q", prefix)
	}
}

// TestS3ClientUsesAWSCABundle checks that the S3 client run() builds through
// s3x.New reads AWS_CA_BUNDLE (PR #33 mounts the bundle and sets this env).
func TestS3ClientUsesAWSCABundle(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing-ca.pem")
	t.Setenv("AWS_CA_BUNDLE", missing)
	if _, err := s3x.New(context.Background()); err == nil || !strings.Contains(err.Error(), missing) {
		t.Fatalf("err=%v, want an error naming %s", err, missing)
	}
}

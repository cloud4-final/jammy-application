package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadCharacterization(t *testing.T) {
	for _, key := range []string{
		"SITE_ID", "INSTANCE_ID", "LOG_LEVEL", "ADMIN_PORT", "HTTP_PORT",
		"PIPELINE_MODE", "S3_PREFIX", "PORTAL_PREFIX", "PORTAL_LISTEN_ADDR",
		"SHUTDOWN_TIMEOUT_SECONDS",
	} {
		for _, name := range []string{key, key + "_FILE"} {
			t.Setenv(name, "")
			if err := os.Unsetenv(name); err != nil {
				t.Fatal(err)
			}
		}
	}

	hostname, _ := os.Hostname()
	dir := t.TempDir()
	adminFile := filepath.Join(dir, "admin")
	if err := os.WriteFile(adminFile, []byte("81\r\n"), 0600); err != nil {
		t.Fatal(err)
	}
	missing := filepath.Join(dir, "missing")

	cases := []struct {
		name string
		env  map[string]string
	}{
		{"defaults", nil},
		{"explicit", map[string]string{
			"SITE_ID": "site-a", "INSTANCE_ID": "portal-a", "LOG_LEVEL": "debug",
			"ADMIN_PORT": "9443", "S3_PREFIX": "/site-a/", "PORTAL_PREFIX": "/views/",
			"PORTAL_LISTEN_ADDR": ":8000", "SHUTDOWN_TIMEOUT_SECONDS": "30",
		}},
		{"empty-site", map[string]string{"SITE_ID": ""}},
		{"empty-instance", map[string]string{"INSTANCE_ID": ""}},
		{"empty-log", map[string]string{"LOG_LEVEL": ""}},
		{"invalid-log-before-admin-file", map[string]string{"LOG_LEVEL": "bogus", "ADMIN_PORT_FILE": missing}},
		{"missing-site-file", map[string]string{"SITE_ID": "site-a", "SITE_ID_FILE": missing}},
		{"missing-instance-file", map[string]string{"SITE_ID": "site-a", "INSTANCE_ID_FILE": missing}},
		{"missing-log-file", map[string]string{"LOG_LEVEL_FILE": missing}},
		{"empty-admin", map[string]string{"ADMIN_PORT": ""}},
		{"admin-min", map[string]string{"ADMIN_PORT": "1"}},
		{"admin-max", map[string]string{"ADMIN_PORT": "65535"}},
		{"admin-below-min", map[string]string{"ADMIN_PORT": "0"}},
		{"admin-above-max", map[string]string{"ADMIN_PORT": "65536"}},
		{"admin-plus", map[string]string{"ADMIN_PORT": "+80"}},
		{"admin-file-override", map[string]string{"ADMIN_PORT": "bogus", "ADMIN_PORT_FILE": adminFile}},
		{"missing-admin-file", map[string]string{"ADMIN_PORT": "80", "ADMIN_PORT_FILE": missing}},
		{"ignored-pipeline-and-http", map[string]string{"PIPELINE_MODE": "bogus", "HTTP_PORT": "0"}},
		{"ignored-pipeline-and-http-files", map[string]string{"PIPELINE_MODE_FILE": missing, "HTTP_PORT_FILE": missing}},
		{"empty-prefixes", map[string]string{"S3_PREFIX": "", "PORTAL_PREFIX": ""}},
		{"empty-address", map[string]string{"PORTAL_LISTEN_ADDR": ""}},
		{"empty-timeout", map[string]string{"SHUTDOWN_TIMEOUT_SECONDS": ""}},
		{"zero-timeout", map[string]string{"SHUTDOWN_TIMEOUT_SECONDS": "0"}},
	}

	var got strings.Builder
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for name, value := range tc.env {
				t.Setenv(name, value)
			}
			cfg, err := load()
			common := cfg.common
			if _, explicit := tc.env["INSTANCE_ID"]; !explicit && tc.env["INSTANCE_ID_FILE"] == "" && common.InstanceID == hostname {
				common.InstanceID = "<hostname>"
			}
			errorText := ""
			if err != nil {
				errorText = err.Error()
			}
			fmt.Fprintf(&got, "%s site=%q instance=%q log=%q admin=%d http=%d pipeline=%q common_shutdown=%s prefix=%q addr=%q shutdown=%s error=%q\n",
				tc.name, common.SiteID, common.InstanceID, common.LogLevel, common.AdminPort,
				common.HTTPPort, common.PipelineMode, common.ShutdownTimeout, cfg.statusPrefix,
				cfg.addr, cfg.shutdownTimeout, errorText)
		})
	}
	golden, err := os.ReadFile("testdata/load_golden.txt")
	if err != nil {
		t.Fatal(err)
	}
	if got.String() != string(golden) {
		t.Fatalf("load snapshot differs from golden:\n%s", got.String())
	}
}

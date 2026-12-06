package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPortalReadsOnlyAuthenticatedTenant(t *testing.T) {
	var keys []string
	server := portal{
		users: map[string]account{"alice": {Tenant: "tenant-a", Password: "secret"}},
		read: func(_ context.Context, _, key string) ([]byte, error) {
			keys = append(keys, key)
			switch key {
			case "portal/tenant-a/latest.json":
				return []byte(`{"tenant_id":"tenant-a","minute":"2026-12-06T12:00:00Z","assets":[{"asset_id":"plant-a","avg_kw":12}]}`), nil
			case "published/tenant-a/latest.json":
				return []byte(`{"tenant_id":"tenant-a","report":{"instruction_id":"b1-report"}}`), nil
			default:
				return nil, fmt.Errorf("unexpected key")
			}
		},
		statusPrefix: "portal/",
		reportPrefix: "published/",
	}.handler()

	for _, tc := range []struct {
		path string
		auth bool
		code int
		body string
	}{
		{"/", false, http.StatusUnauthorized, ""},
		{"/?tenant=tenant-b", true, http.StatusOK, "plant-a"},
		{"/reports/latest?tenant=tenant-b", true, http.StatusOK, "b1-report"},
		{"/tenant-b", true, http.StatusNotFound, ""},
	} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, tc.path, nil)
		if tc.auth {
			req.SetBasicAuth("alice", "secret")
		}
		server.ServeHTTP(rec, req)
		if rec.Code != tc.code || !strings.Contains(rec.Body.String(), tc.body) {
			t.Fatalf("%s: status=%d body=%q", tc.path, rec.Code, rec.Body.String())
		}
	}
	if got := strings.Join(keys, ","); got != "portal/tenant-a/latest.json,published/tenant-a/latest.json" {
		t.Fatal(got)
	}
}

func TestPortalRejectsMislabeledDataAndHandlesMissingReport(t *testing.T) {
	for _, tc := range []struct {
		name, statusTenant, reportPrefix, path string
		code                                   int
	}{
		{"mislabeled status", "tenant-b", "", "/", http.StatusBadGateway},
		{"unlabeled status", "", "", "/", http.StatusBadGateway},
		{"report awaiting publication", "tenant-a", "", "/reports/latest", http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := portal{
				users: map[string]account{"alice": {Tenant: "tenant-a", Password: "secret"}},
				read: func(_ context.Context, _, _ string) ([]byte, error) {
					return fmt.Appendf(nil, `{"tenant_id":%q,"assets":[]}`, tc.statusTenant), nil
				},
				statusPrefix: "portal/",
				reportPrefix: tc.reportPrefix,
			}.handler()
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			req.SetBasicAuth("alice", "secret")
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, req)
			if rec.Code != tc.code {
				t.Fatalf("status=%d body=%q", rec.Code, rec.Body.String())
			}
		})
	}
}

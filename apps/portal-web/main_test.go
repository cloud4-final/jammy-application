package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"html"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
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

func TestReportPageLabelsPublishedSampleAndPreservesJSON(t *testing.T) {
	const report = `{"schema_version":1,"month":"2026-12","sample_only":true,"coverage":{"complete_month":false},"settlements":[{"asset_id":"plant-a","valid_from":"2026-12-22T03:00:00Z","valid_until":"2026-12-22T03:02:00Z","requested_reduction_kw":1,"observed_reduction_kw":0,"decision":"non_compliant"}]}`
	h := portal{
		users: map[string]account{"alice": {Tenant: "tenant-a", Password: "pw"}},
		read: func(_ context.Context, _, key string) ([]byte, error) {
			if key != "published/tenant-a/latest.json" {
				t.Fatalf("unexpected report key %q", key)
			}
			return fmt.Appendf(nil, `{"tenant_id":"tenant-a","report":%s}`, report), nil
		},
		reportPrefix: "published/",
	}.handler()
	if rec := get(h, "/reports", "", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated report page: status=%d", rec.Code)
	}
	rec := get(h, "/reports?tenant=tenant-b", "alice", "pw")
	for _, part := range []string{"시험용 샘플", "게시 범위는 월 일부", "plant-a", "12/22 12:00 KST", "1.000", "0.000", "미이행", `/reports/latest`} {
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), part) {
			t.Fatalf("report page: missing %q or incorrect status %d", part, rec.Code)
		}
	}
	if raw := get(h, "/reports/latest", "alice", "pw"); raw.Code != http.StatusOK || raw.Body.String() != report {
		t.Fatalf("expected original report JSON, status=%d", raw.Code)
	}
}

func TestPortalRejectsMislabeledDataAndHandlesMissingReport(t *testing.T) {
	for _, tc := range []struct {
		name, statusTenant, reportPrefix, path string
		code                                   int
	}{
		{"mislabeled status", "tenant-b", "", "/status", http.StatusBadGateway},
		{"unlabeled status", "", "", "/status", http.StatusBadGateway},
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

func TestPortalSettings(t *testing.T) {
	t.Setenv("S3_PREFIX", "/site-b/")
	for _, name := range []string{"PORTAL_PREFIX", "PORTAL_LISTEN_ADDR"} {
		t.Setenv(name, "")
		if err := os.Unsetenv(name); err != nil {
			t.Fatal(err)
		}
	}
	cfg, err := load()
	if err != nil || cfg.statusPrefix != "site-b/portal/" || cfg.addr != ":8080" {
		t.Fatalf("defaults = %+v, err=%v", cfg, err)
	}
	t.Setenv("PORTAL_PREFIX", "/custom/")
	t.Setenv("PORTAL_LISTEN_ADDR", "127.0.0.1:9000")
	cfg, err = load()
	if err != nil || cfg.statusPrefix != "site-b/custom/" || cfg.addr != "127.0.0.1:9000" {
		t.Fatalf("overrides = %+v, err=%v", cfg, err)
	}
}

func TestPortalServerDrainsActiveRequest(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered, release, shuttingDown := make(chan struct{}), make(chan struct{}), make(chan struct{})
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-release
		w.WriteHeader(http.StatusNoContent)
	})}
	server.RegisterOnShutdown(func() { close(shuttingDown) })
	done := make(chan error, 1)
	go func() { done <- serve(ctx, server, listener, 2*time.Second) }()
	result := make(chan int, 1)
	go func() {
		client := &http.Client{Timeout: 3 * time.Second}
		response, err := client.Get("http://" + listener.Addr().String())
		if err != nil {
			result <- 0
			return
		}
		defer func() { _ = response.Body.Close() }()
		result <- response.StatusCode
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("request never entered")
	}
	cancel()
	select {
	case <-shuttingDown:
	case <-time.After(time.Second):
		t.Error("shutdown never started")
	}
	select {
	case err := <-done:
		t.Errorf("server returned before request drained: %v", err)
	default:
	}
	close(release)
	if status := <-result; status != http.StatusNoContent {
		t.Errorf("request status = %d", status)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("server did not return")
	}
}

func TestPublicStatusAllowListAndCard(t *testing.T) {
	checked := time.Now().UTC().Truncate(time.Second)
	asOf := checked.Add(-time.Minute)
	upstream := fmt.Sprintf(`{"service":{"state":"available"},"data":{"state":"partial","as_of":%q,"affected_window":{"start":%q,"end":%q}},"last_checked_at":%q,"alertname":"B2Takeover","state":"investigating"}`,
		asOf.Format(time.RFC3339), asOf.Add(-time.Minute).Format(time.RFC3339), asOf.Format(time.RFC3339), checked.Format(time.RFC3339))
	var fail bool
	h := portal{
		users:        map[string]account{"alice": {Tenant: "tenant-a", Password: "pw"}},
		read:         func(context.Context, string, string) ([]byte, error) { return nil, errMissing },
		statusPrefix: "portal/",
		publicStatus: func(context.Context) ([]byte, error) {
			if fail {
				return nil, fmt.Errorf("down")
			}
			return []byte(upstream), nil
		},
	}.handler()
	rec := get(h, "/public/status", "", "")
	body := rec.Body.String()
	if rec.Code != http.StatusOK || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("status=%d headers=%v", rec.Code, rec.Header())
	}
	for _, leaked := range []string{"alertname", "investigating", "B2Takeover"} {
		if strings.Contains(body, leaked) {
			t.Fatalf("leaked %q: %s", leaked, body)
		}
	}
	for _, want := range []string{`"state":"partial"`, `"affected_window"`, `"last_checked_at":"` + checked.Format(time.RFC3339) + `"`} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q: %s", want, body)
		}
	}
	if page := get(h, "/", "alice", "pw").Body.String(); !strings.Contains(page, `id="service-status"`) {
		t.Fatal("status card missing")
	} else if strings.Contains(page, `class="card metering-card"`) {
		t.Fatal("tenant-only card shown alongside upstream card")
	}
	for _, bad := range []string{`{"service":{"state":"weird"},"data":{"state":"fresh"}}`, `{"service":{"state":"available"},"data":{"state":"fresh"}}`, `nope`} {
		upstream = bad
		if rec := get(h, "/public/status", "", ""); rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s: status=%d", bad, rec.Code)
		}
	}
	fail = true
	if rec := get(h, "/public/status", "", ""); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("upstream failure: status=%d", rec.Code)
	}
}

func TestPublicStatusOffWithoutUpstream(t *testing.T) {
	h := portal{
		users:        map[string]account{"alice": {Tenant: "tenant-a", Password: "pw"}},
		read:         func(context.Context, string, string) ([]byte, error) { return nil, errMissing },
		statusPrefix: "portal/",
	}.handler()
	if rec := get(h, "/public/status", "", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("status=%d", rec.Code)
	}
	if strings.Contains(get(h, "/", "alice", "pw").Body.String(), "service-status") {
		t.Fatal("card rendered without upstream")
	}
}

func TestMeteringCardUsesLatestTenantAggregate(t *testing.T) {
	now := time.Date(2026, 12, 23, 3, 10, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, minute, state, asOf string
		readErr                   error
	}{
		{"fresh", "2026-12-23T03:08:00Z", "ok", "12/23 12:09 KST", nil},
		{"delayed", "2026-12-23T03:00:00Z", "delayed", "12/23 12:01 KST", nil},
		{"future", "2026-12-23T03:12:00Z", "checking", "", nil},
		{"missing", "", "checking", "", errMissing},
		{"store unavailable", "", "unavailable", "", fmt.Errorf("storage offline")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := portal{
				users: map[string]account{"alice": {Tenant: "tenant-a", Password: "pw"}},
				read: func(_ context.Context, _, key string) ([]byte, error) {
					if key != "portal/tenant-a/latest.json" && key != "portal/tenant-a/1m/202612230300.json" {
						t.Fatalf("unexpected storage key %q", key)
					}
					return fmt.Appendf(nil, `{"tenant_id":"tenant-a","minute":%q,"assets":[{"asset_id":"plant-a","count":1}]}`, tc.minute), tc.readErr
				},
				statusPrefix: "portal/",
				now:          func() time.Time { return now },
			}.handler()
			home := get(h, "/?tenant=tenant-b", "alice", "pw")
			state := fmt.Sprintf(`class="card metering-card" data-state="%s"`, tc.state)
			if home.Code != http.StatusOK || !strings.Contains(home.Body.String(), state) || !strings.Contains(home.Body.String(), tc.asOf) {
				t.Fatalf("expected %s and %q on home, status=%d", state, tc.asOf, home.Code)
			}
			if tc.readErr == nil {
				if frag := get(h, "/status", "alice", "pw"); frag.Code != http.StatusOK || !strings.Contains(frag.Body.String(), state) {
					t.Fatalf("expected %s on refresh, status=%d", state, frag.Code)
				}
				if historical := get(h, "/?minute=202612230300", "alice", "pw"); strings.Contains(historical.Body.String(), `class="card metering-card"`) {
					t.Fatal("historical minute should not show current metering state")
				}
			}
		})
	}
}

func TestPercentScalesBars(t *testing.T) {
	for _, tc := range []struct {
		value, largest float64
		want           string
	}{{50, 100, "50"}, {-120, 120, "100"}, {5, 0, "0"}, {300, 100, "100"}} {
		if got := percent(tc.value, tc.largest); got != tc.want {
			t.Errorf("percent(%v, %v)=%s want %s", tc.value, tc.largest, got, tc.want)
		}
	}
}

func TestMeteringFailureKeepsPortalAndReportAvailable(t *testing.T) {
	data := `{"tenant_id":"tenant-a","minute":"2026-12-20T23:00:00Z","assets":[{"asset_id":"plant-a","avg_kw":12}]}`
	var meteringErr error
	h := portal{
		users:        map[string]account{"alice": {Tenant: "tenant-a", Password: "pw"}},
		statusPrefix: "portal/", reportPrefix: "settlement/",
		read: func(ctx context.Context, _, key string) ([]byte, error) {
			if key == "settlement/tenant-a/latest.json" {
				return []byte(`{"tenant_id":"tenant-a","report":{"period":"2026-12"}}`), nil
			}
			if _, ok := ctx.Deadline(); !ok {
				t.Fatal("metering reads must have a deadline")
			}
			return []byte(data), meteringErr
		},
		publicStatus: func(context.Context) ([]byte, error) {
			return []byte(`{"service":{"state":"checking"},"data":{"state":"checking"}}`), nil
		},
	}.handler()

	if response := get(h, "/status", "", ""); response.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated meter refresh: status=%d", response.Code)
	}
	home := get(h, "/", "alice", "pw")
	for _, want := range []string{"plant-a", "2026-12-21T08:00:00+09:00", `datetime="2026-12-20T23:00:00Z"`} {
		if home.Code != http.StatusOK || !strings.Contains(html.UnescapeString(home.Body.String()), want) {
			t.Fatalf("healthy portal status=%d missing %q", home.Code, want)
		}
	}

	meteringErr = fmt.Errorf("storage temporarily offline")
	home = get(h, "/", "alice", "pw")
	for _, want := range []string{`href="/reports"`, `id="service-status"`, "계량 정보를 조회할 수 없습니다"} {
		if home.Code != http.StatusOK || !strings.Contains(home.Body.String(), want) {
			t.Fatalf("degraded portal status=%d missing %q", home.Code, want)
		}
	}
	for path, want := range map[string]int{
		"/status":               http.StatusBadGateway,
		"/?minute=202612202300": http.StatusBadGateway,
		"/reports/latest":       http.StatusOK,
		"/public/status":        http.StatusOK,
	} {
		if response := get(h, path, "alice", "pw"); response.Code != want {
			t.Errorf("%s: status=%d want %d", path, response.Code, want)
		}
	}

	meteringErr = errMissing
	if response := get(h, "/status", "alice", "pw"); response.Code != http.StatusNotFound {
		t.Fatalf("missing metering refresh status=%d", response.Code)
	}
	if response := get(h, "/", "alice", "pw"); response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "표시할 계량이 없습니다.") {
		t.Fatal("missing initial metering must leave the home available")
	}

	meteringErr = nil
	if recovered := get(h, "/status", "alice", "pw"); recovered.Code != http.StatusOK || !strings.Contains(recovered.Body.String(), "plant-a") {
		t.Fatalf("recovered metering status=%d", recovered.Code)
	}
	data = `{"tenant_id":"tenant-b","assets":[{"asset_id":"other-tenant-secret-asset"}]}`
	if response := get(h, "/", "alice", "pw"); response.Code != http.StatusOK || strings.Contains(response.Body.String(), "other-tenant-secret-asset") {
		t.Fatal("home must retain access without returning another tenant's asset")
	}
}

func TestPublicStatusFreshness(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name                    string
		checkedAge, meteringAge time.Duration
		wantService, wantData   string
	}{
		{"fresh", time.Minute, 2 * time.Minute, "available", "fresh"},
		{"boundary", publicSnapshotMaxAge, publicSnapshotMaxAge, "available", "fresh"},
		{"old snapshot", 10 * time.Minute, 11 * time.Minute, "checking", "checking"},
		{"fresh check but old metering", time.Minute, 10 * time.Minute, "available", "stale"},
		{"clock skew allowed", -30 * time.Second, -30 * time.Second, "available", "fresh"},
		{"future snapshot", -time.Minute, time.Minute, "checking", "checking"},
		{"future metering", time.Minute, -time.Minute, "available", "checking"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checked, meter := now.Add(-tc.checkedAge), now.Add(-tc.meteringAge)
			var s publicStatus
			s.Service.State, s.Data.State = "available", "fresh"
			s.LastCheckedAt, s.Data.AsOf = &checked, &meter
			s.applyFreshness(now)
			if s.Service.State != tc.wantService || s.Data.State != tc.wantData {
				t.Fatalf("status=%s/%s want=%s/%s", s.Service.State, s.Data.State, tc.wantService, tc.wantData)
			}
			if tc.wantData == "checking" && s.Data.AsOf != nil {
				t.Fatal("unverified meter timestamp retained")
			}
		})
	}
}

func TestHistoryReadsTenantMinutesAndSkipsGaps(t *testing.T) {
	now := time.Date(2026, 12, 21, 6, 0, 30, 0, time.UTC)
	var mu sync.Mutex
	var keys []string
	h := portal{
		users:        map[string]account{"alice": {Tenant: "tenant-a", Password: "pw"}},
		statusPrefix: "portal/",
		now:          func() time.Time { return now },
		read: func(ctx context.Context, _, key string) ([]byte, error) {
			if _, ok := ctx.Deadline(); !ok {
				t.Fatal("history reads must have a deadline")
			}
			mu.Lock()
			keys = append(keys, key)
			mu.Unlock()
			switch key {
			case "portal/tenant-a/1m/202612210555.json":
				return []byte(`{"tenant_id":"tenant-a","minute":"2026-12-21T05:54:00Z","assets":[{"asset_id":"old-minute","avg_kw":90}]}`), nil
			case "portal/tenant-a/1m/202612210556.json":
				return []byte(`{"tenant_id":"tenant-a","assets":[{"asset_id":"no-minute","avg_kw":80}]}`), nil
			case "portal/tenant-a/1m/202612210557.json":
				return []byte(`{"tenant_id":"tenant-a","minute":"2026-12-21T14:57:00+09:00","assets":[{"asset_id":"plant-a","avg_kw":10},{"asset_id":"ess-c","avg_kw":-4}]}`), nil
			case "portal/tenant-a/1m/202612210558.json":
				return nil, errMissing
			case "portal/tenant-a/1m/202612210559.json":
				return []byte(`{"tenant_id":"tenant-b","assets":[{"asset_id":"other-tenant-asset","avg_kw":99}]}`), nil
			}
			return nil, fmt.Errorf("unexpected key %s", key)
		},
	}.handler()

	if response := get(h, "/history", "", ""); response.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated history: status=%d", response.Code)
	}
	for _, bad := range []string{"0", "61", "x"} {
		if response := get(h, "/history?minutes="+bad, "alice", "pw"); response.Code != http.StatusBadRequest {
			t.Errorf("minutes=%s: status=%d", bad, response.Code)
		}
	}
	response := get(h, "/history?minutes=5", "alice", "pw")
	if response.Code != http.StatusOK || strings.Contains(response.Body.String(), "other-tenant-asset") {
		t.Fatalf("history status=%d body=%s", response.Code, response.Body.String())
	}
	var got historyView
	if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Tenant != "tenant-a" || got.Missing != 4 || len(got.Points) != 1 {
		t.Fatalf("history=%+v", got)
	}
	if strings.Contains(response.Body.String(), `"assets"`) {
		t.Fatalf("history must not carry per-asset values: %s", response.Body.String())
	}
	if p := got.Points[0]; p.Minute != "2026-12-21T05:57:00Z" || p.TotalKW != 6 {
		t.Fatalf("point=%+v", p)
	}
	sort.Strings(keys)
	if strings.Join(keys, ",") != "portal/tenant-a/1m/202612210555.json,portal/tenant-a/1m/202612210556.json,portal/tenant-a/1m/202612210557.json,portal/tenant-a/1m/202612210558.json,portal/tenant-a/1m/202612210559.json" {
		t.Fatalf("keys=%v", keys)
	}
}

func TestHomeShowsTotalsAndTrend(t *testing.T) {
	h := portal{
		users:        map[string]account{"alice": {Tenant: "tenant-a", Password: "pw"}},
		statusPrefix: "portal/",
		read: func(context.Context, string, string) ([]byte, error) {
			return []byte(`{"tenant_id":"tenant-a","minute":"2026-12-21T05:59:00Z","assets":[{"asset_id":"plant-a","avg_kw":412,"count":60},{"asset_id":"ess-c","avg_kw":-120,"count":60}]}`), nil
		},
	}.handler()
	home := get(h, "/", "alice", "pw")
	for _, want := range []string{"292.0 kW", "2곳", "120건", `id="trend"`, `href="#plants"`, "발전소 상태", "15:00 KST", "순평균 출력", "ESS 충전 시 차감"} {
		if home.Code != http.StatusOK || !strings.Contains(home.Body.String(), want) {
			t.Fatalf("home status=%d missing %q", home.Code, want)
		}
	}
}

func TestHistoryCachesPublishedMinutesAndRetriesPending(t *testing.T) {
	now := time.Date(2026, 12, 21, 6, 0, 5, 0, time.UTC)
	var mu sync.Mutex
	reads := make(map[string]int)
	published := false
	ab := map[string]account{"alice": {Tenant: "tenant-a", Password: "pw"}, "ben": {Tenant: "tenant-b", Password: "pw"}}
	h := portal{
		users: ab,
		now:   func() time.Time { return now },
		read: func(_ context.Context, _, key string) ([]byte, error) {
			mu.Lock()
			defer mu.Unlock()
			reads[key]++
			if key == "tenant-a/1m/202612210559.json" && !published {
				return nil, errMissing
			}
			tenant, path, _ := strings.Cut(key, "/1m/")
			minute, err := time.Parse("200601021504.json", path)
			if err != nil {
				return nil, err
			}
			return json.Marshal(map[string]string{"tenant_id": tenant, "minute": minute.Format(time.RFC3339)})
		},
	}.handler()
	check := func(user string, points int) {
		t.Helper()
		r := get(h, "/history?minutes=2", user, "pw")
		var got historyView
		if err := json.Unmarshal(r.Body.Bytes(), &got); err != nil || r.Code != 200 ||
			got.Tenant != ab[user].Tenant || got.Missing != 0 || len(got.Points) != points {
			t.Fatalf("user=%s history=%s status=%d err=%v", user, r.Body.String(), r.Code, err)
		}
	}
	check("alice", 1)
	published = true
	check("alice", 2)
	check("ben", 2)
	if reads["tenant-a/1m/202612210558.json"] != 1 || reads["tenant-a/1m/202612210559.json"] != 2 ||
		reads["tenant-b/1m/202612210558.json"] != 1 {
		t.Fatalf("unexpected upstream reads: %v", reads)
	}
	cache := &minuteCache{limit: 1, entries: make(map[string]cachedMinute)}
	cache.put("key", now, &historyPoint{})
	if cache.get("key", now.Add(historyCacheTTL)) != nil {
		t.Fatal("expired aggregate was reused")
	}
}

func TestHistoryCacheOutlivesPollingForManyTenants(t *testing.T) {
	now := time.Date(2026, 12, 21, 6, 0, 5, 0, time.UTC)
	var mu sync.Mutex
	reads := make(map[string]int)
	users := make(map[string]account)
	for i := range 80 {
		users[fmt.Sprintf("user-%d", i)] = account{Tenant: fmt.Sprintf("tenant-%d", i), Password: "pw"}
	}
	h := portal{
		users: users,
		now:   func() time.Time { return now },
		read: func(_ context.Context, _, key string) ([]byte, error) {
			mu.Lock()
			defer mu.Unlock()
			reads[key]++
			tenant, path, _ := strings.Cut(key, "/1m/")
			minute, err := time.Parse("200601021504.json", path)
			if err != nil {
				return nil, err
			}
			return json.Marshal(map[string]string{"tenant_id": tenant, "minute": minute.Format(time.RFC3339)})
		},
	}.handler()
	fetchAll := func() {
		for user := range users {
			if r := get(h, "/history?minutes=60", user, "pw"); r.Code != http.StatusOK {
				t.Fatalf("history status=%d", r.Code)
			}
		}
	}
	fetchAll()
	now = now.Add(35 * time.Minute)
	fetchAll()
	for key, count := range reads {
		if count != 1 {
			t.Fatalf("published minute %s read %d times", key, count)
		}
	}
}

func TestPortalPollingStopsInHiddenTabs(t *testing.T) {
	var body bytes.Buffer
	if err := page.Execute(&body, statusView{StatusCard: true, RefreshMetering: true}); err != nil {
		t.Fatal(err)
	}
	html := body.String()
	if !strings.Contains(html, "document.hidden") || !strings.Contains(html, "visibilitychange") {
		t.Fatal("polling does not wait for a visible tab")
	}
	for _, unguarded := range []string{"setTimeout(load,", "setTimeout(refreshMetering,", "setTimeout(refresh,"} {
		if strings.Contains(html, unguarded) {
			t.Fatalf("unguarded polling timer %q", unguarded)
		}
	}
}

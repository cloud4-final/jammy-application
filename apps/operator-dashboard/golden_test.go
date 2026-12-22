package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const apiGoldenDir = "testdata/api_golden"

var (
	maskedTimestamp = regexp.MustCompile(`"(window_start|window_end)":"([^"]*)"`)
	utcTimestamp    = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{6})?Z$`)
)

type goldenCase struct {
	name, path string
	status     int
}

func useKST(t *testing.T) {
	t.Helper()
	previous := time.Local
	time.Local = time.FixedZone("KST", 9*3600)
	t.Cleanup(func() { time.Local = previous })
}

func decodeExact(t *testing.T, data []byte) any {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		t.Fatalf("invalid JSON %s: %v", data, err)
	}
	return value
}

func maskIncidentWindows(t *testing.T, body string) string {
	t.Helper()
	return maskedTimestamp.ReplaceAllStringFunc(body, func(match string) string {
		parts := maskedTimestamp.FindStringSubmatch(match)
		if !utcTimestamp.MatchString(parts[2]) {
			t.Fatalf("%s is not a UTC timestamp", parts[2])
		}
		return `"` + parts[1] + `":"<timestamp>"`
	})
}

func checkGolden(t *testing.T, h http.Handler, cases []goldenCase) {
	t.Helper()
	update := os.Getenv("UPDATE_GOLDEN") != ""
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := get(h, tc.path)
			assertStatus(t, w, tc.status)
			body := maskIncidentWindows(t, w.Body.String())
			file := filepath.Join(apiGoldenDir, tc.name+".json")
			if update {
				if err := os.MkdirAll(apiGoldenDir, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(file, []byte(body), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			want, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(decodeExact(t, []byte(body)), decodeExact(t, want)) {
				t.Fatalf("decoded response differs from %s:\n got %s\nwant %s", file, body, want)
			}
			if body != string(want) {
				t.Fatalf("response bytes differ from %s:\n got %s\nwant %s", file, body, want)
			}
		})
	}
}

func seedGolden(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	long := "round/" + strings.Repeat("long-id-", 25)
	execSQL(t, pool, `
		INSERT INTO jammy.assets VALUES
		    ('plant-a', 'tenant-1', 'solar', 50),
		    ('plant-b', 'tenant-1', 'solar', 12.5),
		    ('plant-zero', 'tenant-2', 'solar', 0),
		    ('plant-idle', 'tenant-2', 'solar', 1234.567),
		    ('wind-x', 'tenant-2', 'synth-small', 5);
		INSERT INTO jammy.latest_state (routing_key, profile, primary_value, event_time) VALUES
		    ('plant-a', 'solar', 12.3456, now() - interval '10 seconds'),
		    ('plant-b', 'solar', 3, now() - interval '10 seconds'),
		    ('plant-zero', 'solar', -5, now() - interval '10 seconds'),
		    ('plant-idle', 'solar', 7, now() - interval '3 hours');
		INSERT INTO jammy.curtailment_ranking
		    (asset_id, rank_order, cumulative_reduction_kw, last_curtailed_round_at, last_acked_at, abnormal, updated_at)
		VALUES
		    ('plant-a', 1, 5.5, '2026-12-01T09:00:00.123456Z', '2026-12-01T09:00:05Z', '{}', '2026-12-01T09:10:00Z'),
		    ('plant-b', NULL, 0, NULL, NULL, ARRAY['no_telemetry','drop'], '2026-12-01T09:10:00.5Z'),
		    ('plant-idle', 2, 1234.5678, NULL, NULL, '{}', '2026-12-01T09:10:00Z');`)
	execSQL(t, pool, `
		INSERT INTO jammy.instructions
		    (instruction_id, body, body_sha256, target_reduction_kw, valid_from, valid_until, status, source, allocation_mode, received_at)
		VALUES
		    ('round/one', '{}', 'hash', 20, '2026-12-01T09:00:00.123456Z', '2026-12-01T09:30:00Z', 'dispatched', 'https', 'ranking', '2026-12-01T08:59:00Z'),
		    ($1, '{}', 'hash', 0.0005, '2026-11-01T00:00:00Z', '2026-11-01T00:30:00.5Z', 'expired', 'https', 'proportional', '2026-10-31T23:59:59.999999Z'),
		    ('targeted', '{"routing_keys":["plant-a"]}', 'hash', 1, '2026-12-01T09:00:00Z', '2026-12-01T09:30:00Z', 'accepted', 'https', NULL, '2026-12-01T08:00:00Z')`, long)
	execSQL(t, pool, `INSERT INTO jammy.allocation_exclusions VALUES ('round/one', 'plant-b', ARRAY['drop','no_telemetry'])`)
	execSQL(t, pool, `
		INSERT INTO jammy.compliance (instruction_id, asset_id, expected_kw, observed_reduction_kw, verdict) VALUES
		    ('round/one', 'plant-a', 5, 2.5, 'not_met'),
		    ('round/one', 'plant-idle', 1.2345, 0, 'no_data')`)
	execSQL(t, pool, `
		INSERT INTO jammy.commands
		    (command_id, instruction_id, asset_id, reduction_kw, generation, epoch, status, sent_at, acked_at)
		VALUES
		    ('00000000-0000-4000-8000-000000000001', 'round/one', 'plant-a', 5, 1, 1, 'acked', '2026-12-01T09:00:01.5Z', '2026-12-01T09:00:02Z'),
		    ('00000000-0000-4000-8000-000000000002', 'round/one', 'plant-zero', 0, 1, 1, 'pending', NULL, NULL),
		    ('00000000-0000-4000-8000-000000000003', 'round/one', 'plant-idle', 1.2345, 1, 1, 'acked', '2026-12-01T09:00:01Z', '2026-12-01T09:00:03.000001Z'),
		    ('00000000-0000-4000-8000-000000000004', $1, 'plant-a', 1000000, 1, 1, 'timeout', '2026-11-01T00:00:01Z', NULL)`, long)
	execSQL(t, pool, `
		INSERT INTO jammy.incidents (routing_key, profile, kind, window_start, window_end, details) VALUES
		    ('plant-a', 'solar', 'drop', date_trunc('second', now()) - interval '3 minutes',
		     date_trunc('second', now()) - interval '2 minutes',
		     '{"kw":10.50,"big":12345678901234567890,"nested":{"none":null,"list":[]}}'),
		    ('plant-b', 'solar', 'over_capacity', now() - interval '2 minutes 0.25 seconds',
		     now() - interval '1 minute', '{}'),
		    ('wind-x', 'synth-small', 'drop', now() - interval '2 minutes', now() - interval '1 minute', '{}')`)
	execSQL(t, pool, `
		CREATE TABLE jammy.summary_1m_20261201 PARTITION OF jammy.summary_1m
		    FOR VALUES FROM ('2026-12-01T00:00:00Z') TO ('2026-12-02T00:00:00Z')`)
	execSQL(t, pool, `
		INSERT INTO jammy.summary_1m (profile, routing_key, minute, count, sum, min, max) VALUES
		    ('solar', 'plant-a', '2026-12-01T08:59:00Z', 2, 21, 10, 11),
		    ('solar', 'plant-a', '2026-12-01T09:03:00Z', 3, 10, 3, 4),
		    ('solar', 'plant-a', '2026-12-01T09:10:00Z', 0, 0, 0, 0),
		    ('solar', 'plant-a', '2026-12-01T09:11:00Z', 7, 0, 0, 0)`)
}

func goldenCases() []goldenCase {
	long := "round%2F" + strings.Repeat("long-id-", 25)
	return []goldenCase{
		{"overview", "/api/overview", 200},
		{"ranking", "/api/ranking", 200},
		{"instructions", "/api/instructions", 200},
		{"instructions_limit_one", "/api/instructions?limit=1", 200},
		{"instruction_detail", "/api/instructions/round%2Fone", 200},
		{"instruction_detail_long_id", "/api/instructions/" + long, 200},
		{"instruction_detail_without_commands", "/api/instructions/targeted", 200},
		{"anomalies", "/api/anomalies", 200},
		{"anomalies_narrow_window", "/api/anomalies?minutes=1", 200},
		{"plant_recent", "/api/plants/plant-a", 200},
		{"plant_without_ranking", "/api/plants/plant-zero", 200},
		{"plant_stale_state", "/api/plants/plant-idle", 200},
		{"plant_selected_measured", "/api/plants/plant-a?instruction_id=round%2Fone", 200},
		{"plant_selected_unmeasured", "/api/plants/plant-b?instruction_id=round%2Fone", 200},
		{"plant_selected_pending", "/api/plants/plant-zero?instruction_id=round%2Fone", 200},
		{"plant_selected_no_data", "/api/plants/plant-idle?instruction_id=round%2Fone", 200},
		{"plant_selected_targeted", "/api/plants/plant-a?instruction_id=targeted", 200},
		{"plant_selected_not_targeted", "/api/plants/plant-b?instruction_id=targeted", 200},
		{"plant_selected_long_id", "/api/plants/plant-a?instruction_id=" + long, 200},
		{"instruction_unknown", "/api/instructions/unknown", 404},
		{"plant_unknown", "/api/plants/unknown", 404},
		{"plant_other_profile", "/api/plants/wind-x", 404},
		{"plant_unknown_instruction", "/api/plants/plant-a?instruction_id=unknown", 404},
	}
}

func emptyGoldenCases() []goldenCase {
	return []goldenCase{
		{"empty_overview", "/api/overview", 200},
		{"empty_ranking", "/api/ranking", 200},
		{"empty_instructions", "/api/instructions", 200},
		{"empty_anomalies", "/api/anomalies", 200},
		{"empty_instruction_detail", "/api/instructions/round%2Fone", 404},
		{"empty_plant", "/api/plants/plant-a", 404},
	}
}

func TestDecodedResponseParity(t *testing.T) {
	useKST(t)
	container := startPostgres(t, postgresImage)
	dsn := "postgres://postgres:test@" + published(t, container) + "/postgres?sslmode=disable"
	writable := testDatabase(t, dsn)
	pool := testDashboardPool(t, dsn)
	h := newApp(pool, testSettings(), nil)
	h.(*app).cache.ttl = 0

	t.Run("empty database", func(t *testing.T) {
		checkGolden(t, h, emptyGoldenCases())
	})
	seedGolden(t, writable)
	t.Run("seeded database", func(t *testing.T) {
		checkGolden(t, h, goldenCases())
	})
}

func TestRoutingUnchanged(t *testing.T) {
	container := startPostgres(t, postgresImage)
	dsn := "postgres://postgres:test@" + published(t, container) + "/postgres?sslmode=disable"
	writable := testDatabase(t, dsn)
	execSQL(t, writable, `
		INSERT INTO jammy.assets VALUES ('plant-a', 'tenant-1', 'solar', 50);
		INSERT INTO jammy.instructions
		    (instruction_id, body, body_sha256, target_reduction_kw, valid_from, valid_until, status, source, received_at)
		VALUES ('round/one', '{}', 'hash', 20, '2026-12-01T09:00:00Z', '2026-12-01T09:30:00Z', 'expired', 'https', '2026-12-01T08:59:00Z')`)
	h := newApp(testDashboardPool(t, dsn), testSettings(), nil)

	for _, tc := range []struct {
		name, method, path string
		status             int
		location, allow    string
	}{
		{"overview slash", "GET", "/api/overview/", 307, "http://example.com/api/overview", ""},
		{"ranking slash", "GET", "/api/ranking/", 307, "http://example.com/api/ranking", ""},
		{"anomalies slash with query", "GET", "/api/anomalies/?minutes=5", 307, "http://example.com/api/anomalies?minutes=5", ""},
		{"instructions double slash", "GET", "/api/instructions//", 404, "", ""},
		{"instructions slash", "GET", "/api/instructions/", 404, "", ""},
		{"unrouted slash", "GET", "/nope/", 404, "", ""},
		{"root head", "HEAD", "/", 405, "", "GET"},
		{"static get", "GET", "/static/app.js", 200, "", ""},
		{"static head", "HEAD", "/static/app.js", 200, "", ""},
		{"static post", "POST", "/static/app.js", 405, "", ""},
		{"static delete", "DELETE", "/static/app.js", 405, "", ""},
		{"overview head", "HEAD", "/api/overview", 405, "", "GET"},
		{"overview post", "POST", "/api/overview", 405, "", "GET"},
		{"instructions put", "PUT", "/api/instructions", 405, "", "GET"},
		{"instruction detail post", "POST", "/api/instructions/round%2Fone", 405, "", "GET"},
		{"plant delete", "DELETE", "/api/plants/plant-a", 405, "", "GET"},
		{"instruction id with slash", "GET", "/api/instructions/round/one", 200, "", ""},
		{"instruction id escaped slash", "GET", "/api/instructions/round%2Fone", 200, "", ""},
		{"instruction id dot dot", "GET", "/api/instructions/..", 404, "", ""},
		{"instruction id dot dot slash", "GET", "/api/instructions/../round/one", 404, "", ""},
		{"instruction id single dot", "GET", "/api/instructions/.", 404, "", ""},
		{"instruction id NUL", "GET", "/api/instructions/round%00one", 404, "", ""},
		{"plant empty id", "GET", "/api/plants/", 404, "", ""},
		{"plant id dot dot", "GET", "/api/plants/..", 404, "", ""},
		{"plant id with slash", "GET", "/api/plants/plant-a/", 404, "", ""},
		{"plant known", "GET", "/api/plants/plant-a", 200, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := request(h, tc.method, tc.path, strings.NewReader(""), "operator", "password")
			assertStatus(t, w, tc.status)
			checkEqual(t, w.Header().Get("Location"), tc.location)
			checkEqual(t, w.Header().Get("Allow"), tc.allow)
		})
	}
}

func TestInfinityTimestampsKeepNumericJSON(t *testing.T) {
	container := startPostgres(t, postgresImage)
	dsn := "postgres://postgres:test@" + published(t, container) + "/postgres?sslmode=disable"
	writable := testDatabase(t, dsn)
	execSQL(t, writable, `
		INSERT INTO jammy.assets VALUES ('plant-a', 'tenant-1', 'solar', 50);
		INSERT INTO jammy.incidents (routing_key, profile, kind, window_start, window_end, details)
		VALUES ('plant-a', 'solar', 'drop', '-infinity', 'infinity', '{}');
		INSERT INTO jammy.instructions
		    (instruction_id, body, body_sha256, target_reduction_kw, valid_from, valid_until, status, source, received_at)
		VALUES ('open', '{}', 'hash', 1, '2026-12-01T09:00:00Z', 'infinity', 'dispatched', 'https', '2026-12-01T08:00:00Z')`)
	h := newApp(testDashboardPool(t, dsn), testSettings(), nil)

	anomalies := objects(t, h, "/api/anomalies?minutes=1440")
	checkEqual(t, len(anomalies), 1)
	assertFields(t, anomalies[0], jsonObject{"window_start": -1.0, "window_end": 1.0})
	assertFields(t, objects(t, h, "/api/instructions")[0], jsonObject{"valid_until": 1.0})
	assertStatus(t, get(h, "/api/plants/plant-a?instruction_id=open"), 200)
}

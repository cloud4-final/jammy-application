package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type jsonObject = map[string]any

func TestSQLTypesKeepPythonJSONPresentation(t *testing.T) {
	for input, want := range map[string]string{
		"1.2345": "1.234", "1.2355": "1.236", "-0.0005": "-0.000", "-0.0006": "-0.001",
		"99999999999999999.9999": "100000000000000000.000",
	} {
		var n pgtype.Numeric
		if err := n.Scan(input); err != nil {
			t.Fatal(err)
		}
		checkEqual(t, formatDecimal(n), want)
	}
}

func TestNullDecimalMarshalsAsNull(t *testing.T) {
	var null pgtype.Numeric
	if err := null.Scan(nil); err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]decimal{"zero value": {}, "scanned NULL": {null}} {
		data, err := json.Marshal(value)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		checkEqual(t, string(data), "null")
	}
	var nan pgtype.Numeric
	if err := nan.Scan("NaN"); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(decimal{nan})
	if err != nil {
		t.Fatal(err)
	}
	checkEqual(t, string(data), `"NaN"`)
}

func TestTimestampKeepsPythonJSONPresentation(t *testing.T) {
	kst := time.FixedZone("KST", 9*3600)
	for want, value := range map[string]time.Time{
		`"2026-12-07T23:00:00.100000Z"`: time.Date(2026, 12, 8, 8, 0, 0, 100_000_000, kst),
		`"2026-12-07T23:00:00Z"`:        time.Date(2026, 12, 8, 8, 0, 0, 0, kst),
	} {
		data, err := json.Marshal(timestamp{pgtype.Timestamptz{Time: value, Valid: true}})
		if err != nil {
			t.Fatal(err)
		}
		checkEqual(t, string(data), want)
	}
}

func TestQueryParity(t *testing.T) {
	container := startPostgres(t, postgresImage)
	dsn := "postgres://postgres:test@" + published(t, container) + "/postgres?sslmode=disable"
	writable := testDatabase(t, dsn)
	now := time.Now().UTC().Truncate(time.Minute)
	start, end := now.Add(-45*time.Minute+30*time.Second), now.Add(-30*time.Minute)
	seedDashboard(t, writable, now, start, end)
	pool := testDashboardPool(t, dsn)
	h := newApp(pool, testSettings(), nil)

	t.Run("overview ranking anomalies", func(t *testing.T) {
		overview := object(t, h, "/api/overview")
		want := jsonObject{
			"total_power_kw": "18.500", "plant_count": 10.0, "normal_count": 1.0, "abnormal_count": 1.0,
			"abnormal_counts": jsonObject{"no_telemetry": 1.0, "over_capacity": 0.0, "drop": 1.0, "command_failed": 0.0},
			"instruction_counts": jsonObject{
				"accepted": 0.0, "dispatching": 0.0, "dispatched": 1.0, "partially_dispatched": 0.0, "expired": 0.0,
			},
		}
		checkEqual(t, overview, want)
		ranks := objects(t, h, "/api/ranking")
		checkEqual(t, len(ranks), 2)
		assertFields(t, ranks[0], jsonObject{
			"asset_id": "met", "rank_order": 1.0, "current_power_kw": "12.250", "abnormal": []any{},
		})
		assertFields(t, ranks[1], jsonObject{
			"asset_id": "excluded", "rank_order": nil, "current_power_kw": "0.000",
			"abnormal": []any{"no_telemetry", "drop"},
		})
		anomalies := objects(t, h, "/api/anomalies")
		checkEqual(t, len(anomalies), 1)
		assertFields(t, anomalies[0], jsonObject{"routing_key": "excluded", "kind": "drop", "details": jsonObject{"kw": 10.0}})
	})

	t.Run("instructions and detail", func(t *testing.T) {
		list := objects(t, h, "/api/instructions?limit=2")
		checkEqual(t, len(list), 2)
		assertFields(t, list[0], jsonObject{
			"instruction_id": "round/one", "dispatched_kw": "20.000", "observed_reduction_kw": "7.500",
		})
		assertFields(t, list[1], jsonObject{"dispatched_kw": "0.000", "observed_reduction_kw": nil})
		detail := object(t, h, "/api/instructions/round%2Fone")
		var met jsonObject
		for _, item := range detail["commands"].([]any) {
			command := item.(jsonObject)
			if command["asset_id"] == "met" {
				met = command
			}
		}
		assertFields(t, met, jsonObject{
			"expected_kw": "5.000", "observed_reduction_kw": "5.000", "verdict": "met", "acked_at": start.Format(time.RFC3339),
		})
		checkEqual(t, detail["allocation_exclusions"], []any{jsonObject{"asset_id": "excluded", "reasons": []any{"drop"}}})
	})

	t.Run("plant reasons and windows", func(t *testing.T) {
		for asset, code := range map[string]string{
			"excluded": "excluded", "pending": "pending", "stale_epoch": "stale_epoch", "timeout": "timeout",
			"error": "error", "not_met": "not_met", "no_data": "no_data", "awaiting_compliance": "awaiting_compliance",
			"met": "met", "no_command": "not_reached",
		} {
			reason := jsonObject{"code": code}
			if asset == "excluded" {
				reason["reasons"] = []any{"drop"}
			}
			checkEqual(t, plantFor(t, h, asset, "round/one")["reason"], reason)
		}
		checkEqual(t, plantFor(t, h, "met", "old")["reason"], jsonObject{"code": "no_allocation"})
		recent := object(t, h, "/api/plants/met")
		selected := plantFor(t, h, "met", "round/one")
		checkEqual(t, len(recent["series"].([]any)), 4)
		series := selected["series"].([]any)
		checkEqual(t, len(series), 2)
		checkEqual(t, series[0].(jsonObject)["power_kw"], "10.500")
		assertFields(t, selected["measurement"].(jsonObject), jsonObject{
			"baseline_at": now.Add(-46 * time.Minute).Format(time.RFC3339),
			"observed_at": now.Add(-42 * time.Minute).Format(time.RFC3339), "observed_power_kw": "10.500",
		})
		checkEqual(t, selected["commands"].([]any)[0].(jsonObject)["instruction_id"], "round/one")
	})

	t.Run("grace on minute boundary", func(t *testing.T) {
		cfg := testSettings()
		cfg.graceSeconds = 150
		h := newApp(pool, cfg, nil)
		measurement := plantFor(t, h, "met", "round/one")["measurement"].(jsonObject)
		assertFields(t, measurement, jsonObject{
			"observed_at": now.Add(-42 * time.Minute).Format(time.RFC3339), "observed_power_kw": "10.500",
		})
	})

	t.Run("read-only pool and snapshots", func(t *testing.T) {
		ctx := t.Context()
		var mode string
		if err := pool.QueryRow(ctx, "SHOW default_transaction_read_only").Scan(&mode); err != nil || mode != "on" {
			t.Fatalf("default_transaction_read_only = %q: %v", mode, err)
		}
		_, err := readSnapshot(ctx, pool, func(tx pgx.Tx) (any, error) {
			_, err := tx.Exec(ctx, "DELETE FROM jammy.assets")
			return nil, err
		})
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "25006" {
			t.Fatalf("expected read-only transaction error, got %v", err)
		}
		_, err = readSnapshot(ctx, pool, func(tx pgx.Tx) (any, error) {
			return nil, tx.QueryRow(ctx, "SHOW transaction_isolation").Scan(&mode)
		})
		if err != nil || mode != "repeatable read" {
			t.Fatalf("transaction_isolation = %q: %v", mode, err)
		}
	})

	t.Run("invalid query and unknown resources", func(t *testing.T) {
		for _, path := range []string{"/api/instructions?limit=0", "/api/instructions?limit=201",
			"/api/anomalies?minutes=0", "/api/anomalies?minutes=1441"} {
			assertStatus(t, get(h, path), 422)
		}
		for _, path := range []string{"/api/instructions/unknown", "/api/instructions/round%00one",
			"/api/plants/unknown", "/api/plants/met?instruction_id=unknown", "/api/plants/met?instruction_id=round%00one"} {
			checkEqual(t, decodeResponse[jsonObject](t, get(h, path), 404), jsonObject{
				"type": "https://jammy.dev/problems/not_found", "title": "Resource not found", "status": float64(404),
				"detail": "Resource not found",
			})
		}
		checkEqual(t, len(objects(t, h, "/api/instructions?limit=201&limit=1.0")), 1)
		parsing := decodeResponse[jsonObject](t, get(h, "/api/anomalies?minutes="), 422)
		checkEqual(t, parsing, jsonObject{
			"type": "https://jammy.dev/problems/validation_error", "title": "Request validation failed",
			"status": float64(422),
			"detail": []any{jsonObject{
				"type": "int_parsing", "loc": []any{"query", "minutes"}, "input": "",
				"msg": "Input should be a valid integer, unable to parse string as an integer",
			}},
		})
	})

	for _, tc := range []struct {
		id, status string
		mode       any
		want       string
	}{
		{"targeted", "expired", "ranking", "not_reached"},
		{"waiting", "accepted", nil, "awaiting_allocation"},
	} {
		t.Run(tc.id+" routing keys", func(t *testing.T) {
			execSQL(t, writable, `
				INSERT INTO jammy.instructions
				   (instruction_id, body, body_sha256, target_reduction_kw, valid_from,
				    valid_until, status, source, allocation_mode, received_at)
				VALUES ($1, $2, 'hash', 1, $3, $4, $5, 'https', $6, $7)`,
				tc.id, []byte(`{"routing_keys":["met"]}`), start, end, tc.status, tc.mode, now.Add(-72*time.Hour))
			checkEqual(t, plantFor(t, h, "no_command", tc.id)["reason"], jsonObject{"code": "not_targeted"})
			checkEqual(t, plantFor(t, h, "met", tc.id)["reason"], jsonObject{"code": tc.want})
		})
	}
}

func TestCurrentOutputAtFreshnessBoundary(t *testing.T) {
	container := startPostgres(t, postgresImage)
	dsn := "postgres://postgres:test@" + published(t, container) + "/postgres?sslmode=disable"
	pool := testDatabase(t, dsn)
	execSQL(t, pool, `
		INSERT INTO jammy.assets (asset_id, tenant_id, profile, capacity_kw)
		VALUES ('boundary', 'tenant', 'solar', 50)`)

	for _, boundary := range []struct {
		maxAge       string
		fresh, stale float64
	}{{"900s", 899, 901}, {"120s", 119, 121}} {
		t.Run(boundary.maxAge, func(t *testing.T) {
			setDashboardEnv(t)
			t.Setenv("ALLOCATION_STATE_MAX_AGE", boundary.maxAge)
			t.Setenv("ALLOCATION_STATE_MAX_AGE_FILE", "")
			cfg, err := loadSettings()
			if err != nil {
				t.Fatal(err)
			}

			ctx := t.Context()
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(ctx) }()

			for _, tc := range []struct {
				age  float64
				want string
			}{{boundary.fresh, "12.250"}, {boundary.stale, "0.000"}} {
				_, err := tx.Exec(ctx, `
					INSERT INTO jammy.latest_state (routing_key, profile, primary_value, event_time)
					VALUES ('boundary', 'solar', 12.25, now() - make_interval(secs => $1))
					ON CONFLICT (routing_key) DO UPDATE SET event_time = EXCLUDED.event_time`, tc.age)
				if err != nil {
					t.Fatal(err)
				}
				var result Overview
				if err := tx.QueryRow(ctx, overviewSQL, float64(cfg.stateMaxAge)).Scan(&result.TotalPowerKW, &result.PlantCount, &result.BasisAsOf); err != nil {
					t.Fatal(err)
				}
				if got := formatDecimal(result.TotalPowerKW.Numeric); got != tc.want {
					t.Errorf("reading age %.0fs: got %s kW, want %s kW", tc.age, got, tc.want)
				}
			}
		})
	}
}

func checkEqual(t *testing.T, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
}

func assertFields(t *testing.T, got, expected jsonObject) {
	t.Helper()
	for field, want := range expected {
		value, exists := got[field]
		if !exists || !reflect.DeepEqual(value, want) {
			t.Fatalf("%s: got %#v (present=%t), want %#v", field, value, exists, want)
		}
	}
}

func object(t *testing.T, h http.Handler, path string) jsonObject {
	t.Helper()
	return decodeResponse[jsonObject](t, get(h, path), 200)
}

func objects(t *testing.T, h http.Handler, path string) []jsonObject {
	t.Helper()
	return decodeResponse[[]jsonObject](t, get(h, path), 200)
}

func plantFor(t *testing.T, h http.Handler, asset, instruction string) jsonObject {
	t.Helper()
	return object(t, h, "/api/plants/"+asset+"?instruction_id="+url.QueryEscape(instruction))
}

func execSQL(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(t.Context(), sql, args...); err != nil {
		t.Fatalf("%s: %v", strings.TrimSpace(sql), err)
	}
}

func seedDashboard(t *testing.T, pool *pgxpool.Pool, now, start, end time.Time) {
	t.Helper()
	execSQL(t, pool, `
		INSERT INTO jammy.assets
		SELECT asset, 'tenant', 'solar', 50 FROM unnest(ARRAY[
		    'excluded','pending','stale_epoch','timeout','error','not_met','no_data','awaiting_compliance','met','no_command'
		]) AS asset;
		INSERT INTO jammy.latest_state (routing_key, profile, primary_value, event_time) VALUES
		    ('met', 'solar', 12.25, now() - interval '10 seconds'),
		    ('no_data', 'solar', 4.25, now() - interval '10 seconds'),
		    ('excluded', 'solar', 30, now() - interval '100 seconds'),
		    ('noise', 'synth-small', 99, now() - interval '10 seconds'),
		    ('pending', 'solar', 2, now() + interval '60 seconds'),
		    ('timeout', 'solar', 100, now() + interval '600 seconds'),
		    ('unregistered', 'solar', 77, now() - interval '10 seconds');
		INSERT INTO jammy.curtailment_ranking
		    (asset_id, rank_order, cumulative_reduction_kw, abnormal)
		VALUES ('excluded', NULL, 0, ARRAY['no_telemetry','drop']), ('met', 1, 5, '{}');`)
	execSQL(t, pool, `
		INSERT INTO jammy.instructions
		    (instruction_id, body, body_sha256, target_reduction_kw, valid_from, valid_until, status, source, allocation_mode, received_at)
		VALUES ('round/one', '{}', 'hash', 20, $1, $2, 'dispatched', 'https', 'ranking', $3),
		       ('old', '{}', 'hash', 20, $1, $2, 'expired', 'https', NULL, $4)`,
		start, end, now, now.Add(-48*time.Hour))
	execSQL(t, pool, `
		INSERT INTO jammy.allocation_exclusions VALUES ('round/one', 'excluded', ARRAY['drop']);
		INSERT INTO jammy.compliance (instruction_id, asset_id, expected_kw, observed_reduction_kw, verdict)
		VALUES ('round/one', 'met', 5, 5, 'met'),
		       ('round/one', 'not_met', 5, 2.5, 'not_met'),
		       ('round/one', 'no_data', 5, 0, 'no_data');
		INSERT INTO jammy.incidents (routing_key, profile, kind, window_start, window_end, details)
		VALUES ('excluded', 'solar', 'drop', now() - interval '2 minutes', now() - interval '1 minute', '{"kw":10}');`)
	execSQL(t, pool, `
		INSERT INTO jammy.commands
		   (command_id, instruction_id, asset_id, reduction_kw, generation, epoch, status, sent_at, acked_at)
		SELECT gen_random_uuid(), 'round/one', asset, 5, 1, 1, status, $1::timestamptz,
		       CASE WHEN status = 'acked' THEN $1 END
		FROM (VALUES ('pending','pending'), ('stale_epoch','stale_epoch'), ('timeout','timeout'), ('error','error'),
		             ('not_met','acked'), ('no_data','acked'), ('awaiting_compliance','acked'), ('met','acked')) c(asset,status)`, start)
	execSQL(t, pool, `
		INSERT INTO jammy.summary_1m (profile, routing_key, minute, count, sum, min, max)
		SELECT 'solar', 'met', $1::timestamptz - make_interval(mins => minutes), 2, 21, 10, 11
		FROM unnest(ARRAY[57,46,42,10]) AS minutes`, now)
}

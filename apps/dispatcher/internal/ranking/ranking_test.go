package ranking

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func testConfig() Config {
	return Config{Mode: ModeRanking, AbnormalLookback: 900 * time.Second, StateMaxAge: 120 * time.Second}
}

func inTx(t *testing.T, pool *pgxpool.Pool, fn func(pgx.Tx) error) {
	t.Helper()
	if err := pgx.BeginFunc(context.Background(), pool, fn); err != nil {
		t.Fatal(err)
	}
}

func refresh(t *testing.T, pool *pgxpool.Pool, cfg Config) []Row {
	t.Helper()
	var rows []Row
	inTx(t, pool, func(tx pgx.Tx) (err error) {
		rows, err = New(cfg).Refresh(context.Background(), tx, 1, 0)
		return err
	})
	return rows
}

func addAssets(t *testing.T, pool *pgxpool.Pool, assets ...string) {
	t.Helper()
	for _, asset := range assets {
		mustExec(t, pool, "INSERT INTO jammy.assets VALUES ($1, 'tenant-a', 'solar', 100)", asset)
		mustExec(t, pool, "INSERT INTO jammy.latest_state VALUES ($1, 'solar', 40, now(), now())", asset)
	}
}

// test_ranking.py::test_ranking_schema_constraints
func TestRankingSchemaConstraints(t *testing.T) {
	pool := newDB(t)
	for _, sql := range []string{
		`INSERT INTO jammy.instructions
            (instruction_id, body, body_sha256, target_reduction_kw,
             valid_from, valid_until, status, source, allocation_mode)
         VALUES ('bad-mode', '', '', 1, now(), now(), 'accepted', 'https', 'other')`,
		`INSERT INTO jammy.curtailment_ranking (asset_id, rank_order, abnormal)
         VALUES ('bad-rank', 1, ARRAY['no_telemetry'])`,
	} {
		_, err := pool.Exec(context.Background(), sql)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23514" {
			t.Fatalf("want check violation, got %v", err)
		}
	}
}

// test_ranking.py::test_ranks_by_first_ack_per_round_then_id_total_and_asset
func TestRanksByFirstAckPerRoundThenIDTotalAndAsset(t *testing.T) {
	pool := newDB(t)
	addAssets(t, pool, "A", "a", "b", "c", "d", "e", "f", "g")
	mustExec(t, pool, `
        INSERT INTO jammy.instructions
            (instruction_id, body, body_sha256, target_reduction_kw,
             valid_from, valid_until, status, source, received_at)
        SELECT round, '', '', 50, now() - interval '1 hour', now(), 'dispatched',
               'https', now() - received * interval '1 minute'
        FROM (VALUES ('round-a', 20), ('round-b', 30), ('round-z', 40))
             AS rounds(round, received);

        INSERT INTO jammy.commands
            (command_id, instruction_id, asset_id, reduction_kw, generation, epoch,
             status, sent_at, acked_at)
        SELECT gen_random_uuid(), round, asset, kw, 1, 0, status,
               now() - interval '1 hour', now() - ack * interval '1 minute'
        FROM (VALUES ('round-a', 'a', 20, 'acked', 10),
                     ('round-a', 'b', 10, 'acked', 8),
                     ('round-a', 'c', 10, 'acked', 9),
                     ('round-a', 'e', 60000000000, 'acked', 9),
                     ('round-b', 'd', 1, 'acked', 10),
                     ('round-z', 'e', 60000000000, 'acked', 5),
                     ('round-a', 'f', 50, 'timeout', NULL),
                     ('round-b', 'f', 50, 'error', NULL),
                     ('round-z', 'g', 50, 'stale_epoch', NULL))
             AS commands(round, asset, kw, status, ack)
    `)
	refresh(t, pool, testConfig())

	type stored struct {
		asset              string
		rank               int
		kw                 string
		roundAt, lastAcked *time.Time
	}
	rows, err := pool.Query(context.Background(), `
        SELECT asset_id, rank_order, trim_scale(cumulative_reduction_kw)::text,
               last_curtailed_round_at, last_acked_at
        FROM jammy.curtailment_ranking ORDER BY rank_order`)
	if err != nil {
		t.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (stored, error) {
		var s stored
		return s, row.Scan(&s.asset, &s.rank, &s.kw, &s.roundAt, &s.lastAcked)
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []struct{ asset, kw string }{
		{"A", "0"}, {"f", "0"}, {"g", "0"}, {"solar-1", "0"},
		{"b", "10"}, {"c", "10"}, {"a", "20"}, {"d", "1"}, {"e", "120000000000"},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d rows, want %d: %+v", len(got), len(want), got)
	}
	for i, w := range want {
		if got[i].asset != w.asset || got[i].rank != i+1 || got[i].kw != w.kw {
			t.Fatalf("row %d = %+v, want %s rank %d kw %s", i, got[i], w.asset, i+1, w.kw)
		}
	}
	for _, row := range got[:4] {
		if row.roundAt != nil || row.lastAcked != nil {
			t.Fatalf("unranked history for %s", row.asset)
		}
	}
	if !got[4].roundAt.Equal(*got[5].roundAt) || !got[5].roundAt.Equal(*got[6].roundAt) ||
		!got[6].roundAt.Equal(*got[7].roundAt) {
		t.Fatal("round timestamps differ")
	}
	if !got[4].roundAt.Before(*got[4].lastAcked) {
		t.Fatal("round should start before b's last ack")
	}
	if !got[8].roundAt.After(*got[7].roundAt) {
		t.Fatal("e should rank by its later round")
	}
}

// test_ranking.py::test_ranking_excludes_abnormal_solar_assets
func TestRankingExcludesAbnormalSolarAssets(t *testing.T) {
	pool := newDB(t)
	addAssets(t, pool, "missing", "stale", "future", "drop", "covered", "failed", "recovered")
	mustExec(t, pool, `
        DELETE FROM jammy.latest_state WHERE routing_key = 'missing';
        UPDATE jammy.latest_state SET event_time = now() - interval '121 seconds'
        WHERE routing_key = 'stale';
        UPDATE jammy.latest_state SET event_time = now() + interval '10 minutes'
        WHERE routing_key = 'future';
        UPDATE jammy.latest_state SET event_time = now() + interval '1 second'
        WHERE routing_key = 'solar-1';

        INSERT INTO jammy.assets VALUES ('synth', 'tenant-a', 'synth-small', 10);
        INSERT INTO jammy.incidents (routing_key, profile, kind, window_start, window_end, details)
        SELECT asset, profile, kind, now() - starts * interval '1 minute',
               now() - ends * interval '1 minute', '{}'
        FROM (VALUES ('missing', 'solar', 'over_capacity', 4, 3),
                     ('drop', 'solar', 'drop', 4, 3),
                     ('covered', 'solar', 'drop', 2, 1),
                     ('recovered', 'solar', 'over_capacity', 17, 16),
                     ('solar-1', 'synth-small', 'drop', 3, 2))
             AS incidents(asset, profile, kind, starts, ends);

        INSERT INTO jammy.instructions
            (instruction_id, body, body_sha256, target_reduction_kw,
             valid_from, valid_until, status, source)
        SELECT round, '', '', 25, now() - interval '20 minutes',
               now() + interval '1 minute', 'dispatched', 'https'
        FROM (VALUES ('earlier'), ('latest'), ('unsent')) AS rounds(round);

        INSERT INTO jammy.commands
            (command_id, instruction_id, asset_id, reduction_kw, generation, epoch,
             status, sent_at, acked_at)
        SELECT gen_random_uuid(), round, asset, 5, 1, 0, status,
               now() - sent * interval '1 minute',
               CASE WHEN status = 'acked' THEN now() - interval '2 minutes' END
        FROM (VALUES ('latest', 'drop', 'acked', 2),
                     ('latest', 'covered', 'acked', 3),
                     ('latest', 'failed', 'timeout', 3),
                     ('unsent', 'failed', 'pending', NULL),
                     ('latest', 'recovered', 'stale_epoch', 3),
                     ('earlier', 'recovered', 'error', 3),
                     ('latest', 'solar-1', 'error', 16))
             AS commands(round, asset, status, sent)
    `)
	refresh(t, pool, testConfig())

	rows, err := pool.Query(context.Background(),
		"SELECT asset_id, rank_order, abnormal FROM jammy.curtailment_ranking")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for rows.Next() {
		var asset string
		var rank *int
		var abnormal []string
		if err := rows.Scan(&asset, &rank, &abnormal); err != nil {
			t.Fatal(err)
		}
		got[asset] = describe(rank, abnormal)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"missing":   describe(nil, []string{"no_telemetry", "over_capacity"}),
		"stale":     describe(nil, []string{"no_telemetry"}),
		"future":    describe(nil, []string{"no_telemetry"}),
		"drop":      describe(nil, []string{"drop"}),
		"covered":   describe(ptr(3), []string{}),
		"failed":    describe(nil, []string{"command_failed"}),
		"recovered": describe(ptr(1), []string{}),
		"solar-1":   describe(ptr(2), []string{}),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v\nwant %v", got, want)
	}
}

func ptr(v int) *int { return &v }

func describe(rank *int, abnormal []string) string {
	if rank == nil {
		return fmt.Sprintf("nil %v", abnormal)
	}
	return fmt.Sprintf("%d %v", *rank, abnormal)
}

// test_ranking.py::test_refresh_preserves_unchanged_updated_at_and_removes_deleted_assets
func TestRefreshPreservesUnchangedUpdatedAtAndRemovesDeletedAssets(t *testing.T) {
	pool := newDB(t)
	addAssets(t, pool, "removed")
	refresh(t, pool, testConfig())
	mustExec(t, pool, "UPDATE jammy.curtailment_ranking SET updated_at = '2000-01-01'")
	mustExec(t, pool, "DELETE FROM jammy.assets WHERE asset_id = 'solar-1'")
	refresh(t, pool, testConfig())

	var asset string
	var unchanged bool
	var count int
	err := pool.QueryRow(context.Background(), `
        SELECT min(asset_id), bool_and(updated_at = '2000-01-01'), count(*)
        FROM jammy.curtailment_ranking`).Scan(&asset, &unchanged, &count)
	if err != nil {
		t.Fatal(err)
	}
	if asset != "removed" || !unchanged || count != 1 {
		t.Fatalf("got (%s, %v, %d)", asset, unchanged, count)
	}
}

// test_dispatch.py::test_refresh_requires_ranking_mode_and_active_leadership
// (the mode part; leadership checks belong to the dispatcher).
func TestRefreshRequiresRankingMode(t *testing.T) {
	pool := newDB(t)
	cfg := testConfig()
	cfg.Mode = "proportional"
	if rows := refresh(t, pool, cfg); rows != nil {
		t.Fatalf("proportional refresh returned %v", rows)
	}
	var count int
	if err := pool.QueryRow(context.Background(),
		"SELECT count(*) FROM jammy.curtailment_ranking").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("proportional refresh wrote %d rows", count)
	}
	rows := refresh(t, pool, testConfig())
	if len(rows) != 1 || rows[0].AssetID != "solar-1" || rows[0].Power != 40 {
		t.Fatalf("rows = %+v", rows)
	}
}

type event struct {
	Type       string
	SiteID     string
	Instr      *string
	Generation *int64
	Epoch      *int64
	Data       map[string]any
}

func events(t *testing.T, pool *pgxpool.Pool) []event {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
        SELECT event_type, site_id, instruction_id, generation, epoch, data
        FROM jammy.control_events ORDER BY seq`)
	if err != nil {
		t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (event, error) {
		var e event
		return e, row.Scan(&e.Type, &e.SiteID, &e.Instr, &e.Generation, &e.Epoch, &e.Data)
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// test_control_events.py::test_ranking_events_only_on_change
func TestRankingEventsOnlyOnChange(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		t.Run(fmt.Sprint(enabled), func(t *testing.T) {
			pool := newDB(t)
			cfg := testConfig()
			cfg.Events, cfg.SiteID = enabled, "site-a"
			a := New(cfg)
			run := func() {
				inTx(t, pool, func(tx pgx.Tx) error {
					_, err := a.Refresh(context.Background(), tx, 7, 0)
					return err
				})
			}
			run()
			run()
			got := events(t, pool)
			if !enabled {
				if len(got) != 0 {
					t.Fatalf("disabled refresh wrote %+v", got)
				}
				return
			}
			row := map[string]any{
				"asset_id": "solar-1", "rank_order": float64(1), "cumulative_reduction_kw": "0.000",
				"last_curtailed_round_at": nil, "last_acked_at": nil, "abnormal": []any{},
			}
			if len(got) != 1 {
				t.Fatalf("got %d events, want 1: %+v", len(got), got)
			}
			e := got[0]
			if e.Type != "ranking.updated" || e.SiteID != "site-a" || e.Instr != nil ||
				e.Generation == nil || *e.Generation != 7 || e.Epoch == nil || *e.Epoch != 0 ||
				!reflect.DeepEqual(e.Data, map[string]any{"rows": []any{row}}) {
				t.Fatalf("event = %+v", e)
			}
			mustExec(t, pool, "DELETE FROM jammy.assets")
			run()
			got = events(t, pool)
			if last := got[len(got)-1].Data; !reflect.DeepEqual(last, map[string]any{"rows": []any{}}) {
				t.Fatalf("last data = %v", last)
			}
		})
	}
}

func setupRankedPlants(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	mustExec(t, pool, `
        UPDATE jammy.latest_state SET primary_value = 10 WHERE routing_key = 'solar-1';
        INSERT INTO jammy.assets VALUES
            ('solar-2', 'tenant-a', 'solar', 100),
            ('solar-3', 'tenant-a', 'solar', 100),
            ('solar-4', 'tenant-a', 'solar', 100);
        INSERT INTO jammy.latest_state VALUES
            ('solar-2', 'solar', 20, now(), now()),
            ('solar-3', 'solar', 30, now(), now())
    `)
}

// test_dispatch.py::test_ranked_dispatch_uses_rank_and_records_in_scope_exclusions
// (allocation part; sending commands belongs to the dispatcher).
func TestAllocateUsesRankAndRecordsInScopeExclusions(t *testing.T) {
	cases := []struct {
		wanted     []string
		expected   map[string]int64
		exclusions []Exclusion
	}{
		{nil, map[string]int64{"solar-1": 10000, "solar-2": 15000, "solar-3": 0},
			[]Exclusion{{"solar-4", []string{"no_telemetry"}}}},
		{[]string{"solar-3", "solar-2"}, map[string]int64{"solar-2": 20000, "solar-3": 5000}, nil},
	}
	for i, c := range cases {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			pool := newDB(t)
			setupRankedPlants(t, pool)
			mustExec(t, pool, `
                INSERT INTO jammy.instructions
                    (instruction_id, body, body_sha256, target_reduction_kw,
                     valid_from, valid_until, status, source)
                VALUES ('i-1', '', '', 25, now(), now() + interval '1 hour', 'accepted', 'https')`)
			var res Result
			var excl []Exclusion
			inTx(t, pool, func(tx pgx.Tx) (err error) {
				res, excl, err = New(testConfig()).Allocate(context.Background(), tx,
					Input{InstructionID: "i-1", TargetMilli: 25000, RoutingKeys: c.wanted, Generation: 1})
				return err
			})
			if !reflect.DeepEqual(res, Result{Allocations: c.expected, Status: "dispatched"}) {
				t.Fatalf("result = %+v", res)
			}
			if !reflect.DeepEqual(excl, c.exclusions) {
				t.Fatalf("exclusions = %+v", excl)
			}
			rows, err := pool.Query(context.Background(),
				"SELECT asset_id, reasons FROM jammy.allocation_exclusions WHERE instruction_id = 'i-1'")
			if err != nil {
				t.Fatal(err)
			}
			stored, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Exclusion, error) {
				var e Exclusion
				return e, row.Scan(&e.AssetID, &e.Reasons)
			})
			if err != nil {
				t.Fatal(err)
			}
			if len(stored) == 0 {
				stored = nil
			}
			if !reflect.DeepEqual(stored, c.exclusions) {
				t.Fatalf("stored exclusions = %+v", stored)
			}
		})
	}
}

// test_allocate.py::test_ranking_allocation_cases
func TestRankingAllocationCases(t *testing.T) {
	_, file, _, _ := runtime.Caller(0)
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(file), "..", "..", "..", "..",
		"contracts", "testdata", "ranking_allocation_cases.json"))
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		TargetKW string `json:"target_kw"`
		Assets   []struct {
			AssetID string `json:"asset_id"`
			PowerKW string `json:"power_kw"`
		} `json:"assets"`
		Expected       map[string]string `json:"expected"`
		ExpectedStatus string            `json:"expected_status"`
	}
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		var ranked []Row
		for _, asset := range c.Assets {
			var power float64
			if _, err := fmt.Sscan(asset.PowerKW, &power); err != nil {
				t.Fatal(err)
			}
			ranked = append(ranked, Row{AssetID: asset.AssetID, Power: power})
		}
		var target float64
		if _, err := fmt.Sscan(c.TargetKW, &target); err != nil {
			t.Fatal(err)
		}
		res := allocateRanked(milli(target), ranked)
		got := map[string]string{}
		for asset, value := range res.Allocations {
			got[asset] = fmt.Sprintf("%d.%03d", value/1000, value%1000)
		}
		if !reflect.DeepEqual(got, c.Expected) || res.Status != c.ExpectedStatus {
			t.Fatalf("case %+v: got %v %s", c, got, res.Status)
		}
	}
}

// test_allocate.py::test_ranking_allocation_conserves_available_milli_kw
func TestRankingAllocationConservesAvailableMilliKW(t *testing.T) {
	for target := int64(1); target < 9; target++ {
		for first := -1; first < 6; first++ {
			for second := -1; second < 6; second++ {
				powers := map[string]int64{"b": int64(first), "a": int64(second)}
				ranked := []Row{
					{AssetID: "b", Power: float64(first) / 1000},
					{AssetID: "a", Power: float64(second) / 1000},
				}
				res := allocateRanked(target, ranked)
				var sum int64
				for asset, value := range res.Allocations {
					if value < 0 || value > max(powers[asset], 0) {
						t.Fatalf("%s got %d of %d", asset, value, powers[asset])
					}
					sum += value
				}
				if want := min(target, max(int64(first), 0)+max(int64(second), 0)); sum != want {
					t.Fatalf("target %d powers %v: sum %d want %d", target, powers, sum, want)
				}
			}
		}
	}
}

func TestMilliTruncatesShortestDecimal(t *testing.T) {
	for power, want := range map[float64]int64{
		-1: 0, 0: 0, 0.001: 1, 0.0019: 1, 1.337: 1337, 40: 40000, 0.1 + 0.2: 300, 123.4567: 123456,
	} {
		if got := milli(power); got != want {
			t.Fatalf("milli(%v) = %d, want %d", power, got, want)
		}
	}
}

package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/libs/go/dbx"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

const postgresImage = "postgres:17.12-trixie"

func docker(t *testing.T, args ...string) string {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), "docker", args...).CombinedOutput()
	if err != nil {
		t.Fatalf("docker %v: %v: %s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func startPostgres(t *testing.T, args ...string) string {
	t.Helper()
	id := docker(t, append([]string{"run", "-d", "-p", "127.0.0.1::5432",
		"-e", "POSTGRES_PASSWORD=test"}, args...)...)
	t.Cleanup(func() {
		if out, err := exec.Command("docker", "rm", "-fv", id).CombinedOutput(); err != nil {
			t.Errorf("remove PostgreSQL test container: %v: %s", err, out)
		}
	})
	deadline := time.Now().Add(90 * time.Second)
	for {
		if err := exec.CommandContext(t.Context(), "docker", "exec", id,
			"pg_isready", "-h", "127.0.0.1", "-U", "postgres").Run(); err == nil {
			return id
		}
		if time.Now().After(deadline) {
			t.Fatalf("PostgreSQL did not start: %s", docker(t, "logs", id))
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func published(t *testing.T, container string) string {
	t.Helper()
	address, _, _ := strings.Cut(docker(t, "port", container, "5432/tcp"), "\n")
	return address
}

func testDatabase(t *testing.T, dsn string) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	migrations, err := filepath.Glob("../../contracts/db/migrations/*.up.sql")
	if err != nil || len(migrations) == 0 {
		t.Fatalf("database migrations missing: %v", err)
	}
	for _, file := range migrations {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(t.Context(), string(data)); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
	}
	return pool
}

func testDashboardPool(t *testing.T, dsn string) *pgxpool.Pool {
	t.Helper()
	t.Setenv("DATABASE_URL", dsn)
	t.Setenv("DATABASE_URL_FILE", "")
	t.Setenv("DB_POOL_MIN", "1")
	t.Setenv("DB_POOL_MAX", "10")
	cfg, err := dashboardPoolConfig()
	if err != nil {
		t.Fatal(err)
	}
	pool, err := dbx.OpenConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func TestDashboardReconnectsAfterStandbyPromotion(t *testing.T) {
	network := "jammy-dash-failover-" + uuid.NewString()[:8]
	primary, standby := network+"-a", network+"-b"
	docker(t, "network", "create", network)
	t.Cleanup(func() {
		if out, err := exec.Command("docker", "network", "rm", network).CombinedOutput(); err != nil {
			t.Errorf("remove failover network: %v: %s", err, out)
		}
	})

	startPostgres(t, "--name", primary, "--network", network, postgresImage)
	a := published(t, primary)
	testDatabase(t, "postgres://postgres:test@"+a+"/postgres?sslmode=disable")
	docker(t, "exec", primary, "sh", "-c", `echo 'host replication all all scram-sha-256' >> "$PGDATA/pg_hba.conf"`)
	docker(t, "exec", "-u", "postgres", primary, "psql", "-qAtc", "SELECT pg_reload_conf()")
	startPostgres(t, "--name", standby, "--network", network, "--user", "postgres", "--entrypoint", "sh", postgresImage, "-c",
		fmt.Sprintf(`pg_basebackup -d "host=%s user=postgres password=test" -D "$PGDATA" -R -X stream && chmod 700 "$PGDATA" && exec postgres`, primary))
	b := published(t, standby)
	dsn := "postgres://postgres:test@" + a + "," + b + "/postgres?target_session_attrs=read-write&connect_timeout=3&sslmode=disable"

	standbyFirst := testDashboardPool(t, strings.Replace(dsn, a+","+b, b+","+a, 1))
	var recovery bool
	if err := standbyFirst.QueryRow(t.Context(), "SELECT pg_is_in_recovery()").Scan(&recovery); err != nil || recovery {
		t.Fatalf("read-only pool did not select the primary: recovery=%t, err=%v", recovery, err)
	}
	pool := testDashboardPool(t, dsn)
	h := newApp(pool, testSettings(), nil)
	h.(*app).cache.ttl = 0
	probe := adminProbe(0, func(ctx context.Context) bool { return pool.Ping(ctx) == nil })
	assertStatus(t, get(h, "/api/overview"), 200)
	assertReadiness(t, probe, 200, "ok")

	// The first DB request after promotion must work, including when
	// reusing an idle connection to the stopped primary.
	docker(t, "exec", "-u", "postgres", standby, "psql", "-qAtc", "SELECT pg_promote()")
	docker(t, "stop", "-t", "1", primary)
	assertStatus(t, get(h, "/api/overview"), 200)
	assertReadiness(t, probe, 200, "ok")

	docker(t, "stop", "-t", "1", standby)
	data := decodeResponse[map[string]any](t, get(h, "/api/overview"), 503)
	if data["detail"] != "Database unavailable" || data["title"] != "Database unavailable" {
		t.Fatalf("unexpected database failure response: %v", data)
	}
	assertReadiness(t, probe, 503, "fail")
}

func TestSubmissionTargetBasisIsCappedAt900Seconds(t *testing.T) {
	id := startPostgres(t, postgresImage)
	pool := testDatabase(t, "postgres://postgres:test@"+published(t, id)+"/postgres?sslmode=disable")
	if _, err := pool.Exec(t.Context(), `
		INSERT INTO jammy.assets VALUES ('solar-a','tenant-a','solar',100), ('solar-b','tenant-a','solar',100);
		INSERT INTO jammy.latest_state VALUES ('solar-a','solar',40,now() - interval '1000 seconds',now()),
			('solar-b','solar',40,now(),now())`); err != nil {
		t.Fatal(err)
	}
	cfg := testSettings()
	cfg.stateMaxAge = 1800
	basis := newApp(pool, cfg, nil).(*app).post.basis
	request := httptest.NewRequest(http.MethodPost, "http://dashboard/api/instructions", nil)
	if at, err := basis(request, []string{"solar-a", "solar-b"}); err != nil || !at.IsZero() {
		t.Fatalf("stale target accepted: %v, %v", at, err)
	}
	if at, err := basis(request, []string{"solar-b"}); err != nil || at.IsZero() {
		t.Fatalf("fresh target rejected: %v, %v", at, err)
	}
}

func TestDefaultQueriesAreCachedBehindAuthentication(t *testing.T) {
	id := startPostgres(t, postgresImage)
	pool := testDatabase(t, "postgres://postgres:test@"+published(t, id)+"/postgres?sslmode=disable")
	h := newApp(pool, testSettings(), nil).(*app)
	get := func(target string, auth bool) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, target, nil)
		if auth {
			r.SetBasicAuth("operator", "password")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	plants := func(target string) string {
		w := get(target, true)
		assertStatus(t, w, 200)
		return w.Body.String()
	}
	before, detail := plants("/api/overview"), plants("/api/overview?other=1")
	if _, err := pool.Exec(t.Context(), `
		INSERT INTO jammy.assets VALUES ('solar-a','tenant-a','solar',100);
		INSERT INTO jammy.latest_state VALUES ('solar-a','solar',40,now(),now())`); err != nil {
		t.Fatal(err)
	}
	if plants("/api/overview") != before {
		t.Fatal("default query was not cached")
	}
	if plants("/api/overview?other=1") == detail {
		t.Fatal("non-default query was cached")
	}
	assertStatus(t, get("/api/overview", false), 401)
	h.cache.ttl = 0
	h.cache.entries = nil
	if plants("/api/overview") == before {
		t.Fatal("cache did not refresh")
	}
}

func TestSubmissionBasisBypassesReadCache(t *testing.T) {
	id := startPostgres(t, postgresImage)
	pool := testDatabase(t, "postgres://postgres:test@"+published(t, id)+"/postgres?sslmode=disable")
	if _, err := pool.Exec(t.Context(), `
		INSERT INTO jammy.assets VALUES ('solar-a','tenant-a','solar',100), ('solar-b','tenant-a','solar',100);
		INSERT INTO jammy.latest_state VALUES ('solar-a','solar',40,now(),now()), ('solar-b','solar',40,now(),now())`); err != nil {
		t.Fatal(err)
	}
	h := newApp(pool, testSettings(), nil).(*app)
	h.cache.ttl = time.Minute
	assertStatus(t, get(h, "/api/overview"), 200)
	if _, err := pool.Exec(t.Context(), `UPDATE jammy.latest_state SET event_time = now() - interval '1000 seconds' WHERE routing_key = 'solar-a'`); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	body := fmt.Sprintf(`{"instruction_id":"draft","target_reduction_kw":"1.000","basis_as_of":%q,"valid_from":%q,"valid_until":%q,"routing_keys":["solar-a","solar-b"]}`,
		now.Format(time.RFC3339), now.Format(time.RFC3339), now.Add(10*time.Minute).Format(time.RFC3339))
	r := httptest.NewRequest(http.MethodPost, "http://dashboard/api/instructions", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Origin", "http://dashboard")
	r.SetBasicAuth("operator", "password")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	assertStatus(t, w, 422)
}

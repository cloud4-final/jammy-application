package controlevents

import (
	"bytes"
	"context"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The helper mirrors the dispatcher testdb package: DISPATCHER_TEST_POSTGRES
// names an admin DSN, otherwise one postgres:17.12-trixie container starts per
// package process. Tests skip when neither is available.

var (
	dbOnce      sync.Once
	adminDSN    string
	container   string
	dbSkip      string
	dbStartErr  error
	dbNameCount atomic.Int64
)

func TestMain(m *testing.M) {
	code := m.Run()
	for _, name := range []string{container, natsContainer} {
		if name != "" {
			_ = exec.Command("docker", "rm", "-f", name).Run()
		}
	}
	os.Exit(code)
}

func docker(args ...string) (string, error) {
	var stdout, stderr bytes.Buffer
	cmd := exec.Command("docker", args...)
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("docker %v: %w: %s", args, err, stderr.String())
	}
	return strings.TrimSpace(stdout.String()), nil
}

func startDB() {
	if dsn := os.Getenv("DISPATCHER_TEST_POSTGRES"); dsn != "" {
		adminDSN = dsn
	} else {
		if _, err := exec.LookPath("docker"); err != nil {
			dbSkip = "no DISPATCHER_TEST_POSTGRES and no docker"
			return
		}
		container, dbStartErr = docker("run", "-d", "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD=test",
			"--tmpfs", "/var/lib/postgresql/data", "postgres:17.12-trixie")
		if dbStartErr != nil {
			return
		}
		var addr string
		if addr, dbStartErr = docker("port", container, "5432/tcp"); dbStartErr != nil {
			return
		}
		adminDSN = "postgres://postgres:test@" + addr + "/postgres?sslmode=disable"
	}
	deadline := time.Now().Add(60 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		conn, err := pgx.Connect(ctx, adminDSN)
		if err == nil {
			err = conn.Ping(ctx)
			_ = conn.Close(ctx)
		}
		cancel()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			dbStartErr = fmt.Errorf("postgres did not become ready: %w", err)
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// newDB returns a pool on a fresh migrated database seeded like the Python
// dsn fixture: solar asset solar-1 with 40 kW of fresh telemetry.
func newDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dbOnce.Do(startDB)
	if dbSkip != "" {
		t.Skip(dbSkip)
	}
	if dbStartErr != nil {
		t.Fatal(dbStartErr)
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = admin.Close(ctx) }()
	name := fmt.Sprintf("controlevents_%d_%d", os.Getpid(), dbNameCount.Add(1))
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	parsed, err := url.Parse(adminDSN)
	if err != nil {
		t.Fatal(err)
	}
	parsed.Path = "/" + name
	pool, err := pgxpool.New(ctx, parsed.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		if conn, err := pgx.Connect(ctx, adminDSN); err == nil {
			_, _ = conn.Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
			_ = conn.Close(ctx)
		}
	})
	_, file, _, _ := runtime.Caller(0)
	dir := filepath.Join(filepath.Dir(file), "..", "..", "..", "..", "contracts", "db", "migrations")
	migrations, err := filepath.Glob(filepath.Join(dir, "*.up.sql"))
	if err != nil || len(migrations) == 0 {
		t.Fatalf("no migrations in %s: %v", dir, err)
	}
	for _, path := range migrations {
		sql, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, string(sql)); err != nil {
			t.Fatalf("%s: %v", filepath.Base(path), err)
		}
	}
	mustExec(t, pool, `
        INSERT INTO jammy.assets VALUES ('solar-1','tenant-a','solar',100.000);
        INSERT INTO jammy.latest_state VALUES ('solar-1','solar',40,now(),now());
    `)
	return pool
}

func mustExec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

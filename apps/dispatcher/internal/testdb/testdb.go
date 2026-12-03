// Package testdb gives dispatcher tests a migrated PostgreSQL database.
//
// Each package process starts one postgres:17.12-trixie container with docker,
// like apps/ingest-go tests. Set DISPATCHER_TEST_POSTGRES to an admin DSN to use
// an existing server instead (for example when tests run inside a container).
// Every call to New creates a fresh database, so packages and tests do not share rows.
package testdb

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

var (
	once      sync.Once
	adminDSN  string
	container string
	startErr  error
	counter   atomic.Int64
)

// Run runs the package tests and removes the container afterwards.
func Run(m *testing.M) int {
	code := m.Run()
	if container != "" {
		_ = exec.Command("docker", "rm", "-f", container).Run()
	}
	return code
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

func start() {
	if dsn := os.Getenv("DISPATCHER_TEST_POSTGRES"); dsn != "" {
		adminDSN = dsn
	} else {
		container, startErr = docker("run", "-d", "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD=test",
			"--tmpfs", "/var/lib/postgresql/data", "postgres:17.12-trixie")
		if startErr != nil {
			return
		}
		var addr string
		if addr, startErr = docker("port", container, "5432/tcp"); startErr != nil {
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
			startErr = fmt.Errorf("postgres did not become ready: %w", err)
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// New returns the DSN of a new migrated database and a pool connected to it.
func New(t testing.TB) (string, *pgxpool.Pool) {
	t.Helper()
	once.Do(start)
	if startErr != nil {
		t.Fatal(startErr)
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = admin.Close(ctx) }()
	name := fmt.Sprintf("t_%d_%d", os.Getpid(), counter.Add(1))
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	parsed, err := url.Parse(adminDSN)
	if err != nil || parsed.Scheme == "" {
		t.Fatalf("DISPATCHER_TEST_POSTGRES must be a postgres:// URL: %v", err)
	}
	parsed.Path = "/" + name
	dsn := parsed.String()
	pool, err := pgxpool.New(ctx, dsn)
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
	return dsn, pool
}

package repo

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/instruction-api/internal/instruction"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestIsoformatMatchesPython(t *testing.T) {
	seoul := time.FixedZone("KST", 9*3600)
	for input, want := range map[time.Time]string{
		time.Date(2026, 11, 23, 1, 0, 0, 0, time.UTC):           "2026-11-23T01:00:00+00:00",
		time.Date(2026, 11, 23, 10, 0, 0, 0, seoul):             "2026-11-23T01:00:00+00:00",
		time.Date(2026, 11, 23, 1, 0, 0, 120_000, time.UTC):     "2026-11-23T01:00:00.000120+00:00",
		time.Date(2026, 11, 23, 1, 0, 0, 500_000_999, time.UTC): "2026-11-23T01:00:00.500000+00:00",
		time.Date(2026, 11, 23, 1, 0, 0, 999, time.UTC):         "2026-11-23T01:00:00+00:00",
	} {
		if got := Isoformat(input); got != want {
			t.Errorf("Isoformat(%v) = %s, want %s", input, got, want)
		}
	}
}

// TestRepoAcquireTimeout2s uses a server that accepts TCP but never answers,
// so every connection attempt waits until the acquire deadline.
func TestRepoAcquireTimeout2s(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = conn.Close() })
		}
	}()
	cfg, err := pgxpool.ParseConfig("postgres://test@" + listener.Addr().String() + "/test?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg.MinConns, cfg.MaxConns = 0, 1
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	r := New(pool, "a", false, nil)
	for name, call := range map[string]func() error{
		"submit": func() error {
			_, _, err := r.Submit(context.Background(), instruction.Instruction{ID: "x"}, nil, nil, "", "")
			return err
		},
		"detail": func() error {
			_, err := r.Detail(context.Background(), "x")
			return err
		},
	} {
		started := time.Now()
		if err := call(); err == nil {
			t.Fatalf("%s succeeded without a database", name)
		}
		if elapsed := time.Since(started); elapsed < 1800*time.Millisecond || elapsed > 4*time.Second {
			t.Fatalf("%s took %s, want about %s", name, elapsed, AcquireTimeout)
		}
	}
}

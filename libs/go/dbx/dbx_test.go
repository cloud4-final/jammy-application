package dbx

import (
	"context"
	"fmt"
	"net"
	"os/exec"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestPoolDoesNotWaitForDB(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://u:p@127.0.0.1:1/db?sslmode=disable")
	t.Setenv("DB_POOL_MIN", "1")
	t.Setenv("DB_POOL_MAX", "10")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	pool, err := Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if cfg := pool.Config(); cfg.MinConns != 1 || cfg.MaxConns != 10 {
		t.Errorf("pool bounds = %d..%d", cfg.MinConns, cfg.MaxConns)
	}
	if cfg := pool.Config(); cfg.HealthCheckPeriod != 5*time.Second || cfg.MaxConnLifetime != 30*time.Minute ||
		cfg.ConnConfig.ConnectTimeout != 3*time.Second {
		t.Errorf("pool failover settings = %v %v %v", cfg.HealthCheckPeriod, cfg.MaxConnLifetime, cfg.ConnConfig.ConnectTimeout)
	}
	if pool.Ping(ctx) == nil {
		t.Fatal("missing dependency reported healthy")
	}
}

func TestOpenSetsPingTimeout(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://u:p@127.0.0.1:1,127.0.0.1:2/db?sslmode=disable&target_session_attrs=read-write")
	t.Setenv("DB_POOL_MIN", "0")
	t.Setenv("DB_POOL_MAX", "1")
	pool, err := Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	cfg := pool.Config()
	if cfg.PingTimeout != time.Second {
		t.Errorf("PingTimeout = %v, want 1s", cfg.PingTimeout)
	}
	if len(cfg.ConnConfig.Fallbacks) != 1 || cfg.ConnConfig.ValidateConnect == nil {
		t.Errorf("multi-host read-write DSN parsed as %d fallbacks, validate=%v",
			len(cfg.ConnConfig.Fallbacks), cfg.ConnConfig.ValidateConnect != nil)
	}
}

func TestDialerDetectsDeadPeers(t *testing.T) {
	d := newDialer(3 * time.Second)
	want := net.KeepAliveConfig{Enable: true, Idle: 5 * time.Second, Interval: 5 * time.Second, Count: 3}
	if d.KeepAliveConfig != want || d.Timeout != 3*time.Second {
		t.Fatalf("dialer keepalive = %+v timeout = %v, want %+v and 3s", d.KeepAliveConfig, d.Timeout, want)
	}
	if runtime.GOOS != "linux" {
		return // TCP_USER_TIMEOUT exists only on Linux, where the services run.
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	conn, err := d.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	raw, err := conn.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var got int
	var sockErr error
	if err := raw.Control(func(fd uintptr) {
		got, sockErr = syscall.GetsockoptInt(int(fd), syscall.IPPROTO_TCP, 0x12)
	}); err != nil || sockErr != nil {
		t.Fatal(err, sockErr)
	}
	if got != 10000 {
		t.Fatalf("TCP_USER_TIMEOUT = %d ms, want 10000", got)
	}
}

func docker(t *testing.T, args ...string) string {
	t.Helper()
	out, err := exec.Command("docker", args...).CombinedOutput()
	if err != nil {
		t.Fatalf("docker %s: %v: %s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func waitPostgres(t *testing.T, container string) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for {
		err := exec.Command("docker", "exec", container, "pg_isready", "-h", "127.0.0.1", "-U", "postgres").Run()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			logs, _ := exec.Command("docker", "logs", container).CombinedOutput()
			t.Fatalf("%s not ready: %v\n%s", container, err, logs)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func publishedAddr(t *testing.T, container string) string {
	t.Helper()
	line, _, _ := strings.Cut(docker(t, "port", container, "5432/tcp"), "\n")
	return strings.TrimSpace(line)
}

// TestOpenFollowsPromotedPrimary starts a primary and a streaming standby,
// promotes the standby, stops the old primary, and expects a write through
// the same pool within 15 seconds.
func TestOpenFollowsPromotedPrimary(t *testing.T) {
	name := fmt.Sprintf("dbx-failover-%d", time.Now().UnixNano())
	primary, standby := name+"-a", name+"-b"
	docker(t, "network", "create", name)
	t.Cleanup(func() {
		_ = exec.Command("docker", "rm", "-f", primary, standby).Run()
		_ = exec.Command("docker", "network", "rm", name).Run()
	})
	docker(t, "run", "-d", "--name", primary, "--network", name, "-p", "127.0.0.1::5432",
		"-e", "POSTGRES_PASSWORD=test", "postgres:17.12-trixie")
	waitPostgres(t, primary)
	docker(t, "exec", primary, "sh", "-c",
		`echo "host replication all all scram-sha-256" >> "$PGDATA/pg_hba.conf"`)
	docker(t, "exec", "-u", "postgres", primary, "psql", "-qAtc", "SELECT pg_reload_conf()")
	docker(t, "run", "-d", "--name", standby, "--network", name, "-p", "127.0.0.1::5432",
		"--user", "postgres", "--entrypoint", "sh", "postgres:17.12-trixie", "-c",
		`pg_basebackup -d "host=`+primary+` user=postgres password=test" -D "$PGDATA" -R -X stream `+
			`&& chmod 700 "$PGDATA" && exec postgres`)
	waitPostgres(t, standby)

	dsn := fmt.Sprintf("postgres://postgres:test@%s,%s/postgres?sslmode=disable&target_session_attrs=read-write&connect_timeout=3",
		publishedAddr(t, primary), publishedAddr(t, standby))
	t.Setenv("DATABASE_URL", dsn)
	t.Setenv("DB_POOL_MIN", "1")
	t.Setenv("DB_POOL_MAX", "4")
	ctx := context.Background()
	pool, err := Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	write := func(id int) error {
		attempt, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_, err := pool.Exec(attempt, "INSERT INTO failover VALUES ($1) ON CONFLICT DO NOTHING", id)
		return err
	}
	if _, err := pool.Exec(ctx, "CREATE TABLE failover (id int PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	if err := write(1); err != nil {
		t.Fatal(err)
	}

	docker(t, "exec", "-u", "postgres", standby, "psql", "-qAtc", "SELECT pg_promote()")
	docker(t, "stop", "-t", "1", primary)
	deadline := time.Now().Add(15 * time.Second)
	for {
		err := write(2)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no write within 15s after promotion: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	var inRecovery bool
	if err := pool.QueryRow(ctx, "SELECT pg_is_in_recovery()").Scan(&inRecovery); err != nil || inRecovery {
		t.Fatalf("write did not reach the promoted primary: recovery=%v err=%v", inRecovery, err)
	}
}

package dbx

import (
	"context"
	"errors"
	"net"
	"strconv"
	"time"

	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Failover settings. A promoted standby is found through the multi-host
// DATABASE_URL (target_session_attrs=read-write); these bounds make a dead
// primary fail fast so the pool reconnects to the next host.
const (
	healthCheckPeriod     = 5 * time.Second
	maxConnLifetime       = 30 * time.Minute
	defaultConnectTimeout = 3 * time.Second
	pingTimeout           = time.Second
	keepAliveIdle         = 5 * time.Second
	keepAliveInterval     = 5 * time.Second
	keepAliveCount        = 3
	tcpUserTimeout        = 10 * time.Second
)

// LoadConfig reads and validates DATABASE_URL, DB_POOL_MIN and DB_POOL_MAX.
func LoadConfig() (*pgxpool.Config, error) {
	url, err := config.Lookup("DATABASE_URL", "")
	if err != nil {
		return nil, err
	}
	if url == "" {
		return nil, errors.New("DATABASE_URL is required")
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, errors.New("invalid DATABASE_URL")
	}
	minimum, err := config.Lookup("DB_POOL_MIN", "1")
	if err != nil {
		return nil, err
	}
	maximum, err := config.Lookup("DB_POOL_MAX", "10")
	if err != nil {
		return nil, err
	}
	minConns, err := strconv.ParseUint(minimum, 10, 31)
	if err != nil {
		return nil, errors.New("invalid DB_POOL_MIN")
	}
	maxConns, err := strconv.ParseUint(maximum, 10, 31)
	if err != nil || maxConns == 0 || maxConns < minConns {
		return nil, errors.New("DB_POOL_MAX must be positive and at least DB_POOL_MIN")
	}
	cfg.MinConns = int32(minConns)
	cfg.MaxConns = int32(maxConns)
	return cfg, nil
}

// Open creates one pool per process. Connection establishment runs in the
// background and readiness checks can call Ping on the returned pool.
func Open(ctx context.Context) (*pgxpool.Pool, error) {
	cfg, err := LoadConfig()
	if err != nil {
		return nil, err
	}
	return OpenConfig(ctx, cfg)
}

// OpenConfig applies the shared dial, failover and health settings to a pool
// config prepared by a service.
func OpenConfig(ctx context.Context, cfg *pgxpool.Config) (*pgxpool.Pool, error) {
	cfg.HealthCheckPeriod = healthCheckPeriod
	cfg.MaxConnLifetime = maxConnLifetime
	cfg.PingTimeout = pingTimeout
	if cfg.ConnConfig.ConnectTimeout == 0 {
		cfg.ConnConfig.ConnectTimeout = defaultConnectTimeout
	}
	cfg.ConnConfig.DialFunc = newDialer(cfg.ConnConfig.ConnectTimeout).DialContext
	return pgxpool.NewWithConfig(ctx, cfg)
}

// newDialer detects a vanished peer: keepalive probes close idle connections
// and, on Linux, TCP_USER_TIMEOUT closes connections with unacknowledged data.
func newDialer(connectTimeout time.Duration) *net.Dialer {
	return &net.Dialer{
		Timeout: connectTimeout,
		KeepAliveConfig: net.KeepAliveConfig{
			Enable: true, Idle: keepAliveIdle, Interval: keepAliveInterval, Count: keepAliveCount,
		},
		Control: setUserTimeout,
	}
}

package natsx

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestConnectReturnsWhileServerUnavailable(t *testing.T) {
	t.Setenv("NATS_URL", "nats://127.0.0.1:1")
	t.Setenv("NATS_URL_FILE", "")
	t.Setenv("NATS_CREDS_FILE", "")
	conn, err := Connect()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if conn.IsConnected() || !conn.IsReconnecting() {
		t.Fatalf("initial NATS status = %s", conn.Status())
	}
}

func TestConnectRejectsInvalidEndpointAtStartup(t *testing.T) {
	t.Setenv("NATS_URL_FILE", "")
	t.Setenv("NATS_CREDS_FILE", "")
	for _, tc := range []struct{ name, endpoint string }{
		{"wrong scheme", "http://example.test:4222"},
		{"missing host", "nats://"},
		{"zero port", "nats://example.test:0"},
		{"port overflow", "nats://example.test:65536"},
		{"empty list element", "nats://example.test,"},
		{"mixed transports", "nats://example.test,ws://example.test"},
		{"invalid port with credentials", "nats://user:password@localhost:invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("NATS_URL", tc.endpoint)
			conn, err := Connect()
			if conn != nil {
				conn.Close()
			}
			if err == nil || err.Error() != "invalid NATS_URL" {
				t.Fatalf("Connect() error = %v, want invalid NATS_URL", err)
			}
		})
	}
}

func TestConnectDontRandomize(t *testing.T) {
	t.Setenv("NATS_URL", "nats://127.0.0.1:1,nats://127.0.0.1:2")
	t.Setenv("NATS_URL_FILE", "")
	t.Setenv("NATS_CREDS_FILE", "")
	t.Setenv("NATS_DONT_RANDOMIZE_FILE", "")
	for _, tc := range []struct {
		name  string
		value *string
		want  bool
	}{
		{"unset defaults to randomized", nil, false},
		{"false keeps randomized", new("false"), false},
		{"true keeps server order", new("true"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.value == nil {
				t.Setenv("NATS_DONT_RANDOMIZE", "")
				if err := os.Unsetenv("NATS_DONT_RANDOMIZE"); err != nil {
					t.Fatal(err)
				}
			} else {
				t.Setenv("NATS_DONT_RANDOMIZE", *tc.value)
			}
			conn, err := Connect()
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if conn.Opts.NoRandomize != tc.want {
				t.Fatalf("NoRandomize = %v, want %v", conn.Opts.NoRandomize, tc.want)
			}
			if !tc.want {
				return
			}
			servers := conn.Servers()
			want := []string{"nats://127.0.0.1:1", "nats://127.0.0.1:2"}
			if !slices.Equal(servers, want) {
				t.Fatalf("Servers() = %v, want %v", servers, want)
			}
		})
	}
}

func TestConnectRejectsInvalidDontRandomize(t *testing.T) {
	t.Setenv("NATS_URL", "nats://127.0.0.1:1")
	t.Setenv("NATS_URL_FILE", "")
	t.Setenv("NATS_CREDS_FILE", "")
	t.Setenv("NATS_DONT_RANDOMIZE_FILE", "")
	t.Setenv("NATS_DONT_RANDOMIZE", "yes")
	conn, err := Connect()
	if conn != nil {
		conn.Close()
	}
	if err == nil || err.Error() != "invalid NATS_DONT_RANDOMIZE: expected true or false" {
		t.Fatalf("Connect() error = %v, want invalid NATS_DONT_RANDOMIZE", err)
	}
}

// TestReconnectWaitIs250ms: a client that loses its JetStream server tries the
// next one after 250 ms plus up to 250 ms jitter, so a server stop costs well
// under a second and clients do not reconnect in lockstep.
func TestReconnectWaitIs250ms(t *testing.T) {
	t.Setenv("NATS_URL", "nats://127.0.0.1:1")
	t.Setenv("NATS_URL_FILE", "")
	t.Setenv("NATS_CREDS_FILE", "")
	conn, err := Connect()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if conn.Opts.ReconnectWait != 250*time.Millisecond {
		t.Fatalf("ReconnectWait = %v, want 250ms", conn.Opts.ReconnectWait)
	}
	if conn.Opts.ReconnectJitter != 250*time.Millisecond || conn.Opts.ReconnectJitterTLS != 250*time.Millisecond {
		t.Fatalf("reconnect jitter = %v (plain), %v (TLS), want 250ms", conn.Opts.ReconnectJitter, conn.Opts.ReconnectJitterTLS)
	}
}

func TestClientNameFromServiceName(t *testing.T) {
	t.Setenv("OTEL_SERVICE_NAME", "ingest")
	if got := clientName(); got != "ingest" {
		t.Fatalf("clientName = %q", got)
	}
	t.Setenv("OTEL_SERVICE_NAME", "")
	if got := clientName(); got != filepath.Base(os.Args[0]) {
		t.Fatalf("fallback clientName = %q", got)
	}
	t.Setenv("OTEL_SERVICE_NAME", "archiver")
	t.Setenv("NATS_URL", "nats://127.0.0.1:1")
	t.Setenv("NATS_URL_FILE", "")
	t.Setenv("NATS_CREDS_FILE", "")
	conn, err := Connect()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if conn.Opts.Name != "archiver" {
		t.Fatalf("Opts.Name = %q", conn.Opts.Name)
	}
}

func TestConnectionEventHandlersLogAndCount(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	events, err := newEvents(provider.Meter("natsx"))
	if err != nil {
		t.Fatal(err)
	}
	conn := &nats.Conn{}
	events.disconnected(conn, errors.New("boom"))
	events.disconnected(conn, nil)
	events.reconnected(conn)
	events.closed(conn)
	events.failed(conn, nil, errors.New("slow consumer"))

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "jammy_nats_connection_events" {
				continue
			}
			for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
				kind, _ := dp.Attributes.Value("kind")
				got[kind.AsString()] = dp.Value
			}
		}
	}
	want := map[string]int64{"disconnect": 2, "reconnect": 1, "closed": 1, "error": 1}
	if !maps.Equal(got, want) {
		t.Fatalf("counter = %v, want %v", got, want)
	}
	out := buf.String()
	for _, fragment := range []string{
		`"level":"WARN","msg":"nats disconnected"`, `"error":"boom"`,
		`"level":"INFO","msg":"nats reconnected"`,
		`"level":"INFO","msg":"nats connection closed"`,
		`"level":"WARN","msg":"nats async error"`, `"error":"slow consumer"`,
	} {
		if !strings.Contains(out, fragment) {
			t.Errorf("missing %s in %s", fragment, out)
		}
	}
}

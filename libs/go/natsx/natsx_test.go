package natsx

import (
	"os"
	"slices"
	"testing"
	"time"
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

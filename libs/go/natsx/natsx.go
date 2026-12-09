package natsx

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Connect enables indefinite background reconnect, including after initial
// connection failure. Readiness checks should verify the required streams.
// NATS_DONT_RANDOMIZE=true keeps the NATS_URL server order instead of shuffling it.
// Reconnect waits 250 ms plus up to 250 ms jitter per server, so a JetStream
// server stop costs well under a second and clients do not reconnect in lockstep.
func Connect() (*nats.Conn, error) {
	endpoint, err := config.Lookup("NATS_URL", "")
	if err != nil {
		return nil, err
	}
	if endpoint == "" {
		return nil, errors.New("NATS_URL is required")
	}
	if err := ValidateURL(endpoint); err != nil {
		return nil, err
	}
	rawDontRandomize, err := config.Lookup("NATS_DONT_RANDOMIZE", "false")
	if err != nil {
		return nil, err
	}
	dontRandomize, err := config.ParseBool(rawDontRandomize)
	if err != nil {
		return nil, fmt.Errorf("invalid NATS_DONT_RANDOMIZE: %w", err)
	}
	events, err := newEvents(otel.GetMeterProvider().Meter("natsx"))
	if err != nil {
		return nil, err
	}
	opts := []nats.Option{
		nats.Name(clientName()),
		nats.DisconnectErrHandler(events.disconnected),
		nats.ReconnectHandler(events.reconnected),
		nats.ClosedHandler(events.closed),
		nats.ErrorHandler(events.failed),
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(250 * time.Millisecond),
		nats.ReconnectJitter(250*time.Millisecond, 250*time.Millisecond),
	}
	if dontRandomize {
		opts = append(opts, nats.DontRandomize())
	}
	if path := os.Getenv("NATS_CREDS_FILE"); path != "" {
		opts = append(opts, nats.UserCredentials(path))
	}
	conn, err := nats.Connect(endpoint, opts...)
	if _, ok := errors.AsType[*url.Error](err); ok || errors.Is(err, nats.ErrMixingWebsocketSchemes) {
		return nil, errors.New("invalid NATS_URL")
	}
	return conn, err
}

// ValidateURL applies the NATS_URL checks that Connect uses.
func ValidateURL(endpoint string) error {
	if !validEndpoints(endpoint) {
		return errors.New("invalid NATS_URL")
	}
	return nil
}

func validEndpoints(endpoint string) bool {
	var tcp, websocket bool
	for raw := range strings.SplitSeq(endpoint, ",") {
		parsed, err := url.Parse(strings.TrimSpace(raw))
		if err != nil || parsed.Hostname() == "" || strings.ContainsFunc(parsed.Hostname(), unicode.IsSpace) {
			return false
		}
		switch parsed.Scheme {
		case "nats", "tls":
			tcp = true
		case "ws", "wss":
			websocket = true
		default:
			return false
		}
		if port := parsed.Port(); port != "" {
			value, err := strconv.ParseUint(port, 10, 16)
			if err != nil || value == 0 {
				return false
			}
		}
	}
	return !tcp || !websocket
}

// clientName identifies this process to the NATS server.
func clientName() string {
	if name := os.Getenv("OTEL_SERVICE_NAME"); name != "" {
		return name
	}
	return filepath.Base(os.Args[0])
}

var eventKinds = []string{"disconnect", "reconnect", "closed", "error"}

// events logs NATS connection state changes and counts them as
// jammy_nats_connection_events{kind}.
type events struct{ counter metric.Int64Counter }

func newEvents(meter metric.Meter) (*events, error) {
	counter, err := meter.Int64Counter("jammy_nats_connection_events",
		metric.WithDescription("NATS client connection events by kind."))
	if err != nil {
		return nil, err
	}
	for _, kind := range eventKinds {
		counter.Add(context.Background(), 0, metric.WithAttributes(attribute.String("kind", kind)))
	}
	return &events{counter: counter}, nil
}

func (e *events) count(kind string) {
	e.counter.Add(context.Background(), 1, metric.WithAttributes(attribute.String("kind", kind)))
}

func (e *events) disconnected(_ *nats.Conn, err error) {
	e.count("disconnect")
	if err != nil {
		slog.Warn("nats disconnected", "error", err)
		return
	}
	slog.Warn("nats disconnected")
}

func (e *events) reconnected(conn *nats.Conn) {
	e.count("reconnect")
	slog.Info("nats reconnected", "server", conn.ConnectedUrlRedacted())
}

func (e *events) closed(*nats.Conn) {
	e.count("closed")
	slog.Info("nats connection closed")
}

func (e *events) failed(_ *nats.Conn, sub *nats.Subscription, err error) {
	e.count("error")
	if sub != nil {
		slog.Warn("nats async error", "error", err, "subject", sub.Subject)
		return
	}
	slog.Warn("nats async error", "error", err)
}

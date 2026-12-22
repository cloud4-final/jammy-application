package dispatch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/leader"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const recordTimeout = 15 * time.Second

type commandBody struct {
	CommandID     string `json:"command_id"`
	InstructionID string `json:"instruction_id"`
	AssetID       string `json:"asset_id"`
	ReductionKW   string `json:"reduction_kw"`
	Generation    int64  `json:"generation"`
	Epoch         int64  `json:"epoch"`
	ValidUntil    string `json:"valid_until"`
}

// isoformat matches Python datetime.isoformat() for a UTC time.
func isoformat(t time.Time) string {
	t = t.UTC().Truncate(time.Microsecond)
	if t.Nanosecond() == 0 {
		return t.Format("2006-01-02T15:04:05+00:00")
	}
	return t.Format("2006-01-02T15:04:05.000000+00:00")
}

// send delivers one command and records its result. It returns false when the
// leader or lease fence, or the cycle deadline, forbids further sends.
//
// cycle only decides whether a send may start. The database calls run on the
// leader connection, where a canceled context drops leadership and with it the
// results of the other sends in flight, so they get their own bound.
func (d *Dispatcher) send(cycle, gateway context.Context, inst *claimed, cmd command, generation, epoch int64) (bool, error) {
	if cycle.Err() != nil {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(gateway, recordTimeout)
	defer cancel()
	active := d.ActiveLease(ctx)
	if !active.Active || active.Epoch != epoch || generation != d.leader.Generation() || !inst.validUntil.After(time.Now()) {
		return false, nil
	}
	err := d.leader.Tx(ctx, func(tx leader.DB) error {
		_, err := tx.Exec(ctx, `
			UPDATE jammy.commands SET generation = $1, epoch = $2, sent_at = now()
			WHERE command_id = $3 AND status = 'pending'`, generation, epoch, cmd.id)
		return err
	})
	if err != nil {
		return false, err
	}
	active = d.ActiveLease(ctx)
	if !active.Active || active.Epoch != epoch || generation != d.leader.Generation() || !inst.validUntil.After(time.Now()) {
		return false, nil
	}

	if cycle.Err() != nil {
		return false, nil
	}
	outcome := d.post(gateway, commandBody{
		CommandID: cmd.id, InstructionID: inst.id, AssetID: cmd.assetID, ReductionKW: cmd.reductionKW,
		Generation: generation, Epoch: epoch, ValidUntil: isoformat(inst.validUntil),
	})
	result := outcome.result
	attrs := []attribute.KeyValue{attribute.String("result", result)}
	if result != "acked" {
		// result keeps its values; reason tells the failure class apart.
		attrs = append(attrs, attribute.String("reason", outcome.reason))
		slog.WarnContext(ctx, "Command send failed", "instruction_id", inst.id, "command_id", cmd.id,
			"asset_id", cmd.assetID, "result", result, "reason", outcome.reason, "status_code", outcome.status)
	}
	d.commands.Add(ctx, 1, metric.WithAttributes(attrs...))

	// An unrecorded result means a resend. The send can outlast the first bound.
	ctx, cancelRecord := context.WithTimeout(gateway, recordTimeout)
	defer cancelRecord()

	if !d.leader.IsHeld(ctx) || d.leader.Generation() != generation {
		return false, nil
	}
	err = d.rankingTx(ctx, generation, epoch, func(tx leader.DB) error {
		_, err := tx.Exec(ctx, `
			WITH updated AS (
				UPDATE jammy.commands SET status = $1,
					acked_at = CASE WHEN $1 = 'acked' THEN now() END
				WHERE command_id = $2 AND status = 'pending' AND generation = $3 AND epoch = $4
				RETURNING *
			)
			INSERT INTO jammy.control_events
				(event_type, site_id, instruction_id, generation, epoch, data)
			SELECT 'command.result', $5, instruction_id, generation, epoch,
				jsonb_build_object(
					'command_id', command_id, 'asset_id', asset_id,
					'reduction_kw', reduction_kw::text, 'status', status,
					'sent_at', jammy.rfc3339_ms(sent_at),
					'acked_at', jammy.rfc3339_ms(acked_at)
				)
			FROM updated WHERE $6`,
			result, cmd.id, generation, epoch, d.siteID, d.events)
		return err
	})
	if errors.Is(err, errFenceLost) {
		return false, nil
	}
	return err == nil, err
}

// postOutcome is the result label of one command, plus the failure class
// (4xx, 5xx or transport) and the HTTP status when a response arrived.
type postOutcome struct {
	result, reason string
	status         int
}

// post sends one command and returns its outcome.
func (d *Dispatcher) post(ctx context.Context, body commandBody) postOutcome {
	ctx, span := otel.Tracer("dispatcher").Start(ctx, "POST /v1/commands",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("http.request.method", http.MethodPost), attribute.String("url.full", d.url)))
	defer span.End()

	payload, _ := json.Marshal(body)
	ctx, cancel := context.WithTimeout(ctx, d.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.url, bytes.NewReader(payload))
	if err != nil {
		span.SetStatus(codes.Error, "")
		return postOutcome{result: "error", reason: "transport"}
	}
	req.Header.Set("Content-Type", "application/json")
	propagation.TraceContext{}.Inject(ctx, propagation.HeaderCarrier(req.Header))
	resp, err := d.http.Do(req)
	if err != nil {
		span.SetStatus(codes.Error, "")
		var netErr net.Error
		if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
			return postOutcome{result: "timeout", reason: "transport"}
		}
		return postOutcome{result: "error", reason: "transport"}
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	span.SetAttributes(attribute.Int("http.response.status_code", resp.StatusCode))
	if resp.StatusCode >= 500 {
		span.SetStatus(codes.Error, "")
	}
	status := resp.StatusCode
	reason := strconv.Itoa(status/100) + "xx"
	switch status {
	case http.StatusOK:
		return postOutcome{result: "acked", status: status}
	case http.StatusConflict:
		return postOutcome{result: "stale_epoch", reason: reason, status: status}
	default:
		return postOutcome{result: "error", reason: reason, status: status}
	}
}

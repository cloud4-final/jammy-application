// Package sqsdrain commits SQS instructions before deleting their queue messages.
package sqsdrain

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/instruction"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/leader"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease"
	"github.com/cloud4-final/jammy-application/libs/go/hmacauth"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	// WaitSeconds is the receive long poll agreed with the AWS side (SQS command queue, section 3).
	WaitSeconds = 20
	// ReceiveTimeout is the receiver's HTTP timeout: it must outlast the long poll,
	// or every empty receive fails.
	ReceiveTimeout = (WaitSeconds + 5) * time.Second
	// ValidUntil is the message attribute (Unix seconds) the command router stamps.
	ValidUntil = "valid_until"
	// readyTimeout bounds the readiness probe.
	readyTimeout = time.Second
	// releaseBatch is the most entries one ChangeMessageVisibilityBatch accepts.
	releaseBatch = 10
	// SignedMethod and SignedPath are the request the command router signs: it
	// forwards the same body to instruction-api POST /v1/instructions.
	SignedMethod = "POST"
	SignedPath   = "/v1/instructions"
	// QueuedMaxAge is the router's VALID_SEC: a queued message's signature timestamp
	// may be this many seconds plus HMAC_MAX_SKEW_SECONDS old.
	QueuedMaxAge = 900
)

// resultValues are the jammy_dispatcher_sqs_total result values, exported at 0 from start.
var resultValues = []string{"inserted", "duplicate", "expired", "conflict", "invalid", "error"}

// Receiver long-polls the queue.
type Receiver interface {
	ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, opts ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error)
}

// Queue makes the short queue calls.
type Queue interface {
	DeleteMessage(ctx context.Context, in *sqs.DeleteMessageInput, opts ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error)
	ChangeMessageVisibilityBatch(ctx context.Context, in *sqs.ChangeMessageVisibilityBatchInput, opts ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityBatchOutput, error)
	GetQueueAttributes(ctx context.Context, in *sqs.GetQueueAttributesInput, opts ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error)
}

// Leader runs transactions on the leader connection.
type Leader interface {
	Tx(ctx context.Context, fn func(leader.DB) error) error
}

type Options struct {
	// Auth verifies the router's signature attributes; required.
	Auth *hmacauth.Auth
	// Receiver long-polls; nil uses the Queue, which must then implement Receiver.
	Receiver Receiver
	// ControlEvents writes instruction.received and instruction.status events.
	ControlEvents bool
	SiteID        string
	// Now is the clock for the router valid_until attribute; time.Now by default.
	Now func() time.Time
}

type Drain struct {
	q        Queue
	receiver Receiver
	url      string
	events   bool
	siteID   string
	now      func() time.Time
	counter  metric.Int64Counter
	auth     *hmacauth.Auth
}

func New(q Queue, url string, meter metric.Meter, opts Options) (*Drain, error) {
	counter, err := meter.Int64Counter("jammy_dispatcher_sqs")
	if err != nil {
		return nil, err
	}
	if opts.Auth == nil {
		return nil, errors.New("sqsdrain: no HMAC auth")
	}
	for _, result := range resultValues {
		counter.Add(context.Background(), 0, metric.WithAttributes(attribute.String("result", result)))
	}
	receiver := opts.Receiver
	if receiver == nil {
		r, ok := q.(Receiver)
		if !ok {
			return nil, errors.New("sqsdrain: no receiver")
		}
		receiver = r
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	return &Drain{q: q, receiver: receiver, url: url, events: opts.ControlEvents, siteID: opts.SiteID,
		now: now, counter: counter, auth: opts.Auth}, nil
}

// Ready reports whether the queue answers within one second.
func (d *Drain) Ready(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, readyTimeout)
	defer cancel()
	_, err := d.q.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl: &d.url, AttributeNames: []types.QueueAttributeName{types.QueueAttributeNameQueueArn},
	})
	return err == nil
}

// DrainOnce long-polls one batch and handles it in order while the lease stays active.
// Valid, duplicate and router-expired messages are deleted only after their insert
// commits. Invalid and conflicting messages stay for the queue's redrive policy.
// At the first failure or lease loss the rest of the batch returns to the queue at once.
// It returns false when the receive, an insert or a delete failed. When ctx ends,
// it returns at once and undeleted messages reappear after the visibility timeout.
func (d *Drain) DrainOnce(ctx context.Context, l Leader, active func(context.Context) lease.State) bool {
	if !active(ctx).Active {
		return true
	}
	h := d.auth.Headers()
	out, err := d.receiver.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl: &d.url, MaxNumberOfMessages: 10, WaitTimeSeconds: 20, // WaitSeconds
		MessageAttributeNames: []string{ValidUntil, h.KeyID, h.Timestamp, h.Signature},
	})
	if ctx.Err() != nil {
		return true
	}
	if err != nil {
		d.failed(ctx, err)
		return false
	}
	messages := out.Messages
	ok := true
	releaseFrom := -1
	for i, msg := range messages {
		if !active(ctx).Active {
			releaseFrom = i
			break
		}
		result, err := d.handle(ctx, l, msg)
		if err == nil && (result == "inserted" || result == "duplicate" || result == "expired") {
			if !active(ctx).Active {
				releaseFrom = i
				break
			}
			_, err = d.q.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: &d.url, ReceiptHandle: msg.ReceiptHandle})
		}
		if ctx.Err() != nil {
			return true
		}
		if err != nil {
			// Keep FIFO order: this and later messages wait for redelivery.
			d.failed(ctx, err)
			ok = false
			releaseFrom = i
			break
		}
		d.count(ctx, result)
	}
	if releaseFrom >= 0 {
		d.release(ctx, messages[releaseFrom:])
	}
	return ok
}

func (d *Drain) handle(ctx context.Context, l Leader, msg types.Message) (string, error) {
	body := aws.ToString(msg.Body)
	if d.routerExpired(msg) {
		slog.WarnContext(ctx, "Discarded expired SQS instruction", "instruction_id", instructionID(body))
		return "expired", nil
	}
	if code := d.verify(msg); code != "" {
		// Not deleted: the queue redrives it until the DLQ takes it.
		slog.WarnContext(ctx, "SQS instruction rejected", "message_id", aws.ToString(msg.MessageId),
			"reason", "invalid", "auth_error", code, "instruction_id", instructionID(body))
		return "invalid", nil
	}
	result, err := d.insert(ctx, l, []byte(body))
	if err == nil && (result == "invalid" || result == "conflict") {
		// Neither is deleted: the queue redrives it until the DLQ takes it.
		slog.WarnContext(ctx, "SQS instruction rejected", "message_id", aws.ToString(msg.MessageId),
			"reason", result, "instruction_id", instructionID(body))
	}
	return result, err
}

// verify checks the router's signature attributes against the body. It returns ""
// or a code: missing_signature, bad_signature, unknown_key or stale_timestamp.
func (d *Drain) verify(msg types.Message) string {
	h := d.auth.Headers()
	values := make([]string, 0, 3)
	for _, name := range []string{h.KeyID, h.Timestamp, h.Signature} {
		attr, ok := msg.MessageAttributes[name]
		if !ok || attr.StringValue == nil {
			return "missing_signature"
		}
		values = append(values, *attr.StringValue)
	}
	signed, code := d.auth.ValidateQueued(values[0], values[1], values[2], QueuedMaxAge)
	if code != "" {
		return code
	}
	if !signed.Verify(SignedMethod, SignedPath, []byte(aws.ToString(msg.Body))) {
		return "bad_signature"
	}
	return ""
}

// release makes messages visible again at once, ten per request.
func (d *Drain) release(ctx context.Context, messages []types.Message) {
	for offset := 0; offset < len(messages); offset += releaseBatch {
		chunk := messages[offset:min(offset+releaseBatch, len(messages))]
		entries := make([]types.ChangeMessageVisibilityBatchRequestEntry, len(chunk))
		for i, msg := range chunk {
			entries[i] = types.ChangeMessageVisibilityBatchRequestEntry{
				Id: aws.String(strconv.Itoa(i)), ReceiptHandle: msg.ReceiptHandle, VisibilityTimeout: 0,
			}
		}
		if _, err := d.q.ChangeMessageVisibilityBatch(ctx, &sqs.ChangeMessageVisibilityBatchInput{
			QueueUrl: &d.url, Entries: entries,
		}); err != nil {
			slog.WarnContext(ctx, "SQS visibility reset failed", "error_type", fmt.Sprintf("%T", err), "error", err)
		}
	}
}

// routerExpired reports a valid_until attribute (Unix seconds) in the past.
// A missing or unreadable attribute never expires the message.
func (d *Drain) routerExpired(msg types.Message) bool {
	attr, ok := msg.MessageAttributes[ValidUntil]
	if !ok || attr.StringValue == nil {
		return false
	}
	validUntil, err := strconv.ParseFloat(strings.TrimSpace(*attr.StringValue), 64)
	if err != nil {
		return false
	}
	return validUntil < float64(d.now().UnixNano())/1e9
}

func instructionID(body string) string {
	var fields map[string]any
	if err := json.Unmarshal([]byte(body), &fields); err != nil {
		return "(unreadable body)"
	}
	id, ok := fields["instruction_id"]
	if !ok {
		return "(unreadable body)"
	}
	return fmt.Sprint(id)
}

func (d *Drain) insert(ctx context.Context, l Leader, body []byte) (string, error) {
	inst, err := instruction.Parse(body)
	if err != nil {
		return "invalid", nil
	}
	sum := sha256.Sum256(body)
	digest := hex.EncodeToString(sum[:])
	result := ""
	err = l.Tx(ctx, func(tx leader.DB) error {
		var id string
		err := tx.QueryRow(ctx, `
			WITH inserted AS (
				INSERT INTO jammy.instructions
					(instruction_id,body,body_sha256,target_reduction_kw,valid_from,valid_until,status,source)
				VALUES (
					$1, $2, $3, $4::numeric, $5, $6::timestamptz,
					CASE WHEN $6::timestamptz <= clock_timestamp() THEN 'expired' ELSE 'accepted' END,
					'sqs'
				)
				ON CONFLICT (instruction_id) DO NOTHING RETURNING *
			), event AS (
				INSERT INTO jammy.control_events (event_type, site_id, instruction_id, data)
				SELECT 'instruction.received', $7, instruction_id,
					jsonb_build_object(
						'status', status, 'source', source,
						'target_reduction_kw', target_reduction_kw::text,
						'valid_from', jammy.rfc3339_ms(valid_from),
						'valid_until', jammy.rfc3339_ms(valid_until),
						'routing_keys', $8::text[], 'body_sha256', body_sha256
					)
				FROM inserted WHERE $9
			)
			SELECT instruction_id FROM inserted`,
			inst.ID, body, digest, instruction.FormatKW(inst.TargetMilli), inst.ValidFrom, inst.ValidUntil,
			d.siteID, inst.RoutingKeys, d.events).Scan(&id)
		if err == nil {
			result = "inserted"
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var stored string
		if err := tx.QueryRow(ctx, "SELECT body_sha256 FROM jammy.instructions WHERE instruction_id = $1", inst.ID).Scan(&stored); err != nil {
			return err
		}
		if stored != digest {
			result = "conflict"
			return nil
		}
		result = "duplicate"
		_, err = tx.Exec(ctx, `
			WITH target AS (
				SELECT instruction_id, status FROM jammy.instructions
				WHERE instruction_id = $1 AND status IN ('accepted', 'dispatching')
				  AND valid_until <= clock_timestamp()
				FOR UPDATE
			), updated AS (
				UPDATE jammy.instructions AS i SET status = 'expired'
				FROM target WHERE i.instruction_id = target.instruction_id
				RETURNING i.instruction_id, target.status AS previous_status
			)
			INSERT INTO jammy.control_events (event_type, site_id, instruction_id, data)
			SELECT 'instruction.status', $2, instruction_id,
				jsonb_build_object('status', 'expired', 'previous_status', previous_status)
			FROM updated WHERE $3`, inst.ID, d.siteID, d.events)
		return err
	})
	return result, err
}

func (d *Drain) count(ctx context.Context, result string) {
	d.counter.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func (d *Drain) failed(ctx context.Context, err error) {
	d.count(ctx, "error")
	slog.WarnContext(ctx, "SQS drain failed", "error_type", fmt.Sprintf("%T", err), "error", err)
}

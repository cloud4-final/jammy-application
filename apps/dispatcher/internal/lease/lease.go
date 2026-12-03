// Package lease holds the conditional DynamoDB control-site lease and its epoch.
package lease

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type State struct {
	Active bool
	Epoch  int64
}

// Renewal marks when a successful acquire or renewal started, on the lease clock.
type Renewal struct {
	StartedAt time.Time
}

// Table is the part of the DynamoDB client the lease uses.
type Table interface {
	GetItem(ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
}

type Options struct {
	Holder, KeyName, KeyValue string
	AutoAcquire               bool
	TTL, Renew, Fence         time.Duration
	Clock                     func() time.Time // renewal clock; time.Now by default
}

type Lease struct {
	table                            Table // nil = disabled
	holder, keyName, keyValue        string
	autoAcquire                      bool
	ttl, renew, fence, renewInterval time.Duration
	clock                            func() time.Time

	mu           sync.Mutex // serializes ticks and readiness probes
	renewal      *Renewal
	renewedEpoch *int64
	tickMu       sync.Mutex // guards lastTickAt and renewal for readers outside mu
	lastTickAt   time.Time  // time the last successful tick started
}

// Disabled returns a lease that is always active with epoch 0.
func Disabled() *Lease { return &Lease{} }

func New(table Table, opts Options) *Lease {
	clock := opts.Clock
	if clock == nil {
		clock = time.Now
	}
	return &Lease{
		table: table, holder: opts.Holder, keyName: opts.KeyName, keyValue: opts.KeyValue,
		autoAcquire: opts.AutoAcquire, ttl: opts.TTL, renew: opts.Renew, fence: opts.Fence,
		renewInterval: min(opts.Renew, opts.Fence/2), clock: clock,
	}
}

func (l *Lease) Enabled() bool                { return l.table != nil }
func (l *Lease) Fence() time.Duration         { return l.fence }
func (l *Lease) RenewInterval() time.Duration { return l.renewInterval }

// Renewal returns the latest successful renewal, or nil.
func (l *Lease) Renewal() *Renewal {
	l.tickMu.Lock()
	defer l.tickMu.Unlock()
	return l.renewal
}

func (l *Lease) key() map[string]types.AttributeValue {
	return map[string]types.AttributeValue{l.keyName: &types.AttributeValueMemberS{Value: l.keyValue}}
}

// Tick observes the lease, acquires it when allowed, and renews it when due.
func (l *Lease) Tick(ctx context.Context, force bool) (State, error) {
	if l.table == nil {
		return State{true, 0}, nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	started := time.Now()
	state, err := l.tick(ctx, force)
	if err == nil {
		l.tickMu.Lock()
		l.lastTickAt = started
		l.tickMu.Unlock()
	}
	return state, err
}

func (l *Lease) tick(ctx context.Context, force bool) (State, error) {
	out, err := l.table.GetItem(ctx, &dynamodb.GetItemInput{Key: l.key(), ConsistentRead: boolPtr(true)})
	if err != nil {
		return State{}, err
	}
	now := time.Now().Unix()
	item := out.Item
	epoch := number(item["epoch"])
	if len(item) == 0 {
		if !l.autoAcquire {
			return State{false, epoch}, nil
		}
		renewal := &Renewal{l.clock()}
		acquired, err := l.acquire(ctx, now)
		if isConditionFailed(err) {
			return State{false, epoch}, nil
		}
		if err != nil {
			return State{}, err
		}
		l.renewed(acquired, renewal)
		return State{true, acquired}, nil
	}
	if holder, _ := item["holder"].(*types.AttributeValueMemberS); holder == nil || holder.Value != l.holder {
		return State{false, epoch}, nil
	}
	// A new leader of this site extends the existing lease on its first tick.
	// An expired lease this site still holds is extended under the same epoch:
	// only an operator takes over a lease for another site.
	due := number(item["expires_at"]) <= now || l.renewal == nil ||
		l.clock().Sub(l.renewal.StartedAt) >= l.renewInterval
	if force || l.renewedEpoch == nil || *l.renewedEpoch != epoch || due {
		renewal := &Renewal{l.clock()}
		_, err := l.table.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			Key:                 l.key(),
			UpdateExpression:    strPtr("SET expires_at = :expires"),
			ConditionExpression: strPtr("holder = :holder AND epoch = :epoch"),
			ExpressionAttributeValues: map[string]types.AttributeValue{
				":holder":  &types.AttributeValueMemberS{Value: l.holder},
				":epoch":   num(epoch),
				":expires": num(now + int64(l.ttl/time.Second)),
			},
		})
		if isConditionFailed(err) {
			return State{false, epoch}, nil
		}
		if err != nil {
			return State{}, err
		}
		l.renewed(epoch, renewal)
	}
	return State{true, epoch}, nil
}

func (l *Lease) renewed(epoch int64, renewal *Renewal) {
	l.renewedEpoch = &epoch
	l.tickMu.Lock()
	l.renewal = renewal
	l.tickMu.Unlock()
}

func (l *Lease) acquire(ctx context.Context, now int64) (int64, error) {
	out, err := l.table.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		Key:                      l.key(),
		UpdateExpression:         strPtr("SET holder = :holder, expires_at = :expires ADD epoch :one"),
		ConditionExpression:      strPtr("attribute_not_exists(#key)"),
		ExpressionAttributeNames: map[string]string{"#key": l.keyName},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":holder":  &types.AttributeValueMemberS{Value: l.holder},
			":expires": num(now + int64(l.ttl/time.Second)),
			":one":     num(1),
		},
		ReturnValues: types.ReturnValueUpdatedNew,
	})
	if err != nil {
		return 0, err
	}
	return number(out.Attributes["epoch"]), nil
}

// Ready reports whether DynamoDB answers. During a tick it trusts a recent tick instead.
func (l *Lease) Ready(ctx context.Context) bool {
	if l.table == nil {
		return true
	}
	if !l.mu.TryLock() {
		l.tickMu.Lock()
		last := l.lastTickAt
		l.tickMu.Unlock()
		return !last.IsZero() && time.Since(last) < l.renew
	}
	defer l.mu.Unlock()
	_, err := l.table.GetItem(ctx, &dynamodb.GetItemInput{Key: l.key(), ConsistentRead: boolPtr(true)})
	return err == nil
}

func isConditionFailed(err error) bool {
	var failed *types.ConditionalCheckFailedException
	return errors.As(err, &failed)
}

func number(v types.AttributeValue) int64 {
	n, ok := v.(*types.AttributeValueMemberN)
	if !ok {
		return 0
	}
	i, _ := strconv.ParseInt(n.Value, 10, 64)
	return i
}

func num(i int64) *types.AttributeValueMemberN {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(i, 10)}
}

func strPtr(s string) *string { return &s }
func boolPtr(b bool) *bool    { return &b }

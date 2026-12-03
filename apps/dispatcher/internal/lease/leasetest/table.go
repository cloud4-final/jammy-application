// Package leasetest provides an in-memory lease table for tests.
//
// It evaluates only the two update expressions the lease package sends:
// create when absent, and renew while holder and epoch match.
package leasetest

import (
	"context"
	"errors"
	"strconv"
	"sync"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

const (
	acquireExpr = "SET holder = :holder, expires_at = :expires ADD epoch :one"
	renewExpr   = "SET expires_at = :expires"
)

type Item struct {
	Holder    string
	Epoch     int64
	ExpiresAt int64
}

type Table struct {
	mu       sync.Mutex
	item     *Item
	Err      error                           // returned by every call when set
	OnGet    func(*dynamodb.GetItemInput)    // runs before GetItem answers, without the lock
	OnUpdate func(*dynamodb.UpdateItemInput) // runs before UpdateItem applies, without the lock
	Gets     []*dynamodb.GetItemInput
	Updates  []*dynamodb.UpdateItemInput
}

func (t *Table) Put(item *Item) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if item != nil {
		copied := *item
		item = &copied
	}
	t.item = item
}

func (t *Table) Item() *Item {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.item == nil {
		return nil
	}
	copied := *t.item
	return &copied
}

func (t *Table) GetItem(ctx context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	if t.OnGet != nil {
		t.OnGet(in)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Gets = append(t.Gets, in)
	if t.Err != nil {
		return nil, t.Err
	}
	out := &dynamodb.GetItemOutput{}
	if t.item != nil {
		out.Item = map[string]types.AttributeValue{
			"holder":     &types.AttributeValueMemberS{Value: t.item.Holder},
			"epoch":      num(t.item.Epoch),
			"expires_at": num(t.item.ExpiresAt),
		}
	}
	return out, nil
}

func (t *Table) UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	if t.OnUpdate != nil {
		t.OnUpdate(in)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Updates = append(t.Updates, in)
	if t.Err != nil {
		return nil, t.Err
	}
	values := in.ExpressionAttributeValues
	holder := values[":holder"].(*types.AttributeValueMemberS).Value
	expires := value(values[":expires"])
	switch *in.UpdateExpression {
	case acquireExpr:
		if t.item != nil {
			return nil, &types.ConditionalCheckFailedException{Message: strPtr("The conditional request failed")}
		}
		epoch := int64(1)
		t.item = &Item{Holder: holder, Epoch: epoch, ExpiresAt: expires}
		return &dynamodb.UpdateItemOutput{Attributes: map[string]types.AttributeValue{
			"holder": &types.AttributeValueMemberS{Value: holder}, "epoch": num(epoch), "expires_at": num(expires),
		}}, nil
	case renewExpr:
		if t.item == nil || t.item.Holder != holder || t.item.Epoch != value(values[":epoch"]) {
			return nil, &types.ConditionalCheckFailedException{Message: strPtr("The conditional request failed")}
		}
		t.item.ExpiresAt = expires
		return &dynamodb.UpdateItemOutput{}, nil
	}
	return nil, errors.New("leasetest: unexpected update expression")
}

func num(i int64) *types.AttributeValueMemberN {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(i, 10)}
}

func value(v types.AttributeValue) int64 {
	n, _ := v.(*types.AttributeValueMemberN)
	if n == nil {
		return 0
	}
	i, _ := strconv.ParseInt(n.Value, 10, 64)
	return i
}

func strPtr(s string) *string { return &s }

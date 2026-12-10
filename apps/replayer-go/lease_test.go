package main

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// fakeLease answers GetItem from one item. It has no UpdateItem: the guard must never write.
type fakeLease struct {
	mu     sync.Mutex
	item   map[string]types.AttributeValue
	gets   int
	onGet  func(gets int, item map[string]types.AttributeValue) // runs under the lock
	lastIn *dynamodb.GetItemInput
}

func leaseItem(holder string, epoch, expires int64) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"holder":     &types.AttributeValueMemberS{Value: holder},
		"epoch":      &types.AttributeValueMemberN{Value: strconv.FormatInt(epoch, 10)},
		"expires_at": &types.AttributeValueMemberN{Value: strconv.FormatInt(expires, 10)},
	}
}

func (f *fakeLease) GetItem(_ context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gets++
	f.lastIn = in
	if f.onGet != nil {
		f.onGet(f.gets, f.item)
	}
	return &dynamodb.GetItemOutput{Item: f.item}, nil
}

func guardFor(table leaseReader) *leaseGuard {
	return &leaseGuard{
		table: table, tableName: "lease", holder: "site-a", now: time.Now,
		key: map[string]types.AttributeValue{"lease_id": &types.AttributeValueMemberS{Value: "db-primary"}},
	}
}

func TestLeaseGuard(t *testing.T) {
	future := time.Now().Add(time.Minute).Unix()
	cases := []struct {
		name string
		item map[string]types.AttributeValue
		ok   bool
	}{
		{"held by A", leaseItem("site-a", 3, future), true},
		{"no item", nil, false},
		{"held by B", leaseItem("site-b", 3, future), false},
		{"expired", leaseItem("site-a", 3, time.Now().Unix()), false},
		{"bad expires_at", map[string]types.AttributeValue{
			"holder": &types.AttributeValueMemberS{Value: "site-a"}, "epoch": &types.AttributeValueMemberN{Value: "3"},
			"expires_at": &types.AttributeValueMemberS{Value: "soon"},
		}, false},
		{"missing epoch", map[string]types.AttributeValue{
			"holder": &types.AttributeValueMemberS{Value: "site-a"}, "expires_at": &types.AttributeValueMemberN{Value: "9999999999"},
		}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			table := &fakeLease{item: c.item}
			err := guardFor(table).Check(t.Context())
			if (err == nil) != c.ok || (err != nil && !errors.Is(err, ErrLease)) {
				t.Fatalf("Check = %v, want ok=%v", err, c.ok)
			}
			if !*table.lastIn.ConsistentRead || *table.lastIn.TableName != "lease" {
				t.Fatalf("GetItem input %+v is not a consistent read of the lease table", table.lastIn)
			}
		})
	}
}

func TestLeaseGuardEpochChange(t *testing.T) {
	future := time.Now().Add(time.Minute).Unix()
	table := &fakeLease{item: leaseItem("site-a", 3, future)}
	guard := guardFor(table)
	if err := guard.Check(t.Context()); err != nil {
		t.Fatal(err)
	}
	table.item = leaseItem("site-a", 4, future)
	if err := guard.Check(t.Context()); !errors.Is(err, ErrLease) {
		t.Fatalf("epoch change: Check = %v", err)
	}
}

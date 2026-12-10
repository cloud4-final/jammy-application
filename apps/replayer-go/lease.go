package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// ErrLease stops the replay: Site A does not hold a live lease, so a DR may be in progress.
var ErrLease = errors.New("lease check failed")

type leaseReader interface {
	GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
}

// leaseGuard reads the dispatcher's DynamoDB lease. It never writes: no Tick, no renew.
type leaseGuard struct {
	table     leaseReader
	tableName string
	key       map[string]types.AttributeValue
	holder    string
	epoch     int64 // the epoch seen on the first check; 0 before it
	now       func() time.Time
}

// Check passes only when holder is the expected site, the epoch has not changed
// since the first check and expires_at is in the future.
func (g *leaseGuard) Check(ctx context.Context) error {
	out, err := g.table.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: &g.tableName, Key: g.key, ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return fmt.Errorf("%w: %w", ErrLease, err)
	}
	holder, _ := out.Item["holder"].(*types.AttributeValueMemberS)
	epoch, epochErr := number(out.Item["epoch"])
	expires, expiresErr := number(out.Item["expires_at"])
	switch {
	case out.Item == nil:
		return fmt.Errorf("%w: no lease item", ErrLease)
	case holder == nil || holder.Value != g.holder:
		return fmt.Errorf("%w: holder is not %s", ErrLease, g.holder)
	case epochErr != nil || epoch < 1:
		return fmt.Errorf("%w: invalid epoch", ErrLease)
	case expiresErr != nil:
		return fmt.Errorf("%w: invalid expires_at", ErrLease)
	case expires <= g.now().Unix():
		return fmt.Errorf("%w: lease expired", ErrLease)
	case g.epoch != 0 && epoch != g.epoch:
		return fmt.Errorf("%w: epoch changed from %d to %d", ErrLease, g.epoch, epoch)
	}
	g.epoch = epoch
	return nil
}

func number(v types.AttributeValue) (int64, error) {
	n, ok := v.(*types.AttributeValueMemberN)
	if !ok {
		return 0, errors.New("not a number")
	}
	return strconv.ParseInt(n.Value, 10, 64)
}

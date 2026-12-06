package lease_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease"
)

func testAWS() aws.Config {
	return aws.Config{Region: "ap-northeast-2", Credentials: credentials.NewStaticCredentialsProvider("test", "test", "")}
}

// The real client from NewTable must name the configured table on every call.
func TestNewTableSendsConfiguredTableName(t *testing.T) {
	var mu sync.Mutex
	var calls []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		op := strings.TrimPrefix(r.Header.Get("X-Amz-Target"), "DynamoDB_20120810.")
		if !strings.Contains(string(body), `"TableName":"aws-owned"`) {
			op += " without TableName"
		}
		mu.Lock()
		calls = append(calls, op)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		_, _ = io.WriteString(w, "{}")
	}))
	defer server.Close()
	cfg := lease.Config{Table: "aws-owned", Endpoint: server.URL}
	l := lease.New(cfg.NewTable(testAWS()), options("site-a", true))
	if _, err := l.Tick(context.Background(), false); err != nil { // empty item: GetItem, then acquire
		t.Fatal(err)
	}
	if !l.Ready(context.Background()) {
		t.Fatal("not ready")
	}
	mu.Lock()
	defer mu.Unlock()
	if got := strings.Join(calls, ","); got != "GetItem,UpdateItem,GetItem" {
		t.Fatalf("calls = %s", got)
	}
}

// DynamoDB Local: DISPATCHER_TEST_DYNAMODB names an endpoint, otherwise one
// container starts. The test skips when neither is available.
func dynamoEndpoint(t *testing.T) string {
	t.Helper()
	if endpoint := os.Getenv("DISPATCHER_TEST_DYNAMODB"); endpoint != "" {
		return endpoint
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("no DISPATCHER_TEST_DYNAMODB and no docker")
	}
	out, err := exec.Command("docker", "run", "-d", "-p", "127.0.0.1::8000", "amazon/dynamodb-local:3.3.2").Output()
	if err != nil {
		t.Fatal(err)
	}
	id := strings.TrimSpace(string(out))
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", id).Run() })
	addr, err := exec.Command("docker", "port", id, "8000/tcp").Output()
	if err != nil {
		t.Fatal(err)
	}
	return "http://" + strings.TrimSpace(string(addr))
}

func createDynamoLocalTable(t *testing.T, ctx context.Context, cfg lease.Config) *dynamodb.Client {
	t.Helper()
	client := dynamodb.NewFromConfig(testAWS(), func(o *dynamodb.Options) { o.BaseEndpoint = &cfg.Endpoint })
	key := "lease_id"
	for { // the container needs a moment before it answers
		_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
			TableName:            &cfg.Table,
			AttributeDefinitions: []types.AttributeDefinition{{AttributeName: &key, AttributeType: types.ScalarAttributeTypeS}},
			KeySchema:            []types.KeySchemaElement{{AttributeName: &key, KeyType: types.KeyTypeHash}},
			BillingMode:          types.BillingModePayPerRequest,
		})
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Cleanup(func() {
		_, _ = client.DeleteTable(context.Background(), &dynamodb.DeleteTableInput{TableName: &cfg.Table})
	})
	return client
}

func TestLeaseAgainstDynamoDBLocal(t *testing.T) {
	cfg := lease.Config{Table: fmt.Sprintf("lease-test-%d", time.Now().UnixNano()), Endpoint: dynamoEndpoint(t)}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	createDynamoLocalTable(t, ctx, cfg)
	l := lease.New(cfg.NewTable(testAWS()), options("site-a", true))
	for _, force := range []bool{false, true} { // acquire, then conditional renew
		if state, err := l.Tick(ctx, force); err != nil || state != (lease.State{Active: true, Epoch: 1}) {
			t.Fatalf("force=%v: %+v %v", force, state, err)
		}
	}
	if !l.Ready(ctx) {
		t.Fatal("not ready")
	}
}

func TestSecondHolderIsFencedOnDynamoDBLocal(t *testing.T) {
	cfg := lease.Config{Table: fmt.Sprintf("lease-test-%d", time.Now().UnixNano()), Endpoint: dynamoEndpoint(t)}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	client := createDynamoLocalTable(t, ctx, cfg)
	key := map[string]types.AttributeValue{"lease_id": &types.AttributeValueMemberS{Value: "db-primary"}}

	siteA := lease.New(cfg.NewTable(testAWS()), options("site-a", true))
	if state, err := siteA.Tick(ctx, false); err != nil || state != (lease.State{Active: true, Epoch: 1}) {
		t.Fatalf("site-a acquire: %+v %v", state, err)
	}

	siteB := lease.New(cfg.NewTable(testAWS()), options("site-b", false))
	for _, force := range []bool{true, false} {
		if state, err := siteB.Tick(ctx, force); err != nil || state != (lease.State{Active: false, Epoch: 1}) {
			t.Fatalf("site-b before handover force=%v: %+v %v", force, state, err)
		}
	}
	assertDynamoLeaseHolderEpoch(t, ctx, client, cfg.Table, key, "site-a", 1)

	updateExpression := "SET holder = :holder ADD epoch :one"
	_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:        &cfg.Table,
		Key:              key,
		UpdateExpression: &updateExpression,
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":holder": &types.AttributeValueMemberS{Value: "site-b"},
			":one":    &types.AttributeValueMemberN{Value: "1"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	if state, err := siteA.Tick(ctx, true); err != nil || state != (lease.State{Active: false, Epoch: 2}) {
		t.Fatalf("site-a after handover: %+v %v", state, err)
	}
	if state, err := siteB.Tick(ctx, false); err != nil || state != (lease.State{Active: true, Epoch: 2}) {
		t.Fatalf("site-b after handover: %+v %v", state, err)
	}
	if state, err := siteA.Tick(ctx, false); err != nil || state != (lease.State{Active: false, Epoch: 2}) {
		t.Fatalf("site-a stale tick: %+v %v", state, err)
	}
	assertDynamoLeaseHolderEpoch(t, ctx, client, cfg.Table, key, "site-b", 2)
}

func assertDynamoLeaseHolderEpoch(t *testing.T, ctx context.Context, client *dynamodb.Client, table string, key map[string]types.AttributeValue, holder string, epoch int64) {
	t.Helper()
	consistentRead := true
	out, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &table, Key: key, ConsistentRead: &consistentRead})
	if err != nil {
		t.Fatal(err)
	}
	gotHolder, holderOK := out.Item["holder"].(*types.AttributeValueMemberS)
	gotEpoch, epochOK := out.Item["epoch"].(*types.AttributeValueMemberN)
	wantEpoch := fmt.Sprint(epoch)
	if !holderOK || !epochOK || gotHolder.Value != holder || gotEpoch.Value != wantEpoch {
		t.Fatalf("lease item holder=%v epoch=%v, want holder=%q epoch=%s", out.Item["holder"], out.Item["epoch"], holder, wantEpoch)
	}
}

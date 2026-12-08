package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"reflect"
	"slices"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

type fakeQueues struct {
	t            *testing.T
	dlq, name    string
	fifo, exists bool
	calls        []string
}

func (q *fakeQueues) CreateQueue(_ context.Context, in *sqs.CreateQueueInput, _ ...func(*sqs.Options)) (*sqs.CreateQueueOutput, error) {
	name := aws.ToString(in.QueueName)
	q.calls = append(q.calls, "create "+name)
	expected := map[string]string{}
	if q.fifo {
		expected["FifoQueue"] = "true"
	}
	switch name {
	case q.dlq:
	case q.name:
		q.checkPolicy(in.Attributes)
		expected["RedrivePolicy"] = in.Attributes["RedrivePolicy"]
	default:
		q.t.Fatalf("unexpected queue %s", name)
	}
	if !reflect.DeepEqual(in.Attributes, expected) {
		q.t.Fatalf("attributes %v, want %v", in.Attributes, expected)
	}
	return &sqs.CreateQueueOutput{QueueUrl: aws.String(q.url(name))}, nil
}

func (q *fakeQueues) GetQueueAttributes(_ context.Context, in *sqs.GetQueueAttributesInput, _ ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error) {
	q.calls = append(q.calls, "dlq ARN")
	if aws.ToString(in.QueueUrl) != q.url(q.dlq) || !slices.Equal(in.AttributeNames, []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}) {
		q.t.Fatalf("unexpected DLQ attributes request: %+v", in)
	}
	return &sqs.GetQueueAttributesOutput{Attributes: map[string]string{"QueueArn": q.arn()}}, nil
}

func (q *fakeQueues) GetQueueUrl(_ context.Context, in *sqs.GetQueueUrlInput, _ ...func(*sqs.Options)) (*sqs.GetQueueUrlOutput, error) {
	q.calls = append(q.calls, "get "+aws.ToString(in.QueueName))
	if aws.ToString(in.QueueName) != q.name {
		q.t.Fatalf("unexpected queue name %s", aws.ToString(in.QueueName))
	}
	if !q.exists {
		return nil, &sqstypes.QueueDoesNotExist{}
	}
	return &sqs.GetQueueUrlOutput{QueueUrl: aws.String(q.url(q.name))}, nil
}

func (q *fakeQueues) SetQueueAttributes(_ context.Context, in *sqs.SetQueueAttributesInput, _ ...func(*sqs.Options)) (*sqs.SetQueueAttributesOutput, error) {
	q.calls = append(q.calls, "set "+q.name)
	if aws.ToString(in.QueueUrl) != q.url(q.name) || len(in.Attributes) != 1 {
		q.t.Fatalf("unexpected set attributes: %+v", in)
	}
	q.checkPolicy(in.Attributes)
	return &sqs.SetQueueAttributesOutput{}, nil
}

func (q *fakeQueues) url(name string) string { return "http://localhost:9324/000000000000/" + name }
func (q *fakeQueues) arn() string            { return "arn:aws:sqs:ap-northeast-2:000000000000:" + q.dlq }

func (q *fakeQueues) checkPolicy(attributes map[string]string) {
	q.t.Helper()
	var policy struct {
		ARN   string `json:"deadLetterTargetArn"`
		Count int    `json:"maxReceiveCount"`
	}
	if err := json.Unmarshal([]byte(attributes["RedrivePolicy"]), &policy); err != nil || policy.ARN != q.arn() || policy.Count != 5 {
		q.t.Fatalf("unexpected redrive policy %q (%v)", attributes["RedrivePolicy"], err)
	}
}

func TestQueueUsesMatchingDLQ(t *testing.T) {
	for _, c := range []struct {
		name, dlq    string
		fifo, exists bool
	}{
		{"instructions", "instructions-dlq", false, false},
		{"instructions.fifo", "instructions-dlq.fifo", true, false},
		{"instructions", "instructions-dlq", false, true},
	} {
		t.Run(fmt.Sprintf("%s/existing=%t", c.name, c.exists), func(t *testing.T) {
			fake := &fakeQueues{t: t, name: c.name, dlq: c.dlq, fifo: c.fifo, exists: c.exists}
			if err := createQueue(t.Context(), fake, c.name); err != nil {
				t.Fatal(err)
			}
			last := "create " + c.name
			if c.exists {
				last = "set " + c.name
			}
			want := []string{"create " + c.dlq, "dlq ARN", "get " + c.name, last}
			if !slices.Equal(fake.calls, want) {
				t.Fatalf("calls %v, want %v", fake.calls, want)
			}
		})
	}
}

type fakeTables struct {
	t          *testing.T
	table, key string
	creates    []error
	statuses   []ddbtypes.TableStatus
}

func (d *fakeTables) CreateTable(_ context.Context, in *dynamodb.CreateTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error) {
	want := &dynamodb.CreateTableInput{
		TableName: &d.table, AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: &d.key, AttributeType: ddbtypes.ScalarAttributeTypeS}},
		KeySchema: []ddbtypes.KeySchemaElement{{AttributeName: &d.key, KeyType: ddbtypes.KeyTypeHash}}, BillingMode: ddbtypes.BillingModePayPerRequest,
	}
	if !reflect.DeepEqual(in, want) || len(d.creates) == 0 {
		d.t.Fatalf("unexpected CreateTable: %+v", in)
	}
	err := d.creates[0]
	d.creates = d.creates[1:]
	return &dynamodb.CreateTableOutput{}, err
}

func (d *fakeTables) DescribeTable(_ context.Context, in *dynamodb.DescribeTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error) {
	if aws.ToString(in.TableName) != d.table || len(d.statuses) == 0 {
		d.t.Fatalf("unexpected DescribeTable: %+v", in)
	}
	status := d.statuses[0]
	d.statuses = d.statuses[1:]
	if status == "" {
		return nil, &ddbtypes.ResourceNotFoundException{}
	}
	return &dynamodb.DescribeTableOutput{Table: &ddbtypes.TableDescription{
		TableName: &d.table, TableStatus: status, KeySchema: []ddbtypes.KeySchemaElement{{AttributeName: &d.key, KeyType: ddbtypes.KeyTypeHash}},
	}}, nil
}

type fakeStorage struct{ t *testing.T }

func (s fakeStorage) CreateBucket(_ context.Context, in *s3.CreateBucketInput, _ ...func(*s3.Options)) (*s3.CreateBucketOutput, error) {
	if aws.ToString(in.Bucket) != bucket || in.CreateBucketConfiguration.LocationConstraint != region {
		s.t.Fatalf("unexpected bucket request: %+v", in)
	}
	return &s3.CreateBucketOutput{}, nil
}
func (s fakeStorage) ListObjectsV2(_ context.Context, in *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	if aws.ToString(in.Bucket) != bucket || aws.ToInt32(in.MaxKeys) != 1 {
		s.t.Fatalf("unexpected bucket list request: %+v", in)
	}
	return &s3.ListObjectsV2Output{}, nil
}

func TestInitReconcilesDynamoDBTable(t *testing.T) {
	const active = ddbtypes.TableStatusActive
	const creating = ddbtypes.TableStatusCreating
	for _, c := range []struct {
		name     string
		creates  []error
		statuses []ddbtypes.TableStatus
		custom   bool
	}{
		{"read timeout after create", []error{context.DeadlineExceeded}, []ddbtypes.TableStatus{creating, active, active}, false},
		{"connect timeout after create", []error{&net.OpError{Op: "dial", Err: context.DeadlineExceeded}}, []ddbtypes.TableStatus{creating, active, active}, false},
		{"read timeout before create", []error{context.DeadlineExceeded, nil}, []ddbtypes.TableStatus{"", active, active}, false},
		{"wait for ACTIVE", []error{nil}, []ddbtypes.TableStatus{creating, active, active}, false},
		{"concurrent create", []error{&ddbtypes.ResourceInUseException{}}, []ddbtypes.TableStatus{creating, active, active}, false},
		{"custom key", []error{nil}, []ddbtypes.TableStatus{active, active}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			table, key := defaultTable, defaultKey
			if c.custom {
				table, key = "custom-lease", "lease_name"
			}
			d := &fakeTables{t: t, table: table, key: key, creates: c.creates, statuses: c.statuses}
			q := &fakeQueues{t: t, name: queue, dlq: queue + "-dlq", exists: true}
			var out bytes.Buffer
			if err := run(t.Context(), &out, "init", table, key, fakeStorage{t}, q, d); err != nil {
				t.Fatal(err)
			}
			want := fmt.Sprintf("PASS: S3 bucket jammy-local is listable\nPASS: SQS queue jammy-instructions exists\nPASS: DynamoDB table %s is active with the %s key\n", table, key)
			if out.String() != want || len(d.creates) != 0 || len(d.statuses) != 0 {
				t.Fatalf("output %q, want %q; unused stub operations: %d CreateTable, %d DescribeTable", out.String(), want, len(d.creates), len(d.statuses))
			}
		})
	}
}

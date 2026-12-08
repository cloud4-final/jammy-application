// Command aws initializes and checks the AWS-compatible Compose resources.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

const (
	region       = "ap-northeast-2"
	bucket       = "jammy-local"
	queue        = "jammy-instructions"
	defaultTable = "jammy-site-lease"
	defaultKey   = "lease_id"
)

func main() {
	if len(os.Args) != 2 || (os.Args[1] != "init" && os.Args[1] != "check") {
		fmt.Fprintln(os.Stderr, "Usage: aws init|check")
		os.Exit(2)
	}
	cfg := aws.Config{
		Region: region, Credentials: credentials.NewStaticCredentialsProvider("jammy", "jammy", ""),
		HTTPClient: &http.Client{
			Timeout:   5 * time.Second,
			Transport: &http.Transport{DialContext: (&net.Dialer{Timeout: 2 * time.Second}).DialContext, ResponseHeaderTimeout: 3 * time.Second},
		},
		Retryer: func() aws.Retryer { return aws.NopRetryer{} },
	}
	store := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(env("LOCAL_S3_ENDPOINT", "http://seaweedfs:8333"))
		o.UsePathStyle = true
	})
	queues := sqs.NewFromConfig(cfg, func(o *sqs.Options) {
		o.BaseEndpoint = aws.String(env("LOCAL_SQS_ENDPOINT", "http://elasticmq:9324"))
	})
	tables := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) {
		o.BaseEndpoint = aws.String(env("LOCAL_DYNAMODB_ENDPOINT", "http://dynamodb-local:8000"))
	})
	err := run(context.Background(), os.Stdout, os.Args[1], env("LEASE_TABLE", defaultTable), env("LEASE_KEY_NAME", defaultKey), store, queues, tables)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func env(name, fallback string) string {
	if value, ok := os.LookupEnv(name); ok {
		return value
	}
	return fallback
}

type storage interface {
	CreateBucket(context.Context, *s3.CreateBucketInput, ...func(*s3.Options)) (*s3.CreateBucketOutput, error)
	ListObjectsV2(context.Context, *s3.ListObjectsV2Input, ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
}
type queues interface {
	CreateQueue(context.Context, *sqs.CreateQueueInput, ...func(*sqs.Options)) (*sqs.CreateQueueOutput, error)
	GetQueueAttributes(context.Context, *sqs.GetQueueAttributesInput, ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error)
	GetQueueUrl(context.Context, *sqs.GetQueueUrlInput, ...func(*sqs.Options)) (*sqs.GetQueueUrlOutput, error)
	SetQueueAttributes(context.Context, *sqs.SetQueueAttributesInput, ...func(*sqs.Options)) (*sqs.SetQueueAttributesOutput, error)
}
type tables interface {
	CreateTable(context.Context, *dynamodb.CreateTableInput, ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error)
	DescribeTable(context.Context, *dynamodb.DescribeTableInput, ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error)
}

func run(ctx context.Context, out io.Writer, action, table, key string, store storage, sqsClient queues, ddb tables) error {
	if action == "init" {
		if err := retry(ctx, time.Second, func(ctx context.Context) error {
			_, err := store.CreateBucket(ctx, &s3.CreateBucketInput{
				Bucket: aws.String(bucket), CreateBucketConfiguration: &s3types.CreateBucketConfiguration{LocationConstraint: region},
			})
			var owned *s3types.BucketAlreadyOwnedByYou
			if errors.As(err, &owned) {
				return nil
			}
			return err
		}); err != nil {
			return err
		}
		if err := retry(ctx, time.Second, func(ctx context.Context) error { return createQueue(ctx, sqsClient, queue) }); err != nil {
			return err
		}
		if err := retry(ctx, time.Second, func(ctx context.Context) error { return createTable(ctx, ddb, table, key) }); err != nil {
			return err
		}
		wait := dynamodb.NewTableExistsWaiter(ddb, func(o *dynamodb.TableExistsWaiterOptions) { o.MinDelay = time.Second; o.MaxDelay = time.Second })
		if err := wait.Wait(ctx, &dynamodb.DescribeTableInput{TableName: &table}, time.Minute); err != nil {
			return err
		}
	}

	if _, err := store.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), MaxKeys: aws.Int32(1)}); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "PASS: S3 bucket %s is listable\n", bucket)
	if _, err := sqsClient.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String(queue)}); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "PASS: SQS queue %s exists\n", queue)
	result, err := ddb.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &table})
	if err != nil {
		return err
	}
	desc := result.Table
	if desc == nil || desc.TableStatus != ddbtypes.TableStatusActive || len(desc.KeySchema) != 1 ||
		aws.ToString(desc.KeySchema[0].AttributeName) != key || desc.KeySchema[0].KeyType != ddbtypes.KeyTypeHash {
		return fmt.Errorf("FAIL: unexpected status or key schema for %s", table)
	}
	_, _ = fmt.Fprintf(out, "PASS: DynamoDB table %s is active with the %s key\n", table, key)
	return nil
}

func retry(ctx context.Context, interval time.Duration, operation func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for {
		err := operation(ctx)
		if err == nil {
			return nil
		}
		var httpError interface{ HTTPStatusCode() int }
		var networkError net.Error
		if !errors.As(err, &networkError) && (!errors.As(err, &httpError) || httpError.HTTPStatusCode() < 500) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(interval):
		}
	}
}

func createQueue(ctx context.Context, client queues, name string) error {
	attributes := make(map[string]string)
	dlqName := name + "-dlq"
	if strings.HasSuffix(name, ".fifo") {
		attributes["FifoQueue"] = "true"
		dlqName = strings.TrimSuffix(name, ".fifo") + "-dlq.fifo"
	}
	dlq, err := client.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: &dlqName, Attributes: attributes})
	if err != nil {
		return err
	}
	attrs, err := client.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: dlq.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
	if err != nil {
		return err
	}
	policy, err := json.Marshal(struct {
		ARN   string `json:"deadLetterTargetArn"`
		Count int    `json:"maxReceiveCount"`
	}{attrs.Attributes["QueueArn"], 5})
	if err != nil {
		return err
	}
	redrive := map[string]string{"RedrivePolicy": string(policy)}
	actual, err := client.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: &name})
	var missing *sqstypes.QueueDoesNotExist
	switch {
	case errors.As(err, &missing):
		attributes["RedrivePolicy"] = string(policy)
		_, err = client.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: &name, Attributes: attributes})
	case err == nil:
		_, err = client.SetQueueAttributes(ctx, &sqs.SetQueueAttributesInput{QueueUrl: actual.QueueUrl, Attributes: redrive})
	}
	return err
}

func createTable(ctx context.Context, client tables, table, key string) error {
	_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: &table, AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: &key, AttributeType: ddbtypes.ScalarAttributeTypeS}},
		KeySchema: []ddbtypes.KeySchemaElement{{AttributeName: &key, KeyType: ddbtypes.KeyTypeHash}}, BillingMode: ddbtypes.BillingModePayPerRequest,
	})
	var existing *ddbtypes.ResourceInUseException
	if errors.As(err, &existing) {
		return nil
	}
	var timeout net.Error
	if errors.As(err, &timeout) && timeout.Timeout() {
		_, checkErr := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &table})
		var missing *ddbtypes.ResourceNotFoundException
		if !errors.As(checkErr, &missing) {
			return checkErr
		}
	}
	return err
}

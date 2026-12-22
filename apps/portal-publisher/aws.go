package main

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/cloud4-final/jammy-application/libs/go/config"
)

type awsPortalSettings struct {
	bucket, region, profile, table, holder string
}

func (cfg *awsPortalSettings) load() error {
	for _, entry := range []struct {
		name, fallback string
		dest           *string
	}{
		{"PORTAL_AWS_BUCKET", "", &cfg.bucket},
		{"PORTAL_AWS_REGION", "ap-northeast-2", &cfg.region},
		{"PORTAL_AWS_PROFILE", "", &cfg.profile},
		{"PORTAL_AWS_LEASE_TABLE", "jammy-lease", &cfg.table},
		{"PORTAL_AWS_LEASE_HOLDER", "", &cfg.holder},
	} {
		val, err := config.Lookup(entry.name, entry.fallback)
		if err != nil {
			return err
		}
		*entry.dest = val
	}
	if cfg.bucket != "" && (cfg.profile == "" || cfg.table == "" || (cfg.holder != "A" && cfg.holder != "B")) {
		return errors.New("AWS portal publishing requires a profile, lease table and holder A or B")
	}
	return nil
}

func (cfg awsPortalSettings) clients(ctx context.Context) (*s3.Client, *dynamodb.Client, error) {
	sdk, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion(cfg.region), awsconfig.WithSharedConfigProfile(cfg.profile))
	if err != nil {
		return nil, nil, err
	}
	sdk.HTTPClient = awshttp.NewBuildableClient()
	sdk.ConfigSources = nil
	return s3.NewFromConfig(sdk, func(o *s3.Options) {
			o.BaseEndpoint = nil
			o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		}), dynamodb.NewFromConfig(sdk, func(o *dynamodb.Options) {
			o.BaseEndpoint = nil
		}), nil
}

func (cfg awsPortalSettings) epoch(ddb *dynamodb.Client) func(context.Context) (int64, error) {
	return func(ctx context.Context) (int64, error) {
		out, err := ddb.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: aws.String(cfg.table), ConsistentRead: aws.Bool(true),
			Key: map[string]types.AttributeValue{"lease_id": &types.AttributeValueMemberS{Value: "db-primary"}},
		})
		if err != nil {
			return 0, err
		}
		holder, _ := out.Item["holder"].(*types.AttributeValueMemberS)
		if holder == nil || holder.Value != cfg.holder || itemNumber(out.Item["expires_at"]) <= time.Now().Unix() {
			return 0, nil
		}
		epoch := itemNumber(out.Item["epoch"])
		if epoch <= 0 {
			return 0, errors.New("invalid portal lease epoch")
		}
		return epoch, nil
	}
}

func itemNumber(value types.AttributeValue) int64 {
	if n, ok := value.(*types.AttributeValueMemberN); ok {
		v, _ := strconv.ParseInt(n.Value, 10, 64)
		return v
	}
	return 0
}

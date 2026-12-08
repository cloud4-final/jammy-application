package main

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/cloud4-final/jammy-application/libs/go/natsx"
	"github.com/cloud4-final/jammy-application/libs/go/s3x"
)

type secondarySettings struct {
	endpoint, region, bucket, prefix string
	storageClass                     types.StorageClass
	stream, subject                  string
	pathStyle                        bool
	maxBytes, cacheBytes             int64
	concurrency                      int
}

func (cfg *settings) loadSecondary() error {
	key, err := config.Lookup("S3_PRIMARY_ACCESS_KEY_ID", "")
	if err != nil {
		return err
	}
	secret, err := config.Lookup("S3_PRIMARY_SECRET_ACCESS_KEY", "")
	if err != nil {
		return err
	}
	if (key == "") != (secret == "") {
		return errors.New("S3_PRIMARY_ACCESS_KEY_ID and S3_PRIMARY_SECRET_ACCESS_KEY must be set together")
	}
	if key != "" {
		cfg.primaryCredentials = credentials.NewStaticCredentialsProvider(key, secret, "")
	}
	value, err := config.Lookup("ARCHIVE_SECONDARY_ENABLED", "false")
	if err != nil {
		return err
	}
	enabled, err := config.ParseBool(value)
	if err != nil {
		return fmt.Errorf("invalid ARCHIVE_SECONDARY_ENABLED: %w", err)
	}
	if !enabled {
		return nil
	}
	if cfg.primaryCredentials == nil {
		return errors.New("S3_PRIMARY_ACCESS_KEY_ID and S3_PRIMARY_SECRET_ACCESS_KEY are required when ARCHIVE_SECONDARY_ENABLED is true")
	}

	s := &secondarySettings{subject: "archive.secondary." + cfg.SiteID}
	var storage, pathStyle, concurrency string
	for _, item := range []struct {
		name, fallback string
		dest           *string
	}{
		{"S3_SECONDARY_ENDPOINT", "", &s.endpoint},
		{"S3_SECONDARY_REGION", "", &s.region},
		{"S3_SECONDARY_BUCKET", "", &s.bucket},
		{"S3_SECONDARY_PREFIX", cfg.s3Prefix, &s.prefix},
		{"S3_SECONDARY_FORCE_PATH_STYLE", "false", &pathStyle},
		{"S3_SECONDARY_STORAGE_CLASS", "STANDARD", &storage},
		{"ARCHIVE_SECONDARY_STREAM", "archive-secondary-" + cfg.SiteID, &s.stream},
		{"ARCHIVE_SECONDARY_CONCURRENCY", "2", &concurrency},
	} {
		*item.dest, err = config.Lookup(item.name, item.fallback)
		if err != nil {
			return err
		}
	}
	if strings.TrimSpace(s.region) == "" || strings.TrimSpace(s.bucket) == "" {
		return errors.New("S3_SECONDARY_REGION and S3_SECONDARY_BUCKET are required")
	}
	if s.endpoint != "" {
		u, err := url.Parse(s.endpoint)
		if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return errors.New("invalid S3_SECONDARY_ENDPOINT")
		}
	}
	s.prefix = s3x.NormalizePrefix(s.prefix)
	s.pathStyle, err = config.ParseBool(pathStyle)
	if err != nil {
		return fmt.Errorf("invalid S3_SECONDARY_FORCE_PATH_STYLE: %w", err)
	}
	s.storageClass = types.StorageClass(storage)
	if !slices.Contains(s.storageClass.Values(), s.storageClass) {
		return errors.New("invalid S3_SECONDARY_STORAGE_CLASS")
	}
	if s.stream == "" || strings.ContainsAny(s.stream, ".*>/\\ \t\r\n") {
		return errors.New("invalid ARCHIVE_SECONDARY_STREAM")
	}
	if strings.ContainsAny(cfg.SiteID, ".*> \t\r\n") {
		return errors.New("SITE_ID must be one JetStream subject token when secondary archiving is enabled")
	}
	s.concurrency, err = strconv.Atoi(concurrency)
	if err != nil || s.concurrency < 1 {
		return errors.New("ARCHIVE_SECONDARY_CONCURRENCY must be positive")
	}
	for _, item := range []struct {
		name, fallback string
		dest           *int64
	}{
		{"ARCHIVE_SECONDARY_MAX_BYTES", "1GiB", &s.maxBytes},
		{"ARCHIVE_SECONDARY_CACHE_BYTES", "256MiB", &s.cacheBytes},
	} {
		value, err := config.Lookup(item.name, item.fallback)
		if err != nil {
			return err
		}
		*item.dest, err = config.ParseSize(value)
		if err != nil {
			return fmt.Errorf("invalid %s: %w", item.name, err)
		}
	}
	if s.maxBytes == 0 {
		return errors.New("ARCHIVE_SECONDARY_MAX_BYTES must be positive")
	}
	if cfg.PipelineMode == "direct-db" {
		address, err := config.Lookup("NATS_URL", "")
		if err != nil {
			return err
		}
		if address == "" {
			return errors.New("NATS_URL is required when secondary archiving is enabled")
		}
		if err := natsx.ValidateURL(address); err != nil {
			return err
		}
	}
	cfg.secondary = s
	return nil
}

func (cfg settings) primaryClient(ctx context.Context) (*s3.Client, error) {
	var options []func(*awsconfig.LoadOptions) error
	if cfg.primaryCredentials != nil {
		options = append(options, awsconfig.WithCredentialsProvider(cfg.primaryCredentials))
	}
	client, err := s3x.New(ctx, options...)
	if err != nil {
		return nil, err
	}
	opts := client.Options()
	opts.Retryer = aws.NopRetryer{}
	return s3.New(withResponseHeaderTimeout(opts, s3ResponseHeaderTimeout)), nil
}

func (cfg secondarySettings) client(ctx context.Context) (*s3.Client, error) {
	sdk, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(cfg.region),
		// AWS_CA_BUNDLE trusts Garage only. Keep it away from STS too.
		awsconfig.WithWebIdentityRoleCredentialOptions(func(o *stscreds.WebIdentityRoleOptions) {
			if client, ok := o.Client.(*sts.Client); ok {
				opts := client.Options()
				opts.HTTPClient = awshttp.NewBuildableClient()
				o.Client = sts.New(opts)
			}
		}))
	if err != nil {
		return nil, err
	}
	return s3.NewFromConfig(sdk, func(opts *s3.Options) {
		opts.BaseEndpoint = nil
		if cfg.endpoint != "" {
			opts.BaseEndpoint = aws.String(cfg.endpoint)
		}
		opts.UsePathStyle = cfg.pathStyle
		opts.HTTPClient = awshttp.NewBuildableClient() // Use public roots even when AWS_CA_BUNDLE configures Garage.
		opts.Retryer = aws.NopRetryer{}
		opts.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		*opts = withResponseHeaderTimeout(*opts, s3ResponseHeaderTimeout)
	}), nil
}

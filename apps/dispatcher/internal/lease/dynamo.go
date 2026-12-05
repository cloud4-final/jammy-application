package lease

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/cloud4-final/jammy-application/libs/go/config"
)

// Config is the validated lease environment.
type Config struct {
	Mode     string // "dynamodb" or "disabled"
	Table    string
	Endpoint string
	Options
}

// LoadConfig reads SITE_ID, LEASE_* and DYNAMODB_ENDPOINT without contacting AWS.
func LoadConfig() (Config, error) {
	mode, err := config.Lookup("LEASE_MODE", "")
	if err != nil {
		return Config{}, err
	}
	switch mode {
	case "":
		return Config{}, errors.New("LEASE_MODE is required")
	case "disabled":
		return Config{Mode: mode}, nil
	case "dynamodb":
	default:
		return Config{}, errors.New("invalid LEASE_MODE")
	}
	cfg := Config{Mode: mode}
	siteID, err := required("SITE_ID", "")
	if err != nil {
		return Config{}, err
	}
	if cfg.Table, err = required("LEASE_TABLE", ""); err != nil {
		return Config{}, err
	}
	auto, err := required("LEASE_AUTO_ACQUIRE", "")
	if err != nil {
		return Config{}, err
	}
	if cfg.AutoAcquire, err = config.ParseBool(auto); err != nil {
		return Config{}, errors.New("invalid LEASE_AUTO_ACQUIRE")
	}
	if cfg.TTL, err = seconds("LEASE_TTL_SECONDS", "15"); err != nil {
		return Config{}, err
	}
	if cfg.Renew, err = seconds("LEASE_RENEW_SECONDS", "5"); err != nil {
		return Config{}, err
	}
	if cfg.Renew >= cfg.TTL {
		return Config{}, errors.New("LEASE_RENEW_SECONDS must be positive and less than LEASE_TTL_SECONDS")
	}
	if cfg.Fence, err = seconds("LEASE_FENCE_SECONDS", "10"); err != nil {
		return Config{}, err
	}
	if cfg.Fence >= cfg.TTL {
		return Config{}, errors.New("LEASE_FENCE_SECONDS must be less than LEASE_TTL_SECONDS")
	}
	if cfg.Holder, err = required("LEASE_HOLDER", siteID); err != nil {
		return Config{}, err
	}
	if cfg.KeyName, err = required("LEASE_KEY_NAME", "lease_id"); err != nil {
		return Config{}, err
	}
	if cfg.KeyValue, err = required("LEASE_KEY_VALUE", "db-primary"); err != nil {
		return Config{}, err
	}
	if cfg.Endpoint, err = config.Lookup("DYNAMODB_ENDPOINT", ""); err != nil {
		return Config{}, err
	}
	if cfg.Endpoint != "" && !HTTPURL(cfg.Endpoint) {
		return Config{}, errors.New("invalid DYNAMODB_ENDPOINT")
	}
	return cfg, nil
}

// NewTable builds the DynamoDB client for the configured endpoint and table.
func (c Config) NewTable(awsCfg aws.Config) Table {
	return boundTable{name: c.Table, client: dynamodb.NewFromConfig(awsCfg, func(o *dynamodb.Options) {
		if c.Endpoint != "" {
			o.BaseEndpoint = &c.Endpoint
		}
	})}
}

// boundTable names the configured table on every call; Lease leaves TableName unset.
type boundTable struct {
	client Table
	name   string
}

func (t boundTable) GetItem(ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	bound := *in
	bound.TableName = &t.name
	return t.client.GetItem(ctx, &bound, opts...)
}

func (t boundTable) UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	bound := *in
	bound.TableName = &t.name
	return t.client.UpdateItem(ctx, &bound, opts...)
}

// HTTPURL reports an absolute http or https URL.
func HTTPURL(value string) bool {
	parsed, err := url.Parse(value)
	return err == nil && parsed.Host != "" && (parsed.Scheme == "http" || parsed.Scheme == "https")
}

func required(name, fallback string) (string, error) {
	value, err := config.Lookup(name, fallback)
	if err != nil {
		return "", err
	}
	if value == "" {
		return "", fmt.Errorf("%s is required", name)
	}
	return value, nil
}

func seconds(name, fallback string) (time.Duration, error) {
	value, err := config.Lookup(name, fallback)
	if err != nil {
		return 0, err
	}
	d, err := config.ParseDuration(name, value)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("invalid %s", name)
	}
	return d, nil
}

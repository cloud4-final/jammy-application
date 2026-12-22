package publish

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"go.opentelemetry.io/otel/metric"
)

type AWSStore interface {
	Store
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
}

type AWSTarget struct {
	store          AWSStore
	bucket, prefix string
	epoch          func(context.Context) (int64, error)
	counter        metric.Int64Counter
}

func NewAWS(store AWSStore, bucket, prefix string, epoch func(context.Context) (int64, error), counter metric.Int64Counter) *AWSTarget {
	return &AWSTarget{store, bucket, strings.Trim(prefix, "/"), epoch, counter}
}

type watermark struct {
	Epoch int64     `json:"epoch"`
	AsOf  time.Time `json:"as_of"`
}

func (a *AWSTarget) upload(ctx context.Context, tenants []TenantView, minute time.Time) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	epoch, err := a.epoch(ctx)
	if err != nil {
		return "error", err
	}
	if epoch == 0 {
		return "skipped", nil
	}
	result := "skipped"
	for _, tenant := range tenants {
		key := tenant.TenantID
		if a.prefix != "" {
			key = a.prefix + "/" + key
		}
		mark := watermark{epoch, minute}
		body, err := encode(struct {
			TenantView
			watermark
		}{tenant, mark})
		if err != nil {
			return "error", err
		}
		written, err := a.publishTenant(ctx, key, mark, body)
		if err != nil {
			return "error", err
		}
		if written {
			result = "ok"
		}
	}
	return result, nil
}

func (a *AWSTarget) publishTenant(ctx context.Context, key string, mark watermark, body []byte) (bool, error) {
	latest := key + "/latest.json"
	history := key + "/1m/" + mark.AsOf.UTC().Format("200601021504") + ".json"
	for range 4 {
		etag, previous, err := a.readLatest(ctx, latest)
		if err != nil {
			return false, err
		}
		if mark.Epoch < previous.Epoch || mark.AsOf.Before(previous.AsOf) {
			return false, nil
		}
		epoch, err := a.epoch(ctx)
		if err != nil || epoch != mark.Epoch {
			return false, err
		}
		if err := a.putConditional(ctx, history, nil, body); err != nil && !awsStatus(err, 412, "PreconditionFailed") {
			if awsStatus(err, 409, "ConditionalRequestConflict") {
				continue
			}
			return false, err
		}
		epoch, err = a.epoch(ctx)
		if err != nil || epoch != mark.Epoch {
			return false, err
		}
		err = a.putConditional(ctx, latest, etag, body)
		switch {
		case err == nil:
			return true, nil
		case awsStatus(err, 409, "ConditionalRequestConflict"), awsStatus(err, 412, "PreconditionFailed"):
			continue
		default:
			return false, err
		}
	}
	return false, errors.New("portal latest conditional write exhausted retries")
}

func (a *AWSTarget) readLatest(ctx context.Context, key string) (*string, watermark, error) {
	var mark watermark
	out, err := a.store.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(a.bucket), Key: aws.String(key)})
	if awsStatus(err, 404, "NoSuchKey") {
		return nil, mark, nil
	}
	if err != nil {
		return nil, mark, err
	}
	defer func() { _ = out.Body.Close() }()
	if err := json.NewDecoder(out.Body).Decode(&mark); err != nil {
		return nil, mark, err
	}
	if aws.ToString(out.ETag) == "" || mark.Epoch <= 0 || mark.AsOf.IsZero() {
		return nil, mark, fmt.Errorf("invalid watermark for %s", key)
	}
	return out.ETag, mark, nil
}

func (a *AWSTarget) putConditional(ctx context.Context, key string, etag *string, body []byte) error {
	in := &s3.PutObjectInput{Bucket: aws.String(a.bucket), Key: aws.String(key), Body: bytes.NewReader(body),
		ContentType: aws.String("application/json"), IfMatch: etag}
	if etag == nil {
		in.IfNoneMatch = aws.String("*")
	}
	_, err := a.store.PutObject(ctx, in)
	return err
}

func awsStatus(err error, status int, code string) bool {
	var response *smithyhttp.ResponseError
	var api smithy.APIError
	return (errors.As(err, &response) && response.HTTPStatusCode() == status) ||
		(errors.As(err, &api) && api.ErrorCode() == code)
}

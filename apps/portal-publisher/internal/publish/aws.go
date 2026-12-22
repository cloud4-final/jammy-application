package publish

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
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
	initialize     func(context.Context) (AWSStore, func(context.Context) (int64, error), error)
}

func NewAWS(store AWSStore, bucket, prefix string, epoch func(context.Context) (int64, error), counter metric.Int64Counter) *AWSTarget {
	return &AWSTarget{store: store, bucket: bucket, prefix: strings.Trim(prefix, "/"), epoch: epoch, counter: counter}
}

func NewLazyAWS(bucket, prefix string, connect func(context.Context) (AWSStore, func(context.Context) (int64, error), error), counter metric.Int64Counter) *AWSTarget {
	target := NewAWS(nil, bucket, prefix, nil, counter)
	target.initialize = connect
	return target
}

type watermark struct {
	Epoch int64     `json:"epoch"`
	AsOf  time.Time `json:"as_of"`
}

func (a *AWSTarget) upload(ctx context.Context, tenants []TenantView, minute time.Time) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	if a.initialize != nil {
		store, epoch, err := a.initialize(ctx)
		if err != nil {
			return "error", err
		}
		a.store, a.epoch, a.initialize = store, epoch, nil
	}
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
		etag, previous, current, err := a.readLatest(ctx, latest)
		if err != nil {
			return false, err
		}
		if mark.Epoch < previous.Epoch || (mark.Epoch == previous.Epoch && mark.AsOf.Before(previous.AsOf)) {
			return false, nil
		}
		epoch, err := a.epoch(ctx)
		if err != nil || epoch != mark.Epoch {
			return false, err
		}
		if mark.AsOf.Before(previous.AsOf) {
			err = a.claim(ctx, latest, etag, current, mark.Epoch)
			if awsStatus(err, 409, "ConditionalRequestConflict") || awsStatus(err, 412, "PreconditionFailed") {
				continue
			}
			return false, err
		}
		err = a.putConditional(ctx, latest, etag, body)
		switch {
		case err == nil:
			epoch, err := a.epoch(ctx)
			if err != nil || epoch != mark.Epoch {
				return false, err
			}
			err = a.putConditional(ctx, history, nil, body)
			if err == nil || awsStatus(err, 412, "PreconditionFailed") {
				return true, nil
			}
			if awsStatus(err, 409, "ConditionalRequestConflict") {
				continue
			}
			return false, err
		case awsStatus(err, 409, "ConditionalRequestConflict"), awsStatus(err, 412, "PreconditionFailed"):
			continue
		default:
			return false, err
		}
	}
	return false, errors.New("portal latest conditional write exhausted retries")
}

func (a *AWSTarget) claim(ctx context.Context, key string, etag *string, current []byte, epoch int64) error {
	var view map[string]json.RawMessage
	if err := json.Unmarshal(current, &view); err != nil {
		return err
	}
	view["epoch"] = json.RawMessage(strconv.FormatInt(epoch, 10))
	body, err := encode(view)
	if err != nil {
		return err
	}
	return a.putConditional(ctx, key, etag, body)
}

func (a *AWSTarget) readLatest(ctx context.Context, key string) (*string, watermark, []byte, error) {
	var mark watermark
	out, err := a.store.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(a.bucket), Key: aws.String(key)})
	if awsStatus(err, 404, "NoSuchKey") {
		return nil, mark, nil, nil
	}
	if err != nil {
		return nil, mark, nil, err
	}
	defer func() { _ = out.Body.Close() }()
	body, err := io.ReadAll(out.Body)
	if err == nil {
		err = json.Unmarshal(body, &mark)
	}
	if err != nil {
		return nil, mark, nil, err
	}
	if aws.ToString(out.ETag) == "" || mark.Epoch <= 0 || mark.AsOf.IsZero() {
		return nil, mark, nil, fmt.Errorf("invalid watermark for %s", key)
	}
	return out.ETag, mark, body, nil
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

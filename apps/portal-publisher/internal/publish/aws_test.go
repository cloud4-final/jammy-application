package publish

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

type awsTestStore struct {
	Store
	current string
	puts    int
}

func (s *awsTestStore) GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	return &s3.GetObjectOutput{Body: io.NopCloser(strings.NewReader(s.current)), ETag: aws.String("etag")}, nil
}

func (s *awsTestStore) PutObject(_ context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	s.puts++
	if strings.HasSuffix(*in.Key, "latest.json") {
		s.current = `{"epoch":8,"as_of":"2026-12-22T11:00:00Z"}`
		return nil, &smithy.GenericAPIError{Code: "PreconditionFailed"}
	}
	if aws.ToString(in.IfNoneMatch) != "*" {
		return nil, errors.New("history writes must be conditional")
	}
	return &s3.PutObjectOutput{}, nil
}

func TestAWSLatestConflictRechecksMonotonicity(t *testing.T) {
	store := &awsTestStore{current: `{"epoch":6,"as_of":"2026-12-22T10:58:00Z"}`}
	target := NewAWS(store, "bucket", "portal", func(context.Context) (int64, error) { return 7, nil }, nil)
	minute := time.Date(2026, 12, 22, 10, 59, 0, 0, time.UTC)
	result, err := target.upload(t.Context(), []TenantView{{TenantID: "tenant", Minute: isoformat(minute)}}, minute)
	if result != "skipped" || err != nil || store.puts != 2 {
		t.Fatalf("result %s, error %v, puts %d", result, err, store.puts)
	}
}

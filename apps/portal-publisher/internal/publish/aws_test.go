package publish

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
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
	if result != "skipped" || err != nil || store.puts != 1 {
		t.Fatalf("result %s, error %v, puts %d", result, err, store.puts)
	}
}

func TestPublisherRetriesAWSInitializationWithoutBlockingGarage(t *testing.T) {
	attempts := 0
	awsStore := &awsTestStore{current: `{"epoch":1,"as_of":"2026-12-22T10:58:00Z"}`}
	counter, _ := newCounter(t)
	target := NewAWS(nil, "aws", "portal", nil, counter)
	target.initialize = func(context.Context) (AWSStore, func(context.Context) (int64, error), error) {
		attempts++
		if attempts == 1 {
			return nil, nil, errors.New("profile unavailable")
		}
		return awsStore, func(context.Context) (int64, error) { return 1, nil }, nil
	}
	minute := time.Date(2026, 12, 22, 10, 59, 0, 0, time.UTC)
	tenants := []TenantView{{TenantID: "tenant", Minute: isoformat(minute)}}
	if result, err := target.upload(t.Context(), tenants, minute); result != "error" || err == nil {
		t.Fatalf("first attempt = %s, %v", result, err)
	}
	_, _ = target.upload(t.Context(), tenants, minute)
	if attempts != 2 || awsStore.puts == 0 {
		t.Fatalf("AWS target did not retry: attempts %d, puts %d", attempts, awsStore.puts)
	}
}

type condStore struct {
	Store
	objects   map[string]string
	etags     map[string]int
	beforePut func(*condStore, *s3.PutObjectInput) error
	beforeGet func(context.Context, string) error
	mu        sync.Mutex
}

func newCondStore() *condStore {
	return &condStore{objects: map[string]string{}, etags: map[string]int{}}
}

func (s *condStore) set(key, body string) {
	s.objects[key] = body
	s.etags[key]++
}

func (s *condStore) GetObject(ctx context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	if s.beforeGet != nil {
		if err := s.beforeGet(ctx, *in.Key); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	body, ok := s.objects[*in.Key]
	if !ok {
		return nil, &smithy.GenericAPIError{Code: "NoSuchKey"}
	}
	return &s3.GetObjectOutput{Body: io.NopCloser(strings.NewReader(body)), ETag: aws.String(strconv.Itoa(s.etags[*in.Key]))}, nil
}

func (s *condStore) PutObject(_ context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	if hook := s.beforePut; hook != nil {
		if err := hook(s, in); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, exists := s.objects[*in.Key]
	if (in.IfNoneMatch != nil && exists) || (in.IfMatch != nil && *in.IfMatch != strconv.Itoa(s.etags[*in.Key])) {
		return nil, &smithy.GenericAPIError{Code: "PreconditionFailed"}
	}
	body, err := io.ReadAll(in.Body)
	if err != nil {
		return nil, err
	}
	s.set(*in.Key, string(body))
	return &s3.PutObjectOutput{}, nil
}

const (
	latestKey  = "portal/tenant/latest.json"
	historyKey = "portal/tenant/1m/202612221059.json"
)

var fenceMinute = time.Date(2026, 12, 22, 10, 59, 0, 0, time.UTC)

func publishAs(t *testing.T, store *condStore, epoch func() int64) (string, error) {
	t.Helper()
	target := NewAWS(store, "bucket", "portal", func(context.Context) (int64, error) { return epoch(), nil }, nil)
	return target.upload(t.Context(), []TenantView{{TenantID: "tenant", Minute: isoformat(fenceMinute)}}, fenceMinute)
}

func fixed(epoch int64) func() int64 { return func() int64 { return epoch } }

func TestAWSNewEpochClaimsNewerLatestOfOldEpoch(t *testing.T) {
	store := newCondStore()
	store.set(latestKey, `{"tenant_id":"tenant","epoch":7,"as_of":"2026-12-22T11:00:00Z"}`)
	if result, err := publishAs(t, store, fixed(8)); result != "skipped" || err != nil {
		t.Fatalf("result %s, %v", result, err)
	}
	latest := store.objects[latestKey]
	if !strings.Contains(latest, `"epoch":8`) || !strings.Contains(latest, `"as_of":"2026-12-22T11:00:00Z"`) ||
		!strings.Contains(latest, `"tenant_id":"tenant"`) || store.etags[latestKey] != 2 {
		t.Fatalf("latest not claimed: %s", latest)
	}
}

func TestAWSFirstPublicationLosesToNewEpoch(t *testing.T) {
	store := newCondStore()
	current := int64(7)
	store.beforePut = func(s *condStore, _ *s3.PutObjectInput) error {
		s.beforePut = nil
		current = 8
		_, err := publishAs(t, s, fixed(8))
		return err
	}
	if _, err := publishAs(t, store, func() int64 { return current }); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(store.objects[latestKey], `"epoch":8`) || !strings.Contains(store.objects[historyKey], `"epoch":8`) {
		t.Fatalf("old epoch won the first publication: %v", store.objects)
	}
}

func TestAWSLeaseChangeAfterLatestSkipsHistory(t *testing.T) {
	store := newCondStore()
	current := int64(7)
	store.beforePut = func(s *condStore, _ *s3.PutObjectInput) error {
		s.beforePut = nil
		current = 8
		return nil
	}
	if result, err := publishAs(t, store, func() int64 { return current }); result != "skipped" || err != nil {
		t.Fatalf("result %s, %v", result, err)
	}
	if _, ok := store.objects[historyKey]; ok {
		t.Fatal("history written after the lease changed")
	}
}

func TestAWSConditionalConflictRetries(t *testing.T) {
	store := newCondStore()
	store.beforePut = func(s *condStore, _ *s3.PutObjectInput) error {
		s.beforePut = nil
		return &smithy.GenericAPIError{Code: "ConditionalRequestConflict"}
	}
	if result, err := publishAs(t, store, fixed(7)); result != "ok" || err != nil || store.objects[historyKey] == "" {
		t.Fatalf("result %s, %v", result, err)
	}
}

func TestGaragePublicationRetriesMissedAWSMinutes(t *testing.T) {
	store := newCondStore()
	down := true
	store.beforePut = func(*condStore, *s3.PutObjectInput) error {
		if down {
			return errors.New("unavailable")
		}
		return nil
	}
	counter, _ := newCounter(t)
	garage := &memStore{objects: map[string][]byte{}}
	db := &fakeDB{rows: [][]any{{"tenant", "solar-1", 1, 2, 3, 4}}}
	publisher := New(db, garage, bucket, "", "portal", counter)
	publisher.WithAWS(NewAWS(store, "aws", "portal", func(context.Context) (int64, error) { return 1, nil }, counter))
	start := testMinute.Add(2 * time.Minute)
	if result := publisher.PublishOnce(t.Context(), start); result != "ok" {
		t.Fatalf("garage result with AWS down = %s", result)
	}
	down = false
	publisher.PublishOnce(t.Context(), start.Add(time.Minute))
	history := 0
	for key := range store.objects {
		if strings.Contains(key, "/1m/") {
			history++
		}
	}
	if history != 2 {
		t.Fatalf("AWS history objects %d, want 2: %v", history, store.objects)
	}
}

func TestAWSPublishesTenantsInParallelWithIndependentTimeouts(t *testing.T) {
	store := newCondStore()
	var mu sync.Mutex
	var waiting int
	release := make(chan struct{})
	store.beforeGet = func(ctx context.Context, key string) error {
		if strings.HasPrefix(key, "portal/stuck/") {
			<-ctx.Done()
			return ctx.Err()
		}
		mu.Lock()
		waiting++
		if waiting == uploadWorkers-1 {
			close(release)
		}
		mu.Unlock()
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	tenants := []TenantView{{TenantID: "stuck", Minute: isoformat(fenceMinute)}}
	for i := range uploadWorkers - 1 {
		tenants = append(tenants, TenantView{TenantID: fmt.Sprintf("tenant-%d", i), Minute: isoformat(fenceMinute)})
	}
	target := NewAWS(store, "bucket", "portal", func(context.Context) (int64, error) { return 7, nil }, nil)
	target.tenantTimeout = 200 * time.Millisecond
	result, err := target.upload(t.Context(), tenants, fenceMinute)
	if result != "error" || err == nil {
		t.Fatalf("stuck tenant not reported: %s, %v", result, err)
	}
	for i := range uploadWorkers - 1 {
		if _, ok := store.objects[fmt.Sprintf("portal/tenant-%d/latest.json", i)]; !ok {
			t.Fatalf("tenant-%d not published: %v", i, store.objects)
		}
	}
}

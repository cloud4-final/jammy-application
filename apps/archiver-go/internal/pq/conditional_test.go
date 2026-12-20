package pq

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestPutIfAbsent(t *testing.T) {
	for _, tc := range []struct {
		status  int
		created bool
		fails   bool
	}{
		{http.StatusOK, true, false},
		{http.StatusPreconditionFailed, false, false},
		{http.StatusForbidden, false, true},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPut || r.Header.Get("If-None-Match") != "*" {
				t.Errorf("request = %s If-None-Match %q", r.Method, r.Header.Get("If-None-Match"))
			}
			w.WriteHeader(tc.status)
		}))
		client := s3.New(s3.Options{Region: "ap-northeast-2", BaseEndpoint: aws.String(server.URL), UsePathStyle: true,
			Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""), RetryMaxAttempts: 1})
		created, err := S3{Client: client, Bucket: "jammy"}.PutIfAbsent(context.Background(), "key", []byte("{}"))
		server.Close()
		if created != tc.created || (err != nil) != tc.fails {
			t.Fatalf("status %d: created %t, error %v", tc.status, created, err)
		}
	}
}

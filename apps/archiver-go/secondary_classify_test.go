package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestSecondaryErrorOutcome(t *testing.T) {
	for _, c := range []struct {
		status int
		code   string
		result string
		term   bool
	}{
		{400, "BadDigest", "failed", true},
		{400, "InvalidDigest", "failed", true},
		{400, "EntityTooLarge", "failed", true},
		{400, "KeyTooLongError", "failed", true},
		{400, "SomeUnknownCode", "failed", false},
		{400, "", "failed", false},
		{400, "ExpiredToken", "failed", false},
		{400, "InvalidToken", "failed", false},
		{400, "AuthorizationHeaderMalformed", "failed", false},
		{400, "TokenRefreshRequired", "failed", false},
		{400, "InvalidBucketName", "failed", false},
		{400, "InvalidStorageClass", "failed", false},
		{400, "KMS.DisabledException", "failed", false},
		{400, "KMS.NotFoundException", "failed", false},
		{400, "IncompleteBody", "failed", false},
		{400, "InvalidRequest", "failed", false},
		{400, "InvalidArgument", "failed", false},
		{400, "RequestTimeout", "failed", false},
		{401, "Unauthorized", "failed", false},
		{403, "AccessDenied", "failed", false},
		{403, "InvalidAccessKeyId", "failed", false},
		{404, "", "failed", false},
		{404, "NoSuchKey", "failed", false},
		{404, "NoSuchBucket", "failed", false},
		{405, "MethodNotAllowed", "failed", false},
		{409, "ConditionalRequestConflict", "failed", false},
		{408, "RequestTimeout", "retry", false},
		{429, "TooManyRequests", "retry", false},
		{500, "InternalError", "retry", false},
		{503, "SlowDown", "retry", false},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(c.status)
			if c.code != "" {
				_, _ = io.WriteString(w, "<Error><Code>"+c.code+"</Code></Error>")
			}
		}))
		client := s3.New(s3.Options{Region: "us-east-1", BaseEndpoint: &server.URL, UsePathStyle: true,
			Retryer: aws.NopRetryer{}, Credentials: credentials.NewStaticCredentialsProvider("key", "secret", "")})
		_, err := client.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String("b"), Key: aws.String("k")})
		server.Close()
		if result, term := replicaFailure(err); result != c.result || term != c.term {
			t.Errorf("%d %s: result=%s term=%v, want %s %v", c.status, c.code, result, term, c.result, c.term)
		}
	}
	for name, c := range map[string]struct {
		err    error
		result string
		term   bool
	}{
		"checksum": {errReplicaContent, "failed", true},
		"network":  {errors.New("connection reset"), "retry", false},
		"timeout":  {context.DeadlineExceeded, "retry", false},
	} {
		if result, term := replicaFailure(c.err); result != c.result || term != c.term {
			t.Errorf("%s: result=%s term=%v, want %s %v", name, result, term, c.result, c.term)
		}
	}
}

func TestSecondaryCredentialRefreshFailureIsRetried(t *testing.T) {
	for status, code := range map[int]string{400: "InvalidIdentityToken", 403: "AccessDenied"} {
		sts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
			_, _ = io.WriteString(w, "<ErrorResponse><Error><Code>"+code+"</Code></Error></ErrorResponse>")
		}))
		token := filepath.Join(t.TempDir(), "token")
		check(t, os.WriteFile(token, []byte("token"), 0600))
		for key, value := range map[string]string{
			"AWS_ACCESS_KEY_ID": "", "AWS_SECRET_ACCESS_KEY": "",
			"AWS_ROLE_ARN": "arn:aws:iam::123456789012:role/archive", "AWS_WEB_IDENTITY_TOKEN_FILE": token,
			"AWS_ENDPOINT_URL_STS": sts.URL,
		} {
			t.Setenv(key, value)
		}
		client, err := secondarySettings{region: "us-east-1", endpoint: sts.URL, pathStyle: true}.client(t.Context())
		check(t, err)
		_, err = client.HeadObject(t.Context(), &s3.HeadObjectInput{Bucket: aws.String("b"), Key: aws.String("k")})
		sts.Close()
		if result, term := replicaFailure(err); err == nil || result != "failed" || term {
			t.Errorf("STS %d %s: result=%s term=%v err=%v", status, code, result, term, err)
		}
	}
}

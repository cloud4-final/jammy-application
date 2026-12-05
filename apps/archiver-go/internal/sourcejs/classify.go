package sourcejs

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
	"syscall"

	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/pq"
)

const (
	reasonAuth     = "auth"
	reasonBucket   = "bucket"
	reasonThrottle = "throttle"
	reasonServer   = "server"
	reasonIO       = "io"
	reasonUnknown  = "unknown"
)

// permanentFlushError reports whether a flush error fails the same way on
// every retry: a Parquet encode or schema failure, an invalid staged Parquet
// file, or an S3 HTTP 4xx response other than 401, 403, 404 NoSuchBucket,
// 408, 429 and throttling error codes. Every other error, including network
// errors, timeouts, context errors, HTTP 5xx and errors without an HTTP status,
// is transient.
func permanentFlushError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, pq.ErrEncodeParquet) || errors.Is(err, pq.ErrInvalidParquet) {
		return true
	}
	status, _ := s3Failure(err)
	if status < 400 || status >= 500 || status == http.StatusRequestTimeout {
		return false
	}
	switch RetryReason(err) {
	case reasonAuth, reasonBucket, reasonThrottle:
		return false
	default:
		return true
	}
}

// RetryReason classifies a transient flush error for retry metrics.
func RetryReason(err error) string {
	status, code := s3Failure(err)
	if _, throttle := retry.DefaultThrottleErrorCodes[code]; throttle || status == http.StatusTooManyRequests {
		return reasonThrottle
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		return reasonAuth
	}
	if status == http.StatusNotFound && code == "NoSuchBucket" {
		return reasonBucket
	}
	if status >= 500 {
		return reasonServer
	}
	var pathError *fs.PathError
	var networkError net.Error
	if status == http.StatusRequestTimeout ||
		errors.As(err, &pathError) ||
		errors.As(err, &networkError) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ENOSPC) {
		return reasonIO
	}
	return reasonUnknown
}

func s3Failure(err error) (int, string) {
	var response *smithyhttp.ResponseError
	if errors.As(err, &response) {
		status := response.HTTPStatusCode()
		var apiError smithy.APIError
		if errors.As(err, &apiError) {
			return status, apiError.ErrorCode()
		}
		return status, ""
	}
	var apiError smithy.APIError
	if errors.As(err, &apiError) {
		return 0, apiError.ErrorCode()
	}
	return 0, ""
}

package sourcejs

import (
	"context"
	"errors"
	"net/http"

	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/pq"
)

// permanentFlushError reports whether a flush error fails the same way on
// every retry: a Parquet encode or schema failure, an invalid staged Parquet
// file, or an S3 HTTP 4xx response
// other than 408, 429 and throttling error codes. Every other error,
// including network errors, timeouts, context errors, HTTP 5xx and errors
// without an HTTP status, is transient.
func permanentFlushError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, pq.ErrEncodeParquet) || errors.Is(err, pq.ErrInvalidParquet) {
		return true
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		if _, throttle := retry.DefaultThrottleErrorCodes[apiErr.ErrorCode()]; throttle {
			return false
		}
	}
	var response *smithyhttp.ResponseError
	if !errors.As(err, &response) {
		return false
	}
	status := response.HTTPStatusCode()
	return status >= 400 && status < 500 && status != http.StatusRequestTimeout && status != http.StatusTooManyRequests
}

package pq

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// TestS3ExistsSendsNoHead checks that Exists answers from ListObjectsV2, so a
// missing key does not produce a HEAD 404 in the S3 server's error metrics.
func TestS3ExistsSendsNoHead(t *testing.T) {
	stored := []string{"raw/a.json.bak", "raw/b.json"}
	var methods []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		methods = append(methods, r.Method)
		if r.Method != http.MethodGet || r.URL.Query().Get("list-type") != "2" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		prefix := r.URL.Query().Get("prefix")
		var keys []string
		for _, key := range stored {
			if strings.HasPrefix(key, prefix) {
				keys = append(keys, key)
			}
		}
		sort.Strings(keys)
		if len(keys) > 1 {
			keys = keys[:1]
		}
		body := `<ListBucketResult><Name>b</Name><Prefix>` + prefix + `</Prefix><KeyCount>` + fmt.Sprint(len(keys)) + `</KeyCount><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated>`
		for _, key := range keys {
			body += `<Contents><Key>` + key + `</Key><Size>1</Size></Contents>`
		}
		_, _ = w.Write([]byte(body + `</ListBucketResult>`))
	}))
	defer server.Close()
	store := S3{Bucket: "b", Client: s3.New(s3.Options{Region: "garage", BaseEndpoint: aws.String(server.URL), UsePathStyle: true,
		Credentials: credentials.NewStaticCredentialsProvider("k", "s", "")})}

	for key, want := range map[string]bool{"raw/b.json": true, "raw/a.json": false, "raw/c.json": false} {
		got, err := store.Exists(t.Context(), key)
		if err != nil || got != want {
			t.Fatalf("Exists(%q) = %v, %v; want %v", key, got, err, want)
		}
	}
	for _, method := range methods {
		if method != http.MethodGet {
			t.Fatalf("Exists sent %s, want only ListObjectsV2 GET requests", method)
		}
	}
}

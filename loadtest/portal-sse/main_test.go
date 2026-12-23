package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func fakePortal(foreign bool) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, password, _ := r.BasicAuth()
		if password != "pw" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		asset := "tenant-" + user + "-solar"
		if foreign {
			asset = "tenant-other-solar"
		}
		data := func() string {
			return fmt.Sprintf(`{"as_of":%q,"assets":[[%q,1]]}`, time.Now().UTC().Format(time.RFC3339Nano), asset)
		}
		if r.URL.Path == "/now" {
			_, _ = fmt.Fprintf(w, `{"live":%s}`, data())
			return
		}
		for range 3 {
			_, _ = fmt.Fprintf(w, "event: live\ndata: %s\n\n", data())
			w.(http.Flusher).Flush()
			time.Sleep(20 * time.Millisecond)
		}
		if user == "b" {
			return
		}
		<-r.Context().Done()
	}))
}

func testConfig(url, mode string) config {
	return config{url: url, mode: mode, connections: 4, duration: 500 * time.Millisecond, lifetime: time.Minute,
		poll: 50 * time.Millisecond, accounts: []account{{"a", "pw", "tenant-a"}, {"b", "pw", "tenant-b"}}}
}

func TestStreamsCountDropsIntervalsAndForeignAssets(t *testing.T) {
	server := fakePortal(false)
	defer server.Close()
	got := run(t.Context(), testConfig(server.URL, "sse"))
	if got.Connected != 4 || got.Failed != 0 || got.Drops < 2 || got.Foreign != 0 || got.Events < 12 ||
		got.IntervalP99 <= 0 || got.LagP99 <= 0 || got.LagP99 > 1 {
		t.Fatalf("%+v", got)
	}
	leaky := fakePortal(true)
	defer leaky.Close()
	if got := run(t.Context(), testConfig(leaky.URL, "sse")); got.Foreign == 0 {
		t.Fatalf("foreign assets not detected: %+v", got)
	}
}

func TestPollingAndRejectedLogins(t *testing.T) {
	server := fakePortal(false)
	defer server.Close()
	if got := run(t.Context(), testConfig(server.URL, "poll")); got.Events < 8 || got.Failed != 0 || got.RequestP99 <= 0 {
		t.Fatalf("%+v", got)
	}
	cfg := testConfig(server.URL, "sse")
	cfg.accounts = []account{{"a", "wrong", "tenant-a"}}
	if got := run(t.Context(), cfg); got.Connected != 0 || got.Failed == 0 {
		t.Fatalf("%+v", got)
	}
}

func TestSyntheticObjectUsesTenantPrefixedAssets(t *testing.T) {
	var buf bytes.Buffer
	if err := synthetic(&buf, []account{{"a", "pw", "tenant-a"}}, 2, time.Unix(100, 0)); err != nil {
		t.Fatal(err)
	}
	reader, err := gzip.NewReader(&buf)
	if err != nil {
		t.Fatal(err)
	}
	var object struct {
		Epoch   int64              `json:"epoch"`
		Tenants map[string][][]any `json:"tenants"`
	}
	if err := json.NewDecoder(reader).Decode(&object); err != nil {
		t.Fatal(err)
	}
	if object.Epoch != 1 || len(object.Tenants["tenant-a"]) != 2 || object.Tenants["tenant-a"][1][0] != "tenant-a-001" {
		t.Fatalf("%+v", object)
	}
}

package main

import (
	"bufio"
	"context"
	"net"
	"net/http"
	"strconv"
	"testing"
	"time"
)

// A request whose body is still arriving when shutdown starts holds the HTTP
// drain open. If it completes inside SHUTDOWN_TIMEOUT_SECONDS, it must get its
// response and the drain must succeed: shutdown must not cut it off early to
// reserve time for later steps.
func TestRunDrainsRequestFinishingWithinShutdownTimeout(t *testing.T) {
	httpPort, adminPort := freePort(t), freePort(t)
	t.Setenv("SITE_ID", "test")
	t.Setenv("PIPELINE_MODE", "jetstream")
	t.Setenv("NATS_URL", "nats://127.0.0.1:1")
	t.Setenv("INGEST_STREAM", "raw-test")
	t.Setenv("HTTP_PORT", strconv.Itoa(httpPort))
	t.Setenv("ADMIN_PORT", strconv.Itoa(adminPort))
	t.Setenv("SHUTDOWN_TIMEOUT_SECONDS", "4")
	cfg, err := load()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- cfg.run(ctx) }()

	var conn net.Conn
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		conn, err = net.Dial("tcp", "127.0.0.1:"+strconv.Itoa(httpPort))
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.Write([]byte("POST /v1/batches HTTP/1.1\r\nHost: test\r\nContent-Length: 2\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)

	cancel()
	// Past the old 3s step deadline, early enough for Shutdown's 500ms poll.
	time.Sleep(cfg.ShutdownTimeout * 13 / 16)
	if _, err := conn.Write([]byte("{}")); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("request finishing inside the shutdown timeout got no response: %v", err)
	}
	_ = response.Body.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned %v, want a clean drain", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run did not return")
	}
}

func freePort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	return listener.Addr().(*net.TCPAddr).Port
}

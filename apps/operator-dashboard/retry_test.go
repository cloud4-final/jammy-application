package main

import (
	"os/exec"
	"testing"
)

func TestSubmitRetryReusesBody(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not installed")
	}
	if out, err := exec.Command(node, "testdata/retry_body.js", "static/app.js").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
}

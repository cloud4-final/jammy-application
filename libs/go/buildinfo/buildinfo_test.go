package buildinfo_test

import (
	"testing"

	"github.com/cloud4-final/jammy-application/libs/go/buildinfo"
)

func TestVersionUnknownWithoutVCS(t *testing.T) {
	if got := buildinfo.Version(); got != "unknown" {
		t.Fatalf("Version() = %q", got)
	}
}

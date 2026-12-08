package compose_test

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

func read(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestPlantsimIsBuiltLocally(t *testing.T) {
	compose := read(t, "docker-compose.yml")
	_, service, found := strings.Cut(compose, "\n  plantsim:\n")
	if !found {
		t.Fatal("plantsim service is missing")
	}
	service, _, _ = strings.Cut(service, "\nconfigs:")
	for _, want := range []string{"dockerfile: tools/plantsim/Dockerfile", "image: jammy-local/plantsim:", "pull_policy: build"} {
		if !strings.Contains(service, want) {
			t.Errorf("plantsim service lacks %q", want)
		}
	}
	if strings.Contains(compose, "jammy-application/plantsim") {
		t.Error("compose still refers to the deleted GHCR image")
	}
}

func TestVersionsHistoricalLinksArePinned(t *testing.T) {
	versions := read(t, "../../docs/backend/VERSIONS.md")
	if strings.Contains(versions, "../design/") {
		t.Error("link to the removed docs/design directory")
	}
	for _, path := range []string{
		"jammy-application/blob/%s/docs/design/specs/2026-11-23-backend-platform-design.md",
		"jammy-application/blob/%s/docs/design/plans/2026-11-23-backend-platform.md",
		"jammy-k8s/blob/%s/ops/nats/test-discard.sh",
		"jammy-k8s/blob/%s/ops/db/patroni/revert.sh",
	} {
		pattern := strings.Replace(regexp.QuoteMeta(path), "%s", "[0-9a-f]{40}", 1)
		if !regexp.MustCompile(pattern).MatchString(versions) {
			t.Errorf("no pinned link for %s", path)
		}
	}
}

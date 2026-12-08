package tests

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
)

const repoRoot = "../.."
const workflowPath = ".github/workflows/backend.yml"

type service struct {
	Name       string `json:"service"`
	Dockerfile string `json:"dockerfile"`
}

var services = []service{
	{"instruction-api", "apps/instruction-api/Dockerfile"},
	{"operator-dashboard", "apps/operator-dashboard/Dockerfile"},
	{"dispatcher", "apps/dispatcher/Dockerfile"},
	{"portal-publisher", "apps/portal-publisher/Dockerfile"},
	{"portal-web", "apps/portal-web/Dockerfile"},
	{"ingest-go", "apps/ingest-go/Dockerfile"},
	{"ingest-py", "apps/ingest-py/Dockerfile"},
	{"processor-go", "apps/processor-go/Dockerfile"},
	{"processor-py", "apps/processor-py/Dockerfile"},
	{"archiver-go", "apps/archiver-go/Dockerfile"},
	{"archiver-py", "apps/archiver-py/Dockerfile"},
	{"evt-relay", "apps/evt-relay/Dockerfile"},
	{"migrate", "apps/migrate/Dockerfile"},
	{"plantsim", "tools/plantsim/Dockerfile"},
}

var legacy = []string{"ingest-py", "processor-py", "archiver-py", "evt-relay"}

func check(t *testing.T, ok bool, format string, args ...any) {
	t.Helper()
	if !ok {
		t.Fatalf(format, args...)
	}
}
func noError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func read(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile(name)
	noError(t, err)
	return string(data)
}
func write(t *testing.T, name, content string, mode os.FileMode) {
	t.Helper()
	noError(t, os.MkdirAll(filepath.Dir(name), 0755))
	noError(t, os.WriteFile(name, []byte(content), mode))
}
func workflow(t *testing.T) string {
	t.Helper()
	return read(t, filepath.Join(repoRoot, workflowPath))
}

func step(t *testing.T, name string) string {
	t.Helper()
	pattern := regexp.MustCompile("(?m)^      - name: " + regexp.QuoteMeta(name) + "\\s*\n(?:^ {8}[^\n]*\n)*?^        run: \\|\n((?:(?:^ {10}[^\n]*|^)[\n])*)")
	m := pattern.FindStringSubmatch(workflow(t))
	check(t, len(m) == 2, "step script %q missing", name)
	lines := strings.Split(m[1], "\n")
	for i, line := range lines {
		lines[i] = strings.TrimPrefix(line, "          ")
	}
	return strings.Join(lines, "\n")
}

func job(t *testing.T, name string) string {
	t.Helper()
	_, body, found := strings.Cut(workflow(t), "\njobs:\n")
	check(t, found, "workflow jobs missing")
	start := regexp.MustCompile("(?m)^  " + regexp.QuoteMeta(name) + ":\\n").FindStringIndex(body)
	check(t, start != nil, "job %q missing", name)
	rest := body[start[1]:]
	if end := regexp.MustCompile(`(?m)^  [\w-]+:$`).FindStringIndex(rest); end != nil {
		return rest[:end[0]]
	}
	return rest
}

func contains(t *testing.T, where, value string) {
	t.Helper()
	check(t, strings.Contains(where, value), "missing %q", value)
}

func shell(t *testing.T, dir, script string, env map[string]string) (string, error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "bash", "-eo", "pipefail", "-c", script)
	cmd.Dir = dir
	cmd.Env = cmd.Environ()
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func TestServiceDiscoveryAndPublishMatrix(t *testing.T) {
	script := step(t, "Discover service Dockerfiles")
	for _, c := range []struct {
		name  string
		files []service
	}{
		{"empty", []service{}},
		{"partial", []service{services[0], services[len(services)-1]}},
		{"full", services},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			for _, svc := range c.files {
				write(t, filepath.Join(dir, svc.Dockerfile), "FROM scratch\n", 0644)
			}
			path := filepath.Join(dir, "output")
			out, err := shell(t, dir, script, map[string]string{"GITHUB_OUTPUT": path})
			check(t, err == nil, "discovery: %v: %s", err, out)
			line := strings.TrimSpace(read(t, path))
			check(t, strings.HasPrefix(line, "services="), "unexpected output %q", line)
			var got []service
			noError(t, json.Unmarshal([]byte(strings.TrimPrefix(line, "services=")), &got))
			check(t, slices.Equal(got, c.files), "discovered %v, want %v", got, c.files)
		})
	}
	w := workflow(t)
	check(t, strings.Count(w, "include: ${{ fromJSON(needs.changes.outputs.services) }}") == 2, "build/publish matrix mismatch")
	pub := job(t, "publish")
	contains(t, pub, "needs: [changes, images]")
	contains(t, pub, "needs.changes.outputs.services != '[]'")
	check(t, !strings.Contains(pub, "continue-on-error"), "publish must fail on errors")
}

func TestCheckGoPackagesFailsOnError(t *testing.T) {
	for _, c := range []struct {
		name, code, output string
		exit               int
	}{
		{"empty", "exit 0", "run=false", 0},
		{"nonempty", "echo github.com/cloud4-final/jammy-application/apps/ingest-go", "run=true", 0},
		{"error", "echo 'broken go.mod' >&2; exit 2", "", 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			write(t, filepath.Join(dir, "go"), "#!/bin/bash\n"+c.code+"\n", 0755)
			path := filepath.Join(dir, "output")
			write(t, path, "", 0644)
			out, err := shell(t, dir, step(t, "Check Go packages"), map[string]string{"PATH": dir + ":" + os.Getenv("PATH"), "GITHUB_OUTPUT": path})
			if c.exit == 0 {
				noError(t, err)
			} else {
				status, ok := err.(*exec.ExitError)
				check(t, ok && status.ExitCode() == c.exit, "exit %v, want %d: %s", err, c.exit, out)
				contains(t, out, "broken go.mod")
			}
			got := strings.TrimSpace(read(t, path))
			check(t, got == c.output, "output %q, want %q", got, c.output)
		})
	}
}

func TestSmokeTestMatchesIngestGoAndAllConfigErrors(t *testing.T) {
	smoke := step(t, "Smoke-test the native image")
	check(t, !strings.Contains(smoke, "INGEST_STREAM is required"), "smoke pins an obsolete error")
	match := regexp.MustCompile(`\[\[ \$\{smoke_lines\[0\]\} =~ \^(.+)\$ \]\]`).FindStringSubmatch(smoke)
	check(t, len(match) == 2, "configuration error regex missing")
	pattern := regexp.MustCompile("^" + strings.ReplaceAll(match[1], `\ `, " ") + "$")
	for _, line := range []string{
		"HMAC_KEYS_FILE is required", "DASHBOARD_USERS_FILE is required", "PLANT_GATEWAY_URL is required",
		"S3_BUCKET is required", "NATS_URL is required", "DATABASE_URL is required",
		"invalid NATS_STREAMS: expected comma-separated nonempty items without spaces",
	} {
		check(t, pattern.MatchString(line), "error rejected by smoke regex: %q", line)
	}
	check(t, !pattern.MatchString("Traceback (most recent call last):"), "smoke accepted a traceback")
}

func TestPythonDockerfileManifests(t *testing.T) {
	for _, name := range []string{"operator-dashboard", "ingest-py", "processor-py", "archiver-py"} {
		t.Run(name, func(t *testing.T) {
			body := read(t, filepath.Join(repoRoot, "apps", name, "Dockerfile"))
			for _, marker := range []string{"AS manifests", "COPY --from=manifests /manifests/ ./",
				"uv sync --locked --no-dev --no-editable --package " + name,
				"uv sync --frozen --no-dev --no-editable --package " + name} {
				contains(t, body, marker)
			}
			for _, forbidden := range []string{"COPY tests/e2e/", "apps/instruction-api/pyproject.toml", "apps/dispatcher/pyproject.toml", "apps/portal-publisher/pyproject.toml"} {
				check(t, !strings.Contains(body, forbidden), "unexpected Dockerfile reference %s", forbidden)
			}
		})
	}
}

func TestControlDockerfilesBuildGoBinaries(t *testing.T) {
	for _, name := range []string{"instruction-api", "dispatcher", "portal-publisher", "evt-relay"} {
		t.Run(name, func(t *testing.T) {
			body := read(t, filepath.Join(repoRoot, "apps", name, "Dockerfile"))
			for _, marker := range []string{"go build -trimpath -o /out/" + name + " ./apps/" + name,
				"FROM gcr.io/distroless/static-debian13:nonroot", "USER 65532:65532", "COPY libs/go/"} {
				contains(t, body, marker)
			}
			check(t, !strings.Contains(body, "uv sync"), "%s uses uv sync", name)
		})
	}
}

func TestPathsFilterListsEveryDiscoveredService(t *testing.T) {
	script := step(t, "Discover service Dockerfiles")
	w := workflow(t)
	var discovered []string
	for _, m := range regexp.MustCompile(`(?m)^\s+([\w-]+):\S+/Dockerfile(?: \\|; do)$`).FindAllStringSubmatch(script, -1) {
		discovered = append(discovered, m[1])
	}
	for _, name := range []string{"operator-dashboard", "evt-relay", "plantsim"} {
		check(t, slices.Contains(discovered, name), "%s not discovered in %v", name, discovered)
	}
	for _, name := range discovered {
		pattern := regexp.MustCompile("(?m)^            " + regexp.QuoteMeta(name) + ": '\\S+/\\*\\*'$")
		check(t, pattern.MatchString(w), "missing filter for %s", name)
	}
}

func TestPythonMatrixExcludesGoDeliveryChecks(t *testing.T) {
	py := job(t, "py")
	pattern := regexp.MustCompile(`\{package: ([\w-]+), dir: ([\w/-]+)`)
	var packages []string
	for _, match := range pattern.FindAllStringSubmatch(py, -1) {
		packages = append(packages, match[1]+":"+match[2])
	}
	want := []string{"jammy-common:libs/py", "operator-dashboard:apps/operator-dashboard", "ingest-py:apps/ingest-py", "processor-py:apps/processor-py", "archiver-py:apps/archiver-py"}
	check(t, slices.Equal(packages, want), "Python matrix %v, want %v", packages, want)
	for _, entry := range []string{"apps/instruction-api ", "apps/dispatcher ", "apps/portal-publisher ", "deploy/compose/aws", "paths+=(scripts)"} {
		check(t, !strings.Contains(py, entry), "Python job includes %s", entry)
	}
}

func git(t *testing.T, repo string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "git", append([]string{"-C", repo}, args...)...)
	out, err := cmd.CombinedOutput()
	check(t, err == nil, "git %v: %v: %s", args, err, out)
	return strings.TrimSpace(string(out))
}
func commit(t *testing.T, repo, msg string, files map[string]string) string {
	t.Helper()
	for path, body := range files {
		write(t, filepath.Join(repo, path), body, 0644)
	}
	git(t, repo, "add", "-A")
	git(t, repo, "commit", "--quiet", "-m", msg)
	return git(t, repo, "rev-parse", "HEAD")
}
func initRepo(t *testing.T) string {
	t.Helper()
	repo := t.TempDir()
	git(t, repo, "init", "--quiet")
	git(t, repo, "config", "user.name", "JAMMY Test")
	git(t, repo, "config", "user.email", "noreply@example.invalid")
	git(t, repo, "config", "commit.gpgsign", "false")
	files := map[string]string{"libs/go/lib.go": "package lib\n", "README.md": "docs\n"}
	for _, svc := range services {
		files[svc.Dockerfile] = "FROM scratch\n"
	}
	commit(t, repo, "initial", files)
	return repo
}

type plan struct {
	Release bool
	Build   []service
	Retag   []struct{ Service, Source string }
}

func runPlan(t *testing.T, repo string, tags map[string][]string, overrides map[string]string) plan {
	t.Helper()
	dir := t.TempDir()
	for name, values := range tags {
		data, err := json.Marshal(map[string]any{"Repository": name, "Tags": values})
		noError(t, err)
		write(t, filepath.Join(dir, name+".json"), string(data), 0644)
	}
	write(t, filepath.Join(dir, "skopeo"), `#!/usr/bin/env bash
ref=${!#}
file="$FAKE_TAGS_DIR/${ref##*/}.json"
if [[ $1 != list-tags || ! -f $file ]]; then echo "manifest unknown" >&2; exit 1; fi
cat "$file"
`, 0755)
	encoded, err := json.Marshal(services)
	noError(t, err)
	path := filepath.Join(dir, "plan")
	env := map[string]string{
		"PATH": dir + ":" + os.Getenv("PATH"), "FAKE_TAGS_DIR": dir, "GITHUB_OUTPUT": path,
		"SERVICES": string(encoded), "CHANGES": "[]", "EVENT_NAME": "pull_request", "REF": "refs/pull/1/merge",
		"REPOSITORY": "cloud4-final/jammy-application", "BUILD_ALL": "false", "INCLUDE_LEGACY": "false", "IMAGE_PREFIX": "ghcr.io/cloud4-final/jammy-application",
	}
	for k, v := range overrides {
		env[k] = v
	}
	out, err := shell(t, repo, step(t, "Plan image builds"), env)
	check(t, err == nil, "image plan: %v: %s", err, out)
	var got plan
	for _, line := range strings.Split(strings.TrimSpace(read(t, path)), "\n") {
		key, value, _ := strings.Cut(line, "=")
		switch key {
		case "release":
			got.Release = value == "true"
		case "build":
			noError(t, json.Unmarshal([]byte(value), &got.Build))
		case "retag":
			noError(t, json.Unmarshal([]byte(value), &got.Retag))
		default:
			t.Fatalf("unknown image plan output %q", line)
		}
	}
	return got
}

func checkBuild(t *testing.T, p plan, want ...string) {
	t.Helper()
	var got []string
	for _, svc := range p.Build {
		got = append(got, svc.Name)
	}
	check(t, slices.Equal(got, want), "build plan %v, want %v", got, want)
}

func expectedServices(includeLegacy bool) []string {
	var names []string
	for _, svc := range services {
		if includeLegacy || !slices.Contains(legacy, svc.Name) {
			names = append(names, svc.Name)
		}
	}
	return names
}

func TestCheckJobsRunInParallel(t *testing.T) {
	for _, name := range []string{"contracts", "py", "go", "e2e"} {
		j := job(t, name)
		for _, line := range []string{"    needs: changes\n", "    if: needs.changes.outputs.backend == 'true' || github.event_name == 'workflow_dispatch'\n"} {
			contains(t, j, line)
		}
	}
	for _, line := range []string{"arm: [mvp, split]", `run: make e2e ARM="$ARM"`} {
		contains(t, job(t, "e2e"), line)
	}
	images := job(t, "images")
	for _, marker := range []string{"needs: [changes, contracts, py, go]",
		"!cancelled() && needs.changes.result == 'success'",
		"!contains(needs.*.result, 'failure')", "!contains(needs.*.result, 'cancelled')", "needs.changes.outputs.services != '[]'"} {
		contains(t, images, marker)
	}
}

func TestUnchangedImagesAreRetagged(t *testing.T) {
	repo := initRepo(t)
	old := commit(t, repo, "old main", map[string]string{"README.md": "old docs\n"})
	commit(t, repo, "cancelled main", map[string]string{"apps/dispatcher/main.go": "package main\n"})
	prev := commit(t, repo, "previous main", map[string]string{"README.md": "previous docs\n"})
	commit(t, repo, "this main", map[string]string{"apps/ingest-go/main.go": "package main\n", "apps/ingest-py/app.py": "x = 1\n"})
	prevTag, oldTag := "0.1.0-"+prev[:7], "0.1.0-"+old[:7]
	tags := map[string][]string{}
	for _, svc := range services {
		if svc.Name != "migrate" && svc.Name != "dispatcher" {
			tags[svc.Name] = []string{"sha256-" + strings.Repeat("0", 64) + ".sig", oldTag, prevTag, "0.1.0"}
		}
	}
	tags["dispatcher"] = []string{oldTag}
	release := map[string]string{"EVENT_NAME": "push", "REF": "refs/heads/main"}
	p := runPlan(t, repo, tags, release)
	check(t, p.Release, "main push did not plan a release")
	checkBuild(t, p, "dispatcher", "ingest-go", "migrate")
	want := map[string]string{}
	for name := range tags {
		if name != "dispatcher" && name != "ingest-go" {
			want[name] = prevTag
		}
	}
	got := map[string]string{}
	for _, entry := range p.Retag {
		got[entry.Service] = entry.Source
	}
	check(t, reflect.DeepEqual(got, want), "retags %v, want %v", got, want)

	commit(t, repo, "shared change", map[string]string{"libs/go/lib.go": "package lib // shared\n"})
	p = runPlan(t, repo, tags, release)
	checkBuild(t, p, expectedServices(false)...)
	var names []string
	for _, item := range p.Retag {
		names = append(names, item.Service)
	}
	check(t, slices.Equal(names, legacy), "legacy retags %v, want %v", names, legacy)

	p = runPlan(t, repo, tags, map[string]string{"CHANGES": "[\"backend\",\"ingest-go\"]"})
	checkBuild(t, p, "ingest-go")
	check(t, !p.Release && len(p.Retag) == 0, "unexpected PR release or retags %+v", p)

	for _, marker := range []string{"fetch-depth: 0", "retag: ${{ steps.plan.outputs.retag }}", "services: ${{ steps.plan.outputs.build }}"} {
		contains(t, job(t, "changes"), marker)
	}
	retag := job(t, "retag")
	for _, marker := range []string{"needs: [changes, contracts, py, go, images, publish]", "needs.changes.outputs.release == 'true'",
		"needs.changes.outputs.retag != '[]'", "!contains(needs.*.result, 'failure')", "packages: write", "RETAG: ${{ needs.changes.outputs.retag }}"} {
		contains(t, retag, marker)
	}
	script := step(t, "Point this commit's tags at the earlier main images")
	for _, marker := range []string{`tag_text=$(scripts/image-tag.sh)`, `docker buildx imagetools create --tag "$image:$tag" "$image@$want"`, `[[ $got != "$want" ]]`} {
		contains(t, script, marker)
	}
	contains(t, job(t, "publish"), "needs.changes.outputs.release == 'true'")
}

func TestGoImagesSkipQEMU(t *testing.T) {
	python := []string{"operator-dashboard", "ingest-py", "processor-py", "archiver-py"}
	for _, svc := range services {
		if svc.Name == "portal-web" {
			continue
		}
		dockerfile := read(t, filepath.Join(repoRoot, svc.Dockerfile))
		last := dockerfile[strings.LastIndex(dockerfile, "\nFROM "):]
		if slices.Contains(python, svc.Name) {
			contains(t, last, "\nRUN ")
		} else {
			check(t, strings.HasPrefix(dockerfile, "FROM --platform=$BUILDPLATFORM golang:"), "%s is not built on the native platform", svc.Name)
			contains(t, dockerfile, "GOARCH=$TARGETARCH")
			check(t, !strings.Contains(last, "\nRUN "), "%s has a target-platform RUN command", svc.Name)
		}
	}
	images := job(t, "images")
	match := regexp.MustCompile(`PYTHON_IMAGE: \$\{\{ contains\(fromJSON\('(\[[^']*\])'\), matrix\.service\) \}\}`).FindStringSubmatch(images)
	check(t, len(match) == 2, "Python image expression missing")
	var tagged []string
	noError(t, json.Unmarshal([]byte(match[1]), &tagged))
	slices.Sort(tagged)
	slices.Sort(python)
	check(t, slices.Equal(tagged, python), "Python image tags %v, want %v", tagged, python)
	check(t, strings.Count(workflow(t), "docker/setup-qemu-action@") == 1, "unexpected QEMU action count")
	for _, marker := range []string{"if: steps.check.outputs.run == 'true' && env.PYTHON_IMAGE == 'true'",
		"cache-to: ${{ env.PYTHON_IMAGE == 'true' && format('type=gha,scope={0},mode=max', matrix.service) || '' }}", "platforms: linux/amd64,linux/arm64"} {
		contains(t, images, marker)
	}
}

func TestLegacyImagesOnlyOnManualFlag(t *testing.T) {
	trigger, _, _ := strings.Cut(workflow(t), "\nconcurrency:")
	pattern := regexp.MustCompile(`(?m)^      (?:build_all|include_legacy):\n        description: .+\n        type: boolean\n        default: false$`)
	check(t, len(pattern.FindAllString(trigger, -1)) == 2, "missing boolean workflow dispatch inputs")
	contains(t, job(t, "changes"), "INCLUDE_LEGACY: ${{ github.event_name == 'workflow_dispatch' && inputs.include_legacy }}")
	repo := initRepo(t)
	p := runPlan(t, repo, nil, map[string]string{"CHANGES": `["backend","shared","ingest-py","evt-relay"]`})
	checkBuild(t, p, expectedServices(false)...)
	check(t, !p.Release && len(p.Retag) == 0, "unexpected PR release or retags")
	checkBuild(t, runPlan(t, repo, nil, map[string]string{"CHANGES": `["backend","archiver-py"]`}))
	p = runPlan(t, repo, nil, map[string]string{"EVENT_NAME": "workflow_dispatch", "REF": "refs/heads/feature", "INCLUDE_LEGACY": "true"})
	checkBuild(t, p, legacy...)
	p = runPlan(t, repo, nil, map[string]string{"EVENT_NAME": "workflow_dispatch", "REF": "refs/heads/feature", "BUILD_ALL": "true", "INCLUDE_LEGACY": "true"})
	checkBuild(t, p, expectedServices(true)...)
	p = runPlan(t, repo, nil, map[string]string{"EVENT_NAME": "workflow_dispatch", "REF": "refs/heads/feature", "BUILD_ALL": "true"})
	checkBuild(t, p, expectedServices(false)...)
	head := git(t, repo, "rev-parse", "HEAD")
	commit(t, repo, "legacy change", map[string]string{"apps/evt-relay/main.go": "package main\n"})
	tags := map[string][]string{}
	for _, svc := range services {
		tags[svc.Name] = []string{"0.1.0-" + head[:7]}
	}
	p = runPlan(t, repo, tags, map[string]string{"EVENT_NAME": "push", "REF": "refs/heads/main"})
	checkBuild(t, p)
	var retag []string
	for _, entry := range p.Retag {
		retag = append(retag, entry.Service)
	}
	check(t, slices.Equal(retag, expectedServices(true)), "retag %v", retag)
}

func TestNoCheckRemoved(t *testing.T) {
	for name, markers := range map[string][]string{
		"contracts": {"actionlint@v1.7.12 .github/workflows/backend.yml", "bash .github/tests/test_proto_check.sh", "bash .github/tests/test_dockerignore.sh", "run: make contracts-check", "scripts/tests/test_image_tag.sh"},
		"py":        {"ruff@0.16.10 check --target-version py314", `pytest "${paths[@]}"`},
		"go":        {`/bin/golangci-lint" run ./...`, "run: go test -race ./..."},
		"images":    {"name: Smoke-test the native image", "name: Scan linux/amd64", "name: Scan linux/arm64", "severity: HIGH,CRITICAL", "name: Publish linux/amd64 SPDX SBOM as a workflow artifact", "name: Publish linux/arm64 SPDX SBOM as a workflow artifact", `"attestation-manifest"`},
		"publish":   {`cosign sign --yes "$IMAGE@$digest"`},
	} {
		for _, marker := range markers {
			contains(t, job(t, name), marker)
		}
	}
	images := job(t, "images")
	check(t, strings.Count(images, "exit-code: '1'") == 2 && strings.Count(images, "ignore-unfixed: true") == 2, "image scans do not preserve vulnerability gates")
	check(t, !strings.Contains(workflow(t), "continue-on-error"), "workflow permits ignored check failures")
}

"""Regression tests for .github/workflows/backend.yml delivery checks."""

from __future__ import annotations

import json
import os
import re
import subprocess
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKFLOW_PATH = REPO_ROOT / ".github" / "workflows" / "backend.yml"


def _extract_step_script(step_name: str) -> str:
    lines = WORKFLOW_PATH.read_text(encoding="utf-8").splitlines()
    for idx, line in enumerate(lines):
        if re.match(rf"^\s*-\s*name:\s*{re.escape(step_name)}\s*$", line):
            indent = len(line) - len(line.lstrip())
            script_lines: list[str] = []
            in_run = False
            run_indent = 0
            for sub in lines[idx + 1 :]:
                if not in_run:
                    if re.match(r"^\s*run:\s*\|\s*$", sub):
                        in_run = True
                        run_indent = len(sub) - len(sub.lstrip()) + 2
                    elif sub.strip() and len(sub) - len(sub.lstrip()) <= indent:
                        break
                    continue
                if sub.strip() == "":
                    script_lines.append("")
                    continue
                if len(sub) - len(sub.lstrip()) < run_indent:
                    break
                script_lines.append(sub[run_indent:])
            return "\n".join(script_lines) + "\n"
    raise AssertionError(f"Step {step_name!r} not found in {WORKFLOW_PATH}")


def test_service_discovery_and_publish_matrix(tmp_path: Path) -> None:
    workflow = WORKFLOW_PATH.read_text(encoding="utf-8")
    script = _extract_step_script("Discover service Dockerfiles")

    def run_discovery(files: list[str]) -> list[dict[str, str]]:
        work = tmp_path / f"case_{len(files)}"
        work.mkdir()
        for rel in files:
            target = work / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text("FROM scratch\n", encoding="utf-8")
        out = tmp_path / f"out_{len(files)}.txt"
        out.write_text("", encoding="utf-8")
        subprocess.run(
            ["bash", "-eo", "pipefail", "-c", script],
            cwd=work,
            env={**os.environ, "GITHUB_OUTPUT": str(out)},
            check=True,
        )
        line = out.read_text(encoding="utf-8").strip()
        assert line.startswith("services=")
        return json.loads(line.removeprefix("services="))

    assert run_discovery([]) == []
    assert run_discovery(["apps/instruction-api/Dockerfile", "tools/plantsim/Dockerfile"]) == [
        {"service": "instruction-api", "dockerfile": "apps/instruction-api/Dockerfile"},
        {"service": "plantsim", "dockerfile": "tools/plantsim/Dockerfile"},
    ]

    full_services = run_discovery(
        [
            "apps/instruction-api/Dockerfile",
            "apps/operator-dashboard/Dockerfile",
            "apps/dispatcher/Dockerfile",
            "apps/portal-publisher/Dockerfile",
            "apps/ingest-go/Dockerfile",
            "apps/ingest-py/Dockerfile",
            "apps/processor-go/Dockerfile",
            "apps/processor-py/Dockerfile",
            "apps/archiver-go/Dockerfile",
            "apps/archiver-py/Dockerfile",
            "apps/evt-relay/Dockerfile",
            "apps/migrate/Dockerfile",
            "tools/plantsim/Dockerfile",
        ]
    )
    assert len(full_services) == 13
    assert {
        "service": "operator-dashboard",
        "dockerfile": "apps/operator-dashboard/Dockerfile",
    } in full_services
    assert {"service": "evt-relay", "dockerfile": "apps/evt-relay/Dockerfile"} in full_services

    assert workflow.count("include: ${{ fromJSON(needs.changes.outputs.services) }}") == 2
    publish_section = workflow.split("\n  publish:", 1)[1]
    assert "needs: [changes, images]" in publish_section
    assert "needs.changes.outputs.services != '[]'" in publish_section
    assert "continue-on-error" not in publish_section


def test_check_go_packages_fails_on_error(tmp_path: Path) -> None:
    script = _extract_step_script("Check Go packages")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake_go = bin_dir / "go"

    def run_check(go_body: str, name: str) -> tuple[int, str, str]:
        fake_go.write_text(f"#!/usr/bin/env bash\n{go_body}\n", encoding="utf-8")
        fake_go.chmod(0o755)
        out = tmp_path / f"{name}.out"
        out.write_text("", encoding="utf-8")
        proc = subprocess.run(
            ["bash", "-eo", "pipefail", "-c", script],
            env={
                **os.environ,
                "PATH": f"{bin_dir}:{os.environ['PATH']}",
                "GITHUB_OUTPUT": str(out),
            },
            capture_output=True,
            text=True,
            check=False,
        )
        return proc.returncode, out.read_text(encoding="utf-8").strip(), proc.stderr

    rc, out, _ = run_check("exit 0", "empty")
    assert (rc, out) == (0, "run=false")

    rc, out, _ = run_check("echo github.com/cloud4-final/jammy-application/apps/ingest-go", "nonempty")
    assert (rc, out) == (0, "run=true")

    rc, out, stderr = run_check("echo 'broken go.mod' >&2; exit 2", "error")
    assert rc == 2
    assert out == ""
    assert "broken go.mod" in stderr


def test_smoke_test_matches_ingest_go_and_all_config_errors() -> None:
    smoke = _extract_step_script("Smoke-test the native image")
    assert "INGEST_STREAM is required" not in smoke
    match = re.search(r"\[\[ \$\{smoke_lines\[0\]\} =~ \^(.+)\$ \]\]", smoke)
    assert match is not None
    pattern = re.compile("^" + match.group(1).replace(r"\ ", " ") + "$")
    for line in (
        "HMAC_KEYS_FILE is required",
        "DASHBOARD_USERS_FILE is required",
        "PLANT_GATEWAY_URL is required",
        "S3_BUCKET is required",
        "NATS_URL is required",
        "DATABASE_URL is required",
        "invalid NATS_STREAMS: expected comma-separated nonempty items without spaces",
    ):
        assert pattern.match(line), line
    assert not pattern.match("Traceback (most recent call last):")


def test_python_dockerfiles_use_conditional_manifests_pattern() -> None:
    for pkg in (
        "operator-dashboard",
        "ingest-py",
        "processor-py",
        "archiver-py",
    ):
        text = (REPO_ROOT / "apps" / pkg / "Dockerfile").read_text(encoding="utf-8")
        assert "AS manifests" in text, pkg
        assert "COPY --from=manifests /manifests/ ./" in text, pkg
        assert f"uv sync --locked --no-dev --no-editable --package {pkg}" in text, pkg
        assert f"uv sync --frozen --no-dev --no-editable --package {pkg}" in text, pkg
        assert "COPY tests/e2e/" not in text, pkg
        for control in ("instruction-api", "dispatcher", "portal-publisher"):
            assert f"apps/{control}/pyproject.toml" not in text, pkg


def test_control_dockerfiles_build_go_binaries() -> None:
    for pkg in ("instruction-api", "dispatcher", "portal-publisher", "evt-relay"):
        text = (REPO_ROOT / "apps" / pkg / "Dockerfile").read_text(encoding="utf-8")
        assert f"go build -trimpath -o /out/{pkg} ./apps/{pkg}" in text, pkg
        assert "FROM gcr.io/distroless/static-debian13:nonroot" in text, pkg
        assert "USER 65532:65532" in text, pkg
        assert "COPY libs/go/" in text, pkg
        assert "uv sync" not in text, pkg


def test_paths_filter_lists_every_discovered_service() -> None:
    script = _extract_step_script("Discover service Dockerfiles")
    discovered = re.findall(r"^\s+([\w-]+):\S+/Dockerfile(?: \\|; do)$", script, re.MULTILINE)
    assert {"operator-dashboard", "evt-relay", "plantsim"} <= set(discovered)
    workflow = WORKFLOW_PATH.read_text(encoding="utf-8")
    filters = set(re.findall(r"^            ([\w-]+): '\S+/\*\*'$", workflow, re.MULTILINE))
    missing = [service for service in discovered if service not in filters]
    assert missing == []


def test_python_matrix_excludes_control_services() -> None:
    workflow = WORKFLOW_PATH.read_text(encoding="utf-8")
    py_section = workflow.split("\n  py:", 1)[1].split("\n  go:", 1)[0]
    packages = re.findall(r"\{package: ([\w-]+), dir: ([\w/-]+)", py_section)
    assert packages == [
        ("jammy-common", "libs/py"),
        ("operator-dashboard", "apps/operator-dashboard"),
        ("ingest-py", "apps/ingest-py"),
        ("processor-py", "apps/processor-py"),
        ("archiver-py", "apps/archiver-py"),
        ("jammy-common", "deploy/compose/aws"),
    ]
    for pkg in ("instruction-api", "dispatcher", "portal-publisher"):
        assert f"apps/{pkg} " not in py_section, pkg


GO_SERVICES = (
    "instruction-api",
    "dispatcher",
    "portal-publisher",
    "ingest-go",
    "processor-go",
    "archiver-go",
    "evt-relay",
    "migrate",
    "plantsim",
)
PYTHON_SERVICES = ("operator-dashboard", "ingest-py", "processor-py", "archiver-py")
LEGACY_SERVICES = ("ingest-py", "processor-py", "archiver-py", "evt-relay")
DOCKERFILES = {
    "instruction-api": "apps/instruction-api/Dockerfile",
    "operator-dashboard": "apps/operator-dashboard/Dockerfile",
    "dispatcher": "apps/dispatcher/Dockerfile",
    "portal-publisher": "apps/portal-publisher/Dockerfile",
    "ingest-go": "apps/ingest-go/Dockerfile",
    "ingest-py": "apps/ingest-py/Dockerfile",
    "processor-go": "apps/processor-go/Dockerfile",
    "processor-py": "apps/processor-py/Dockerfile",
    "archiver-go": "apps/archiver-go/Dockerfile",
    "archiver-py": "apps/archiver-py/Dockerfile",
    "evt-relay": "apps/evt-relay/Dockerfile",
    "migrate": "apps/migrate/Dockerfile",
    "plantsim": "tools/plantsim/Dockerfile",
}
RELEASE_ENV = {
    "EVENT_NAME": "push",
    "REF": "refs/heads/main",
    "REPOSITORY": "cloud4-final/jammy-application",
}


def _job(name: str) -> str:
    workflow = WORKFLOW_PATH.read_text(encoding="utf-8")
    jobs = workflow.split("\njobs:\n", 1)[1]
    match = re.search(
        rf"^  {re.escape(name)}:\n(.*?)(?=^  [\w-]+:\n|\Z)", jobs, re.MULTILINE | re.DOTALL
    )
    assert match is not None, f"job {name!r} not found"
    return match.group(1)


def _git(repo: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True
    )
    return proc.stdout.strip()


def _commit(repo: Path, files: dict[str, str], message: str) -> str:
    for rel, text in files.items():
        target = repo / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "--quiet", "-m", message)
    return _git(repo, "rev-parse", "HEAD")


def _init_repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "--quiet")
    _git(repo, "config", "user.name", "JAMMY Test")
    _git(repo, "config", "user.email", "noreply@example.invalid")
    _git(repo, "config", "commit.gpgsign", "false")
    files = {dockerfile: "FROM scratch\n" for dockerfile in DOCKERFILES.values()}
    files["libs/go/lib.go"] = "package lib\n"
    files["README.md"] = "docs\n"
    _commit(repo, files, "initial")
    return repo


def _run_plan(
    tmp_path: Path, repo: Path, tags: dict[str, list[str]], **env: str
) -> dict[str, object]:
    """Run the "Plan image builds" step in repo with a fake skopeo serving tags."""
    script = _extract_step_script("Plan image builds")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    tags_dir = tmp_path / "tags"
    tags_dir.mkdir(exist_ok=True)
    for old in tags_dir.iterdir():
        old.unlink()
    for service, service_tags in tags.items():
        (tags_dir / f"{service}.json").write_text(
            json.dumps({"Repository": service, "Tags": service_tags}), encoding="utf-8"
        )
    skopeo = bin_dir / "skopeo"
    skopeo.write_text(
        "#!/usr/bin/env bash\n"
        'ref=${!#}\n'
        'file="$FAKE_TAGS_DIR/${ref##*/}.json"\n'
        'if [[ $1 != list-tags || ! -f $file ]]; then echo "manifest unknown" >&2; exit 1; fi\n'
        'cat "$file"\n',
        encoding="utf-8",
    )
    skopeo.chmod(0o755)
    out = tmp_path / "plan.out"
    out.write_text("", encoding="utf-8")
    services = [{"service": s, "dockerfile": d} for s, d in DOCKERFILES.items()]
    proc = subprocess.run(
        ["bash", "-eo", "pipefail", "-c", script],
        cwd=repo,
        env={
            **os.environ,
            "PATH": f"{bin_dir}:{os.environ['PATH']}",
            "FAKE_TAGS_DIR": str(tags_dir),
            "GITHUB_OUTPUT": str(out),
            "SERVICES": json.dumps(services),
            "CHANGES": "[]",
            "EVENT_NAME": "pull_request",
            "REF": "refs/pull/1/merge",
            "REPOSITORY": "cloud4-final/jammy-application",
            "BUILD_ALL": "false",
            "INCLUDE_LEGACY": "false",
            "IMAGE_PREFIX": "ghcr.io/cloud4-final/jammy-application",
            **env,
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    result: dict[str, object] = {}
    for line in out.read_text(encoding="utf-8").splitlines():
        key, value = line.split("=", 1)
        result[key] = value if key == "release" else json.loads(value)
    result["build"] = [entry["service"] for entry in result["build"]]
    return result


def test_check_jobs_run_in_parallel() -> None:
    gate = "    if: needs.changes.outputs.backend == 'true' || github.event_name == 'workflow_dispatch'\n"
    for name in ("contracts", "py", "go", "helm"):
        job = _job(name)
        assert re.findall(r"^    needs: (.+)$", job, re.MULTILINE) == ["changes"], name
        assert gate in job, name
    images = _job("images")
    assert "    needs: [changes, contracts, py, go, helm]\n" in images
    assert "!cancelled() && needs.changes.result == 'success'" in images
    assert "!contains(needs.*.result, 'failure')" in images
    assert "!contains(needs.*.result, 'cancelled')" in images
    assert "needs.changes.outputs.services != '[]'" in images


def test_unchanged_images_are_retagged(tmp_path: Path) -> None:
    repo = _init_repo(tmp_path)
    old = _commit(repo, {"README.md": "old docs\n"}, "old main")
    # The run for this commit was cancelled, so it has no images.
    _commit(repo, {"apps/dispatcher/main.go": "package main\n"}, "cancelled main")
    previous = _commit(repo, {"README.md": "previous docs\n"}, "previous main")
    _commit(
        repo,
        {"apps/ingest-go/main.go": "package main\n", "apps/ingest-py/app.py": "x = 1\n"},
        "this main",
    )
    previous_tag = f"0.1.0-{previous[:7]}"
    old_tag = f"0.1.0-{old[:7]}"
    tags = {
        service: [f"sha256-{'0' * 64}.sig", old_tag, previous_tag, "0.1.0"]
        for service in DOCKERFILES
        if service not in {"migrate", "dispatcher"}
    }
    tags["dispatcher"] = [old_tag]  # migrate has no image at all.

    plan = _run_plan(tmp_path, repo, tags, **RELEASE_ENV)
    assert plan["release"] == "true"
    # Changed since its image, image built before the cancelled change, no image yet.
    assert plan["build"] == ["dispatcher", "ingest-go", "migrate"]
    retagged = {entry["service"]: entry["source"] for entry in plan["retag"]}
    assert set(retagged) | set(plan["build"]) == set(DOCKERFILES)
    assert retagged == {
        service: previous_tag
        for service in DOCKERFILES
        if service not in {"dispatcher", "ingest-go", "migrate"}
    }

    _commit(repo, {"libs/go/lib.go": "package lib // shared\n"}, "shared change")
    plan = _run_plan(tmp_path, repo, tags, **RELEASE_ENV)
    assert set(plan["build"]) == set(DOCKERFILES) - set(LEGACY_SERVICES)
    assert {entry["service"] for entry in plan["retag"]} == set(LEGACY_SERVICES)

    pr_plan = _run_plan(tmp_path, repo, tags, CHANGES='["backend","ingest-go"]')
    assert pr_plan == {"release": "false", "build": ["ingest-go"], "retag": []}

    changes = _job("changes")
    assert "fetch-depth: 0" in changes
    assert "retag: ${{ steps.plan.outputs.retag }}" in changes
    assert "services: ${{ steps.plan.outputs.build }}" in changes
    retag = _job("retag")
    assert "    needs: [changes, contracts, py, go, helm, images, publish]\n" in retag
    assert "needs.changes.outputs.release == 'true'" in retag
    assert "needs.changes.outputs.retag != '[]'" in retag
    assert "!contains(needs.*.result, 'failure')" in retag
    assert "packages: write" in retag
    assert "RETAG: ${{ needs.changes.outputs.retag }}" in retag
    retag_script = _extract_step_script("Point this commit's tags at the earlier main images")
    assert "tag_text=$(scripts/image-tag.sh)" in retag_script
    assert 'docker buildx imagetools create --tag "$image:$tag" "$image@$want"' in retag_script
    assert '[[ $got != "$want" ]]' in retag_script
    assert "needs.changes.outputs.release == 'true'" in _job("publish")


def test_go_images_skip_qemu() -> None:
    for service in GO_SERVICES:
        text = (REPO_ROOT / DOCKERFILES[service]).read_text(encoding="utf-8")
        assert text.startswith("FROM --platform=$BUILDPLATFORM golang:"), service
        assert "GOARCH=$TARGETARCH" in text, service
        final_stage = text.rsplit("\nFROM ", 1)[1]
        assert "\nRUN " not in final_stage, service
    for service in PYTHON_SERVICES:
        text = (REPO_ROOT / DOCKERFILES[service]).read_text(encoding="utf-8")
        assert "\nRUN " in text.rsplit("\nFROM ", 1)[1], service

    images = _job("images")
    match = re.search(
        r"PYTHON_IMAGE: \$\{\{ contains\(fromJSON\('(\[[^']*\])'\), matrix\.service\) \}\}", images
    )
    assert match is not None
    assert sorted(json.loads(match.group(1))) == sorted(PYTHON_SERVICES)
    workflow = WORKFLOW_PATH.read_text(encoding="utf-8")
    assert workflow.count("docker/setup-qemu-action@") == 1
    qemu = images.split("docker/setup-qemu-action@", 1)[1].split("\n      - ", 1)[0]
    assert "if: steps.check.outputs.run == 'true' && env.PYTHON_IMAGE == 'true'" in qemu
    assert (
        "cache-to: ${{ env.PYTHON_IMAGE == 'true' && "
        "format('type=gha,scope={0},mode=max', matrix.service) || '' }}"
    ) in images
    assert "platforms: linux/amd64,linux/arm64" in images


def test_legacy_images_only_on_manual_flag(tmp_path: Path) -> None:
    workflow = WORKFLOW_PATH.read_text(encoding="utf-8")
    trigger = workflow.split("\non:\n", 1)[1].split("\nconcurrency:", 1)[0]
    assert "\n  workflow_dispatch:\n    inputs:\n" in trigger
    for name in ("build_all", "include_legacy"):
        block = trigger.split(f"      {name}:\n", 1)[1]
        assert block.startswith("        description: "), name
        assert "        type: boolean\n        default: false\n" in block, name
    plan_step = _job("changes").split("- name: Plan image builds", 1)[1]
    assert (
        "INCLUDE_LEGACY: ${{ github.event_name == 'workflow_dispatch' && inputs.include_legacy }}"
        in plan_step
    )

    repo = _init_repo(tmp_path)
    non_legacy = [s for s in DOCKERFILES if s not in LEGACY_SERVICES]
    pr = _run_plan(
        tmp_path, repo, {}, CHANGES='["backend","shared","ingest-py","evt-relay"]'
    )
    assert pr["build"] == non_legacy
    assert pr["retag"] == []
    assert _run_plan(tmp_path, repo, {}, CHANGES='["backend","archiver-py"]')["build"] == []

    manual = {"EVENT_NAME": "workflow_dispatch", "REF": "refs/heads/feature"}
    with_legacy = _run_plan(tmp_path, repo, {}, **manual, INCLUDE_LEGACY="true")
    assert set(with_legacy["build"]) == set(LEGACY_SERVICES)
    everything = _run_plan(
        tmp_path, repo, {}, **manual, INCLUDE_LEGACY="true", BUILD_ALL="true"
    )
    assert everything["build"] == list(DOCKERFILES)
    assert _run_plan(tmp_path, repo, {}, **manual, BUILD_ALL="true")["build"] == non_legacy

    head = _git(repo, "rev-parse", "HEAD")
    _commit(repo, {"apps/evt-relay/main.go": "package main\n"}, "legacy change")
    tags = {service: [f"0.1.0-{head[:7]}"] for service in DOCKERFILES}
    release = _run_plan(tmp_path, repo, tags, **RELEASE_ENV)
    assert release["build"] == []
    assert {entry["service"] for entry in release["retag"]} == set(DOCKERFILES)


# Every check backend.yml ran at main 0078dd3: (job, text that runs the check).
EXISTING_CHECKS = (
    ("contracts", "actionlint@v1.7.12 .github/workflows/backend.yml"),
    ("contracts", "bash .github/tests/test_proto_check.sh"),
    ("contracts", "bash .github/tests/test_dockerignore.sh"),
    ("contracts", "run: make contracts-check"),
    ("contracts", "scripts/tests/test_image_tag.sh"),
    ("py", "ruff@0.16.10 check --target-version py314"),
    ("py", 'pytest "${paths[@]}"'),
    ("go", '/bin/golangci-lint" run ./...'),
    ("go", "run: go test -race ./..."),
    ("helm", "run: make helm-test"),
    ("images", "name: Smoke-test the native image"),
    ("images", "name: Scan linux/amd64"),
    ("images", "name: Scan linux/arm64"),
    ("images", "severity: HIGH,CRITICAL"),
    ("images", "name: Publish linux/amd64 SPDX SBOM as a workflow artifact"),
    ("images", "name: Publish linux/arm64 SPDX SBOM as a workflow artifact"),
    ("images", '"attestation-manifest"'),
    ("publish", 'cosign sign --yes "$IMAGE@$digest"'),
)


def test_no_check_removed() -> None:
    for job, text in EXISTING_CHECKS:
        assert text in _job(job), (job, text)
    images = _job("images")
    assert images.count("exit-code: '1'") == 2
    assert images.count("ignore-unfixed: true") == 2
    assert "continue-on-error" not in WORKFLOW_PATH.read_text(encoding="utf-8")

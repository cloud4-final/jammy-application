# Task 2 Step 3 evidence

- Commands: extracted the approved diff from plan section 5.2 into `/tmp/task02-backend.patch`; `git apply --check /tmp/task02-backend.patch`; `git apply /tmp/task02-backend.patch`; `git diff --stat`; `uv run pytest scripts/tests/test_backend_workflow.py`; pinned fallback `uvx uv@0.12.24 run pytest scripts/tests/test_backend_workflow.py`; `go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.12 .github/workflows/backend.yml`; `uvx ruff@0.16.10 check --target-version py314 scripts deploy/compose/aws`; `bash scripts/tests/test_image_tag.sh | tail -1`.
- Output summary: patch check and apply passed; workflow diff was 180 insertions and 20 deletions. Local `uv run pytest` stopped because installed uv 0.12.12 is below the repository requirement; the pinned fallback passed all 12 tests. Actionlint exited 0 with no output, Ruff reported `All checks passed!`, and the image tag script ended with `PASS outputs only the primary tag after the release` (invalid-tag diagnostics were emitted for its negative cases).
- Raw logs: `/Users/yang/orca/projects/Final-Project/docs/measurements/raw/2026-12-05-ha-dr/ci/task2-step3-apply.txt`; `task2-step3-pytest.txt`; `task2-step3-actionlint.txt`; `task2-step3-ruff.txt`; `task2-step3-image-tag.txt`; `task2-step3-commit.txt`.
- Code commit: `76fdb20f4af4d37f550ae9761afd89c0766a61fc`.
- Changed live state: none.

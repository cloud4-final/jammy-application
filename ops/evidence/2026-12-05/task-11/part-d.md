# Task 11 Part D: isolated A-B-A drill

## Scope and implementation

Implemented only the Part D paths: the isolated drill driver, Compose environment and stack, k3d values and filler deployment, signed client, measurement helper, and six measurement tests. The test file was written before `measure.py`; the first run failed during collection with the expected `ModuleNotFoundError: No module named 'measure'`.

The branch was created from `origin/ha-dr/integration`. Its observed tip was `4a91533f1cadfb9a9a440cd7496bafb61590a6b5`, which includes the Task 1 follow-up merge after the plan's noted `a8eef3d` tip; it did not overlap the Part D paths.

## Verification

| Command | Result |
|---|---|
| `uv run --no-project --python 3.14.10 --with pytest==9.1.1 pytest ops/dr/tests/test_measure.py` | 6 passed in 0.03s |
| `shellcheck -x ops/dr/drill-isolated.sh ops/dr/env/compose.sh ops/dr/env/k3d.sh` | Exit 0, no findings |
| `docker compose -f ops/dr/drill/compose.yml -p jammy-drill config -q` | Exit 0 |
| `git diff --check` | Exit 0 |

The drill was not run. No Docker build, container start, k3d cluster, SSH session, or live cluster access was performed. The verification command above only parsed Compose configuration.

## External load test sources

The adjacent Final-Project repository contains the references used by this implementation:

- `/Users/yang/orca/projects/Final-Project/loadtest/k3s/control_probe.py` — its `request()` signing input was used to implement signing locally in `ops/dr/drill/client.py`.
- `/Users/yang/orca/projects/Final-Project/loadtest/perf/loadgen/Dockerfile` — `drill-isolated.sh` uses `/Users/yang/orca/projects/Final-Project` as its default build context and allows overriding it with `JAMMY_FINAL_PROJECT_ROOT`; it prints a clear error if the Dockerfile is absent. No loadgen source was copied, and no image was built.

## Coordinator ruling and deviation

The coordinator approved recording `docker system df` output while using host `df -Pk "$HOME"` free bytes as the Step 1 capacity proxy. The drill labels this value `host free (proxy for Docker disk)` in its output and fallback log; this is the plan's 20 GB threshold with the approved proxy.

A one-off read-only `docker system df` probe during clarification returned a Docker daemon snapshot `NotFound` error; no container was started and the result was not used for the capacity decision. The planned Step 1 script will save its own `docker system df` output for the record.

Implementation commit: `2f74211c3687a3e4096576458c5a649989e65917` (`test(ops): isolated A-B-A switch drill`). The evidence is committed separately after this file is added.

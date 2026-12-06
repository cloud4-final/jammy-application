# Task 8 Step 9
- Executed by: Lead 3 implementer
- Time (UTC start–end): 2026-12-06T13:49:17Z – 2026-12-06T14:06:17Z
- Commit: `ff9db63` (pre-Step-9 head; this evidence is included in the following commit)

## Executed commands

```sh
S=$RAW/step-9
ops/db/isolated/destroy-5433.sh 2>&1 | tee "$S/destroy.log"

# Per-node checks from §8.6. Sent the checks to `bash -s` on each node so
# pgrep -af did not match the remote verification shell itself.
for n in db-main db-a1 db-a2; do
  ssh "$n" bash -s <<'REMOTE'
ss -ltnH | awk '{print $4}' | grep -E ':(5433|5434|12379|12380|8009)$' || echo no-listener
pgrep -af 'etcd|patroni|hadr543' || echo no-process
ls -d /var/lib/postgresql/17/hadr* /etc/postgresql/17/hadr* /opt/jammy-hadr-5433 /etc/jammy-hadr-5433 /var/lib/jammy-hadr-5433 /etc/systemd/system/jammy-hadr-* /var/lib/postgresql/.pgpass-hadr5433 2>/dev/null || echo no-files
pg_lsclusters -h
REMOTE
done > "$S/checks.txt"
ssh app-main 'ls -d ~/hadr-task08 2>/dev/null || echo no-app-files' >> "$S/checks.txt"
{ ls -d "$HOME"/.cache/jammy-hadr-5433 2>/dev/null || echo no-mac-hadr-path; } >> "$S/checks.txt"

# Production replication checks before and after: string_agg(application_name
# || ':' || sync_state, ',' ORDER BY application_name) on db-main:5432.

# compare.sh with KUBECONFIG_A set to a temporary flattened copy whose server
# was https://127.0.0.1:16445. The own SSH forward used the API host resolved
# by `ssh -G cp-main`; saved tunnel PID 93928 was terminated after comparison.
KUBECONFIG_A="$cfg" ops/baseline/compare.sh "$BASE" > "$S/compare.txt" 2>&1
```

Local port 16444 was already occupied by SSH PID 88078, so I did not use or stop it. The coordinator authorized port 16445; I checked it free, opened my own tunnel, and closed only saved PID 93928. The final read-only check still found a listener on 16444 (then PID 99838); it was also left untouched. An initial detached tunnel launch exited before readiness and left no listener; the successful run used a supervised shell session. The temporary kubeconfig was removed after compare.

## Results

| Check | Expected | Actual | Source |
|---|---|---|---|
| Isolated lane destroy | `DESTROY_OK` | `DESTROY_OK` at `2026-12-06T13:51:55Z` | `$RAW/step-9/destroy.log` |
| DB-node listeners on 5433/5434/12379/12380/8009 | `no-listener` on all three nodes | `no-listener` on db-main, db-a1, db-a2 | `$RAW/step-9/checks.txt` |
| Temporary processes | `no-process` on all three nodes | `no-process` on db-main, db-a1, db-a2 | `$RAW/step-9/checks.txt` |
| Temporary files and units | `no-files` on all three nodes | `no-files` on db-main, db-a1, db-a2 | `$RAW/step-9/checks.txt` |
| PostgreSQL clusters | Only `17 main 5432 online` per node | Exactly `17 main 5432 online` on db-main, db-a1, db-a2 | `$RAW/step-9/checks.txt` |
| app-main Task 8 files | `no-app-files` | `no-app-files` | `$RAW/step-9/checks.txt` |
| Mac Task 8 cache path | `no-mac-secrets` (target path absent) | `no-mac-hadr-path` so the §8.0 scan stays clear | `$RAW/step-9/checks.txt` |
| Production 5432 replication before | `db_a1:quorum,db_a2:quorum,db_b2:async` | `db_a1:quorum,db_a2:quorum,db_b2:async` | `$RAW/step-9/production-5432-before.txt` |
| Production 5432 replication after | Same string as before | `db_a1:quorum,db_a2:quorum,db_b2:async` | `$RAW/step-9/production-5432-after.txt` |
| Baseline comparison | `compare_exit=0` | `compare_exit=1`; the diffs below are all outside the Task 8 lane | `$RAW/step-9/compare.txt` |
| Task 8 lane diff count | `0` | `0` | `$RAW/step-9/compare.txt` and attribution below |
| Raw evidence scan | 0 matches for `password=`, `secret`, or `HMAC` | 0 lines | `grep -RIiE 'password=|secret|HMAC' $RAW/step-9/` |
| Worker memory sampler | Stopped after destroy and no temporary processes | PID 80441 was not running at the post-destroy check; no signal was sent. The lead guard continued through `22:51:45` local and logged `no temp clusters, exit`. | `$RAW/step-9/sampler-status.txt`, `$RAW/step-1-rebuild/mem-jammy-a2.log`, `$RAW/lead-guard/mem.log` |
| Own compare tunnel | Close only the saved PID | PID 93928 closed; port 16445 is free | `$RAW/step-9/tunnel.pid`, `$RAW/step-9/tunnel-status.txt` |

### Compare diff attribution

Every changed line is outside the Task 8 lane. Each hunk’s headers and context lines identify the paths listed here; the changed data lines are attributed individually by file.

| Diff path | Changed line(s) | Task 8 lane? | Attribution |
|---|---|---|---|
| `k3s-config/cp-a1.files` | Added `config.yaml.bak-20261205` | No | Task 9 k3s grace-period rollout backup |
| `k3s-config/cp-a1.yaml` | Added `node-monitor-grace-period=20s` | No | Task 9 k3s grace-period configuration |
| `k3s-config/cp-a2.files` | Added `config.yaml.bak-20261205` | No | Task 9 k3s grace-period rollout backup |
| `k3s-config/cp-a2.yaml` | Added `node-monitor-grace-period=20s` | No | Task 9 k3s grace-period configuration |
| `k3s-config/cp-b2.files` | Added `config.yaml.bak-20261205` | No | Task 9 k3s grace-period rollout backup |
| `k3s-config/cp-b2.yaml` | Added `node-monitor-grace-period=20s` | No | Task 9 k3s grace-period configuration |
| `k3s-config/cp-main.files` | Added `config.yaml.bak-20261205` | No | Task 9 k3s grace-period rollout backup |
| `k3s-config/cp-main.yaml` | Added `node-monitor-grace-period=20s` | No | Task 9 k3s grace-period configuration |
| `nats-streams.json` | Two occurrences changed from `discard: new` to `discard: old` | No | Task 12 NATS stream changes |

Full diff output from `$RAW/step-9/compare.txt`:

```text
collect.sh: wrote 22 files to /var/folders/6c/gw5xp4_j1nnd4kl7tqzq6rf80000gn/T/tmp.k48M1XqWvL/current
--- baseline/k3s-config/cp-a1.files
+++ current/k3s-config/cp-a1.files
@@ -1,3 +1,4 @@
 config.yaml
+config.yaml.bak-20261205
 join-token
 k3s.yaml
--- baseline/k3s-config/cp-a1.yaml
+++ current/k3s-config/cp-a1.yaml
@@ -6,3 +6,4 @@
   - jammy.io/role=control-plane
 disable:
   - traefik
+kube-controller-manager-arg: ["node-monitor-grace-period=20s"]
--- baseline/k3s-config/cp-a2.files
+++ current/k3s-config/cp-a2.files
@@ -1,3 +1,4 @@
 config.yaml
+config.yaml.bak-20261205
 join-token
 k3s.yaml
--- baseline/k3s-config/cp-a2.yaml
+++ current/k3s-config/cp-a2.yaml
@@ -6,3 +6,4 @@
   - jammy.io/role=control-plane
 disable:
   - traefik
+kube-controller-manager-arg: ["node-monitor-grace-period=20s"]
--- baseline/k3s-config/cp-b2.files
+++ current/k3s-config/cp-b2.files
@@ -1,2 +1,3 @@
 config.yaml
+config.yaml.bak-20261205
 k3s.yaml
--- baseline/k3s-config/cp-b2.yaml
+++ current/k3s-config/cp-b2.yaml
@@ -2,3 +2,4 @@
 node-label:
   - jammy.io/site=site-b
   - jammy.io/role=control-plane
+kube-controller-manager-arg: ["node-monitor-grace-period=20s"]
--- baseline/k3s-config/cp-main.files
+++ current/k3s-config/cp-main.files
@@ -1,2 +1,3 @@
 config.yaml
+config.yaml.bak-20261205
 k3s.yaml
--- baseline/k3s-config/cp-main.yaml
+++ current/k3s-config/cp-main.yaml
@@ -5,3 +5,4 @@
   - jammy.io/role=control-plane
 disable:
   - traefik
+kube-controller-manager-arg: ["node-monitor-grace-period=20s"]
--- baseline/nats-streams.json
+++ current/nats-streams.json
@@ -261,7 +261,7 @@
       "consumer_limits": {},
       "deny_delete": false,
       "deny_purge": false,
-      "discard": "new",
+      "discard": "old",
       "duplicate_window": 120000000000,
       "max_age": 21600000000000,
       "max_bytes": 5368709120,
@@ -302,7 +302,7 @@
       "consumer_limits": {},
       "deny_delete": false,
       "deny_purge": false,
-      "discard": "new",
+      "discard": "old",
       "duplicate_window": 120000000000,
       "max_age": 21600000000000,
       "max_bytes": 5368709120,
+compare.sh: differences found
+compare_exit=1
+```
+
+## Changed operating state
+
+The isolated 5433/5434 clusters and Task 8 temporary files, processes, units, app files, and local cache path were removed. Only the production `17 main 5432` cluster remains on each DB node; the production replication string was unchanged. The comparison found only the listed Task 9 and Task 12 differences; no site A or production changes were made by this Step 9 run.
+
+## Revert status
+
+`DESTROY_OK`; all Task 8 lane checks are clear. No additional cleanup was needed.
+EOF

git status --short --branch

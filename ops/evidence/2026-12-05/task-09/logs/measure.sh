#!/usr/bin/env bash
# measure.sh: stop the k3d agent, print seconds until NotReady, start it again.
set -euo pipefail
node=k3d-t9-agent-0
sleep 30
docker stop $node >/dev/null
t0=$(python3 -c 'import time;print(time.time())')
for _ in $(seq 120); do
  st=$(kubectl --request-timeout=3s get node $node -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || true)
  if [ -n "$st" ] && [ "$st" != True ]; then
    python3 -c "import time;print(f'notready_seconds={time.time()-$t0:.1f}')"; break
  fi
  sleep 1
done
docker start $node >/dev/null
sleep 10
kubectl wait --for=condition=Ready node/$node --timeout=180s

#!/usr/bin/env bash
# Task 5 Step 4: k3d rehearsal of "helm upgrade with one node cordoned".
# Usage: REPO=<worktree root> TAG=0.1.0-0078dd3 bash k3d-ha-upgrade.sh
set -euo pipefail
repo=${REPO:?Set REPO to the jammy-application worktree root}
tag=${TAG:?Set TAG}
cd "$repo"
chart=deploy/helm/jammy-platform
compose_dir=deploy/compose
registry=ghcr.io/cloud4-final/jammy-application
project=jammy-ha-k3d
network="${project}_default"
export COMPOSE_PROJECT_NAME=$project JAMMY_SYNC_STANDBY='ANY 1 (standby1)'
compose=(docker compose -f "$compose_dir/docker-compose.yml" --profile split)
kubeconfig=$(mktemp)
export KUBECONFIG=$kubeconfig
cleanup() {
    result=$?
    set +e
    if (( result != 0 )); then kubectl -n jammy get pods,events -o wide >&2; fi
    k3d cluster delete "$project"
    "${compose[@]}" down --volumes
    rm -f "$kubeconfig"
    exit "$result"
}
trap cleanup EXIT

images=()
for service in instruction-api dispatcher ingest-go processor-go archiver-go portal-publisher plantsim migrate; do
    image="$registry/$service:$tag"
    docker image inspect "$image" >/dev/null 2>&1 || docker pull "$image"
    images+=("$image")
done

"${compose[@]}" up --wait --wait-timeout 120 pg-primary pg-standby nats seaweedfs elasticmq dynamodb-local
"$compose_dir/aws/init-aws.sh" init
ip() { docker inspect --format "{{with index .NetworkSettings.Networks \"$network\"}}{{.IPAddress}}{{end}}" "$("${compose[@]}" ps --quiet "$1")"; }

k3d cluster create "$project" --agents 3 --network "$network" \
    --image rancher/k3s:v1.37.2-k3s1 --no-lb \
    --kubeconfig-update-default=false --kubeconfig-switch-context=false \
    --k3s-arg '--disable=traefik,servicelb@server:*' --timeout 180s
k3d kubeconfig get "$project" > "$kubeconfig"
k3d image import --cluster "$project" "${images[@]}"
# agent-0 = app-main, agent-1 = app-a1, agent-2 = app-a2 (labels copied from site A, 2026-12-05)
kubectl label node "k3d-$project-agent-0" jammy.io/role=app role=control
kubectl label node "k3d-$project-agent-1" jammy.io/role=app role=ingest jammy.io/ingest-instance=a1
kubectl label node "k3d-$project-agent-2" jammy.io/role=app role=ingest jammy.io/ingest-instance=a2
kubectl taint node "k3d-$project-server-0" k3d-server=true:NoSchedule

nats="nats://$(ip nats):4222"
kubectl create namespace jammy
kubectl -n jammy create secret generic jammy-platform-secrets \
    --from-literal="DATABASE_URL=postgres://jammy:jammy@$(ip pg-primary):5432/jammy?sslmode=disable" \
    --from-literal='HMAC_KEYS={"key-a":"fixture-secret"}' \
    --from-literal="NATS_URL=$nats" --from-literal="NATS_URL_A1=$nats" --from-literal="NATS_URL_A2=$nats" \
    --from-literal=AWS_ACCESS_KEY_ID=jammy --from-literal=AWS_SECRET_ACCESS_KEY=jammy
kubectl -n jammy create secret generic jammy-meter-s3 \
    --from-literal=AWS_ACCESS_KEY_ID=jammy --from-literal=AWS_SECRET_ACCESS_KEY=jammy

overrides=(
    -f deploy/helm/site-values/site-a.yaml
    --set-string "global.image.tag=$tag"
    --set-string "global.s3.endpoint=http://$(ip seaweedfs):8333"
    --set-string global.s3.bucket=jammy-local
    --set-string global.s3.caConfigMap=
    --set global.controlEvents.replicas=1
    --set operator-dashboard.enabled=false
)
helm install jammy-platform "$chart" --namespace jammy "${overrides[@]}" --wait=watcher --timeout 5m
kubectl -n jammy wait --for=condition=Ready pods --all --timeout=120s
kubectl get priorityclass jammy-control jammy-data
kubectl -n jammy get pods -o wide

kubectl cordon "k3d-$project-agent-0"
start=$(date +%s)
helm upgrade jammy-platform "$chart" --namespace jammy "${overrides[@]}" \
    --set-string global.environment=k3d-ha-rollout --wait=watcher --timeout 60s
for d in $(kubectl -n jammy get deploy -o name); do
    kubectl -n jammy rollout status "$d" --timeout=5s
done
elapsed=$(( $(date +%s) - start ))
kubectl -n jammy get pods -o wide
pending=$(kubectl -n jammy get pods --field-selector=status.phase=Pending --no-headers 2>/dev/null | wc -l | tr -d ' ')
on_cordoned=$(kubectl -n jammy get pods -o wide --no-headers | awk -v n="k3d-$project-agent-0" '$7==n' | wc -l | tr -d ' ')
echo "ROLLOUT_SECONDS=$elapsed PENDING_PODS=$pending PODS_ON_CORDONED_NODE=$on_cordoned"
(( elapsed <= 60 && pending == 0 && on_cordoned == 0 ))
echo "K3D_HA_UPGRADE=PASS"

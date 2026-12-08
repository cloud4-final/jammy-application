#!/usr/bin/env bash
set -euo pipefail

case "${1:-}" in
    init|check) action=$1 ;;
    *) echo "Usage: $0 init|check" >&2; exit 2 ;;
esac

compose_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$compose_dir"
compose=(docker compose --profile mvp)
lease_settings=$("${compose[@]}" config --environment | sed -n '/^LEASE_TABLE=/p; /^LEASE_KEY_NAME=/p')
lease_table=$(printf '%s\n' "$lease_settings" | sed -n 's/^LEASE_TABLE=//p')
lease_key_name=$(printf '%s\n' "$lease_settings" | sed -n 's/^LEASE_KEY_NAME=//p')
s3_address=$("${compose[@]}" port seaweedfs 8333)
sqs_address=$("${compose[@]}" port elasticmq 9324)
ddb_address=$("${compose[@]}" port dynamodb-local 8000)

cd ../..
export LEASE_TABLE="${lease_table:-jammy-site-lease}" LEASE_KEY_NAME="${lease_key_name:-lease_id}"
export LOCAL_S3_ENDPOINT="http://$s3_address" LOCAL_SQS_ENDPOINT="http://$sqs_address"
export LOCAL_DYNAMODB_ENDPOINT="http://$ddb_address"
exec go run ./deploy/compose/aws "$action"

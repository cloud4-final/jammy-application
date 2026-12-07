#!/usr/bin/env bash
set -euo pipefail

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
installer="$script_dir/install.sh"

dry_run_output=$(bash "$installer")
[[ "$dry_run_output" == *"DRY RUN"* ]]
[[ "$dry_run_output" == *"No files or services were changed"* ]]

set +e
apply_output=$(bash "$installer" --apply --env-file "$script_dir/missing.env" 2>&1)
apply_status=$?
set -e
[[ $apply_status -ne 0 ]]
[[ "$apply_output" == *"env file does not exist"* ]]

printf 'relay installer safety checks passed\n'

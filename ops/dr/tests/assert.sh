#!/usr/bin/env bash

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
cd "$ROOT" || exit

TEST_ROOT=$(mktemp -d)
case_index=0
TEST_NAME=
DR_STATE=
DR_CALLS=
DR_EVIDENCE_DIR=
OUT=
RC=0
trap 'rm -rf "$TEST_ROOT"' EXIT

new_case() {
  case_index=$((case_index + 1))
  local dir="$TEST_ROOT/case-$case_index"
  mkdir -p "$dir/state" "$dir/evidence"
  DR_STATE="$dir/state"
  DR_CALLS="$dir/calls"
  DR_EVIDENCE_DIR="$dir/evidence"
  OUT="$dir/output"
  : >"$DR_CALLS"
  export DR_STATE DR_CALLS DR_EVIDENCE_DIR
}

fail() {
  printf 'FAIL %s: %s\n' "$TEST_NAME" "$*" >&2
  if [[ -f "$OUT" ]]; then
    printf '%s\n' '--- output ---' >&2
    cat "$OUT" >&2
  fi
  if [[ -f "$DR_CALLS" ]]; then
    printf '%s\n' '--- calls ---' >&2
    cat "$DR_CALLS" >&2
  fi
  exit 1
}

run() {
  TEST_NAME=$1
  local script=$2 env_spec=$3
  shift 3
  new_case

  local -a env_args=()
  if [[ -n "$env_spec" ]]; then
    read -r -a env_args <<<"$env_spec"
  fi

  if env "${env_args[@]}" "ops/dr/$script" --env ops/dr/tests/stub-env.sh "$@" >"$OUT" 2>&1; then
    RC=0
  else
    RC=$?
  fi
}

rc() {
  local expected=$1
  [[ "$RC" == "$expected" ]] || fail "exit $RC, want $expected"
}

out() {
  local expected=$1
  grep -Fq -- "$expected" "$OUT" || fail "output missing: $expected"
}

count() {
  local prefix=$1 expected=$2 actual
  actual=$(awk -v prefix="$prefix" 'index($0, prefix) == 1 { n++ } END { print n + 0 }' "$DR_CALLS")
  [[ "$actual" == "$expected" ]] || fail "calls for '$prefix': $actual, want $expected"
}

order() {
  local prefix line after=0
  for prefix in "$@"; do
    line=$(awk -v prefix="$prefix" -v after="$after" \
      'NR > after && index($0, prefix) == 1 { print NR; exit }' "$DR_CALLS")
    [[ -n "$line" ]] || fail "call order missing '$prefix' after line $after"
    after=$line
  done
}

file() {
  local name=$1 expected=$2 actual
  [[ -f "$DR_EVIDENCE_DIR/$name" ]] || fail "missing file $name"
  actual=$(cat "$DR_EVIDENCE_DIR/$name")
  [[ "$actual" == "$expected" ]] || fail "$name contains '$actual', want '$expected'"
}

ok() {
  printf 'ok %s\n' "$TEST_NAME"
}

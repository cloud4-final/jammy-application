#!/usr/bin/env bash
set -euo pipefail

if [[ ${1:-} == generate ]]; then
  output=$3
  mkdir -p "$output/libs/go/pb/jammyv1"
  printf 'generated Go\n' > "$output/libs/go/pb/jammyv1/envelope.pb.go"
  exit 0
fi

script="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
cp Makefile "$scratch/"
cd "$scratch"

make proto BUF="bash $script"
make proto-check BUF="bash $script"

directory=libs/go/pb/jammyv1
mv "$directory" saved
if make proto-check BUF="bash $script" > result.log 2>&1; then
  printf 'proto-check passed with %s missing\n' "$directory" >&2
  exit 1
fi
cat result.log
grep -F "$directory/" result.log >/dev/null
mv saved "$directory"

touch "$directory/stale.pb.go"
if make proto-check BUF="bash $script" > result.log 2>&1; then
  printf 'proto-check passed with a stale generated file\n' >&2
  exit 1
fi
grep -F "Stale generated file: $directory/stale.pb.go" result.log

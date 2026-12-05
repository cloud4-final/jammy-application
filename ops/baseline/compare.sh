#!/usr/bin/env bash
# shellcheck source-path=SCRIPTDIR
# Usage: ops/baseline/compare.sh [--except <file>] <baseline-dir>
# Collects the current state with collect.sh (same code path) into a temp dir
# and diffs it against <baseline-dir>.
# Exit: 0 no difference, 1 differences printed, 2 usage or collection error.
# Exceptions file: one "<relative-path><TAB><ERE>" per line; matching lines are
# removed from both sides of that file before diffing. '#' lines are comments.
set -euo pipefail

here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
source "$here/lib.sh"

except=''
if [[ ${1:-} == --except ]]; then
    except=${2:-}
    if [[ ! -f $except ]]; then
        echo "compare.sh: exceptions file not found: $except" >&2
        exit 2
    fi
    shift 2
fi
base=${1:-}
if [[ -z $base || ! -d $base ]]; then
    echo 'usage: compare.sh [--except <file>] <baseline-dir>' >&2
    exit 2
fi

# COLLECT_CMD is only overridden by ops/baseline/tests/test_compare.sh.
collect=${COLLECT_CMD:-$here/collect.sh}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

if ! "$collect" "$work/current" >&2; then
    echo 'compare.sh: collection failed' >&2
    exit 2
fi

status=0
while IFS= read -r rel; do
    b=$base/$rel
    c=$work/current/$rel
    if [[ ! -f $b ]]; then
        echo "ONLY IN CURRENT: $rel"
        status=1
        continue
    fi
    if [[ ! -f $c ]]; then
        echo "ONLY IN BASELINE: $rel"
        status=1
        continue
    fi
    if ! diff -u --label "baseline/$rel" --label "current/$rel" \
        <(apply_exceptions "$except" "$rel" < "$b") \
        <(apply_exceptions "$except" "$rel" < "$c"); then
        status=1
    fi
done < <({ (cd "$base" && find . -type f); (cd "$work/current" && find . -type f); } | sed 's#^\./##' | LC_ALL=C sort -u)

if ((status == 0)); then
    echo 'compare.sh: no differences'
else
    echo 'compare.sh: differences found'
fi
exit "$status"

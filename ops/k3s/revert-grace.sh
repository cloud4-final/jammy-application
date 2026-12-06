#!/usr/bin/env bash
# Usage: revert-grace.sh <server> [<server> ...]
# Restores /etc/rancher/k3s/config.yaml from config.yaml.bak-20261205 and
# restarts k3s, one server at a time, with the same checks as apply-grace.sh.
set -euo pipefail
GRACE_MODE=revert exec "$(dirname "$0")/apply-grace.sh" "$@"

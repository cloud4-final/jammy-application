#!/usr/bin/env bash
set -euo pipefail

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
mode=dry-run
mode_seen=0
binary_source=/home/yang/vmagent/vmagent-prod
env_file=${JAMMY_OBS_RELAY_ENV_FILE:-"$script_dir/jammy-obs-relay.env"}
service_user=jammy-relay
binary_dir=/opt/jammy-obs-relay
binary_destination=$binary_dir/vmagent-relay
unit_destination=/etc/systemd/system/jammy-obs-relay.service
env_destination=/etc/default/jammy-obs-relay
state_directory=/var/lib/jammy-obs-relay

usage() {
  cat <<'USAGE'
Usage: install.sh [--dry-run | --apply] [--env-file PATH] [--binary PATH]

The default is --dry-run. --apply requires root, a vmagent binary, a completed
environment file, systemd, and the br-svc address assigned to this host.
USAGE
}

fail() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

while (($# > 0)); do
  case "$1" in
    --dry-run|--apply)
      ((mode_seen == 0)) || fail 'choose only one of --dry-run and --apply'
      mode_seen=1
      mode=${1#--}
      shift
      ;;
    --env-file)
      (($# >= 2)) || fail '--env-file requires a path'
      env_file=$2
      shift 2
      ;;
    --binary)
      (($# >= 2)) || fail '--binary requires a path'
      binary_source=$2
      shift 2
      ;;
    --help|-h)
      usage
      exit 0
      ;;
    *)
      usage >&2
      fail "unknown argument: $1"
      ;;
  esac
done

if [[ "$mode" == dry-run ]]; then
  printf 'DRY RUN: no files or services will be changed.\n'
  printf 'Would install the supplied vmagent binary as %s.\n' "$binary_destination"
  printf 'Would install the supplied env file as %s.\n' "$env_destination"
  printf 'Would install %s as %s.\n' "$script_dir/jammy-obs-relay.service" "$unit_destination"
  printf 'Would create system user %s and state directory %s.\n' "$service_user" "$state_directory"
  printf 'Would run: systemctl daemon-reload && systemctl enable --now jammy-obs-relay\n'
  printf 'No files or services were changed. Use --apply to perform these steps.\n'
  exit 0
fi

[[ -f "$env_file" ]] || fail "env file does not exist: $env_file"
[[ -x "$binary_source" ]] || fail "vmagent binary is missing or not executable: $binary_source"
[[ $EUID -eq 0 ]] || fail '--apply must run as root'
[[ $(uname -s) == Linux ]] || fail '--apply is supported only on Linux hosts'

for command_name in systemctl ip ss getent groupadd useradd install mv awk grep; do
  command -v "$command_name" >/dev/null 2>&1 || fail "required command is missing: $command_name"
done

RELAY_LISTEN_ADDR=
OBS_REMOTE_WRITE_URL=
RELAY_STORAGE_PATH=
RELAY_MAX_DISK_USAGE=
while IFS= read -r line || [[ -n "$line" ]]; do
  [[ -z "$line" || "$line" == \#* ]] && continue
  [[ "$line" =~ ^(RELAY_LISTEN_ADDR|OBS_REMOTE_WRITE_URL|RELAY_STORAGE_PATH|RELAY_MAX_DISK_USAGE)=([^[:space:]]+)$ ]] || fail 'env file contains an unexpected line'
  key=${BASH_REMATCH[1]}
  value=${BASH_REMATCH[2]}
  case "$key" in
    RELAY_LISTEN_ADDR)
      [[ -z "$RELAY_LISTEN_ADDR" ]] || fail 'env file repeats RELAY_LISTEN_ADDR'
      RELAY_LISTEN_ADDR=$value
      ;;
    OBS_REMOTE_WRITE_URL)
      [[ -z "$OBS_REMOTE_WRITE_URL" ]] || fail 'env file repeats OBS_REMOTE_WRITE_URL'
      OBS_REMOTE_WRITE_URL=$value
      ;;
    RELAY_STORAGE_PATH)
      [[ -z "$RELAY_STORAGE_PATH" ]] || fail 'env file repeats RELAY_STORAGE_PATH'
      RELAY_STORAGE_PATH=$value
      ;;
    RELAY_MAX_DISK_USAGE)
      [[ -z "$RELAY_MAX_DISK_USAGE" ]] || fail 'env file repeats RELAY_MAX_DISK_USAGE'
      RELAY_MAX_DISK_USAGE=$value
      ;;
  esac
done < "$env_file"

[[ -n "$RELAY_LISTEN_ADDR" && -n "$OBS_REMOTE_WRITE_URL" && -n "$RELAY_STORAGE_PATH" && -n "$RELAY_MAX_DISK_USAGE" ]] || fail 'env file must set all four relay values'
[[ "$RELAY_LISTEN_ADDR" == *:8429 ]] || fail 'RELAY_LISTEN_ADDR must use TCP port 8429'
listen_host=${RELAY_LISTEN_ADDR%:8429}
[[ "$listen_host" =~ ^[0-9]{1,3}(\.[0-9]{1,3}){3}$ ]] || fail 'RELAY_LISTEN_ADDR must be the IPv4 address assigned to br-svc'
[[ "$listen_host" != 0.0.0.0 && "$listen_host" != 127.0.0.1 ]] || fail 'RELAY_LISTEN_ADDR must bind the br-svc address, not a wildcard or loopback'
[[ "$OBS_REMOTE_WRITE_URL" == http://* || "$OBS_REMOTE_WRITE_URL" == https://* ]] || fail 'OBS_REMOTE_WRITE_URL must use http or https'
[[ "$OBS_REMOTE_WRITE_URL" == *:8428/api/v1/write && "$OBS_REMOTE_WRITE_URL" != *@* ]] || fail 'OBS_REMOTE_WRITE_URL must end with :8428/api/v1/write and contain no user info'
[[ "$RELAY_STORAGE_PATH" == "$state_directory" ]] || fail 'RELAY_STORAGE_PATH must be /var/lib/jammy-obs-relay'
[[ "$RELAY_MAX_DISK_USAGE" == 2GB ]] || fail 'RELAY_MAX_DISK_USAGE must be 2GB'

br_svc_addresses=$(ip -4 -o address show dev br-svc | awk '{split($4, address, "/"); print address[1]}')
printf '%s\n' "$br_svc_addresses" | grep -Fxq "$listen_host" || fail 'RELAY_LISTEN_ADDR is not assigned to the br-svc interface'
if ss -H -ltn 'sport = :8429' | grep -q . && ! systemctl is-active --quiet jammy-obs-relay; then
  fail 'TCP port 8429 already has a listener outside an active jammy-obs-relay service'
fi

getent group "$service_user" >/dev/null 2>&1 || groupadd --system "$service_user"
id -u "$service_user" >/dev/null 2>&1 || useradd --system --gid "$service_user" --home-dir "$state_directory" --shell /usr/sbin/nologin "$service_user"
install -d -o root -g root -m 0755 "$binary_dir"
install -d -o "$service_user" -g "$service_user" -m 0750 "$state_directory"
install -o root -g root -m 0755 "$binary_source" "$binary_destination.tmp"
mv -f "$binary_destination.tmp" "$binary_destination"
install -d -o root -g root -m 0755 /etc/default
install -o root -g root -m 0644 "$env_file" "$env_destination"
install -d -o root -g root -m 0755 /etc/systemd/system
install -o root -g root -m 0644 "$script_dir/jammy-obs-relay.service" "$unit_destination"
systemctl daemon-reload
systemctl enable --now jammy-obs-relay
printf 'Installed and enabled jammy-obs-relay. Check status with: systemctl status jammy-obs-relay\n'

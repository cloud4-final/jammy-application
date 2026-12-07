#!/usr/bin/env bash
# shellcheck shell=bash
# Shared settings for ops/db scripts (Task 8, 2026-12-05). Source only; runs on the Mac (bash 3.2).

DB_NODES="db-main db-a1 db-a2"
SSH_OPTS="-o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=15"
export DB_NODES SSH_OPTS

node_ip() {
  case "$1" in
    db-main) echo 10.11.11.1 ;;
    db-a1) echo 10.11.21.1 ;;
    db-a2) echo 10.11.31.1 ;;
    *) echo "unknown node: $1" >&2; return 2 ;;
  esac
}

node_member() {
  case "$1" in
    db-main) echo db_main ;;
    db-a1) echo db_a1 ;;
    db-a2) echo db_a2 ;;
    *) echo "unknown node: $1" >&2; return 2 ;;
  esac
}

member_node() {
  case "$1" in
    db_main) echo db-main ;;
    db_a1) echo db-a1 ;;
    db_a2) echo db-a2 ;;
    *) echo "unknown member: $1" >&2; return 2 ;;
  esac
}

# hadr_port_vars PORT: sets every path, unit and port derived from the PostgreSQL port.
# 5432 is the production cluster; 5433 is the isolated temporary cluster and never touches 5432.
hadr_port_vars() {
  case "$1" in
    5432)
      CLUSTER=main; SCOPE=jammy-a; ETCD_CLIENT=2379; ETCD_PEER=2380; REST_PORT=8008
      B2_NODE=db-b2; B2_CLUSTER=main; B2_PORT=5432 ;;
    5433)
      CLUSTER=hadr5433; SCOPE=jammy-a-5433; ETCD_CLIENT=12379; ETCD_PEER=12380; REST_PORT=8009
      B2_NODE=db-a2; B2_CLUSTER=hadr5434; B2_PORT=5434 ;;
    *) echo "unsupported port: $1 (use 5432 or 5433)" >&2; return 2 ;;
  esac
  PG_PORT=$1
  PGDATA=/var/lib/postgresql/17/$CLUSTER
  ETC_DIR=/etc/postgresql/17/$CLUSTER
  PG_UNIT=postgresql@17-$CLUSTER.service
  B2_PGDATA=/var/lib/postgresql/17/$B2_CLUSTER
  HADR_ROOT=/opt/jammy-hadr-$1
  HADR_ETC=/etc/jammy-hadr-$1
  HADR_VAR=/var/lib/jammy-hadr-$1
  ETCD_UNIT=jammy-hadr-etcd-$1.service
  PATRONI_UNIT=jammy-hadr-patroni-$1.service
  export CLUSTER SCOPE ETCD_CLIENT ETCD_PEER REST_PORT B2_NODE B2_CLUSTER B2_PORT PG_PORT PGDATA ETC_DIR \
    PG_UNIT B2_PGDATA HADR_ROOT HADR_ETC HADR_VAR ETCD_UNIT PATRONI_UNIT
}

# parse_port "$@": accepts no argument (5432) or --port N. Sets PORT.
parse_port() {
  PORT=5432
  while [ $# -gt 0 ]; do
    case "$1" in
      --port) [ $# -ge 2 ] || { echo "--port needs a value" >&2; return 2; }; PORT=$2; shift 2 ;;
      *) echo "unknown argument: $1" >&2; return 2 ;;
    esac
  done
  hadr_port_vars "$PORT"
}

on() {
  local host=$1
  shift
  # shellcheck disable=SC2086,SC2029
  ssh $SSH_OPTS "$host" "$@"
}

log() { printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >&2; }
die() { log "ERROR: $*"; exit "${2:-1}"; }

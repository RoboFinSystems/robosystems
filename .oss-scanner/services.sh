#!/usr/bin/env bash
# Start (or stop) the PostgreSQL and Valkey servers the test suite expects, inside the
# OSS Scanner image. Idempotent: safe to run in every new shell.
#   .oss-scanner/services.sh        start both, create the two databases if missing
#   .oss-scanner/services.sh stop   stop both
set -euo pipefail

read -r PG_VERSION PG_CLUSTER < <(pg_lsclusters -h | awk 'NR==1 {print $1, $2}')

if [[ "${1:-start}" == "stop" ]]; then
  pg_ctlcluster "$PG_VERSION" "$PG_CLUSTER" stop || true
  valkey-cli -a valkey --no-auth-warning shutdown nosave 2>/dev/null || true
  exit 0
fi

if ! pg_ctlcluster "$PG_VERSION" "$PG_CLUSTER" status >/dev/null 2>&1; then
  pg_ctlcluster "$PG_VERSION" "$PG_CLUSTER" start
fi

psql_admin() { su postgres -c "psql -v ON_ERROR_STOP=1 -tAq $*"; }

# A throwaway server: trade durability for speed, as CI does.
psql_admin "-c \"ALTER USER postgres PASSWORD 'postgres'\""
for setting in "fsync = off" "synchronous_commit = off" "full_page_writes = off"; do
  psql_admin "-c \"ALTER SYSTEM SET $setting\""
done
psql_admin "-c 'SELECT pg_reload_conf()'" >/dev/null

for db in robosystems_test extensions; do
  if [[ -z "$(psql_admin "-c \"SELECT 1 FROM pg_database WHERE datname = '$db'\"")" ]]; then
    psql_admin "-c 'CREATE DATABASE $db'"
  fi
done

if ! valkey-cli -a valkey --no-auth-warning ping >/dev/null 2>&1; then
  valkey-server --port 6379 --requirepass valkey --daemonize yes --save "" --appendonly no
fi

valkey_up=false
for _ in $(seq 1 30); do
  if valkey-cli -a valkey --no-auth-warning ping >/dev/null 2>&1; then
    valkey_up=true
    break
  fi
  sleep 0.5
done
if [[ "$valkey_up" != true ]]; then
  echo "valkey did not answer within 15 seconds" >&2
  exit 1
fi
echo "postgres ${PG_VERSION}/${PG_CLUSTER} and valkey are up"

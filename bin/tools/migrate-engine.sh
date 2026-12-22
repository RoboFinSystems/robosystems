#!/bin/bash
# Carry a single node's graphs across a LadybugDB storage-format change.
#
#   bin/tools/migrate-engine.sh status
#   bin/tools/migrate-engine.sh cleanup
#
# and, run in order by `upgrade-to.sh <tag> --migrate-engine` around the image
# switch (not by hand):
#
#   export <from-tag> <from-format> <to-tag> <to-format>   on the old image
#   import                                                  on the new image
#   restore                                                 back, after an import
#   discard                                                 back, before an import
#
# A release whose engine writes a new storage format cannot open the old
# files. Forward, the graphs are exported to Parquet on the old engine and
# imported on the new one, with writes paused in between: export stops the API,
# the worker and the Dagster daemon (whose schedules write graphs), and they
# stay stopped until the import is verified, when upgrade-to brings the stack
# up. The jobs are the fleet's own (ladybug_migration_*_job), run here in the
# Dagster webserver container. The import keeps each original as
# <file>.pre-migration; going back before `cleanup` puts them back. `cleanup`
# deletes them once the new release has been used.
#
# The phase is kept in .local/engine-migration.json, which upgrade-to reads
# to decide what a move across formats needs.
set -euo pipefail

PROFILE=${PROFILE:-robosystems}
COMPOSE="docker compose -f compose.yaml --env-file .env --profile ${PROFILE}"
if grep -qsiE '^OPENSEARCH_ENABLED="?(true|1|yes|on)"?[[:space:]]*$' .env; then
  COMPOSE="$COMPOSE --profile opensearch"
fi
GRAPH_API=${GRAPH_API:-http://127.0.0.1:8001}
STATE=.local/engine-migration.json
WRITERS="api worker dagster-daemon"
JOB_TIMEOUT=${ENGINE_MIGRATION_TIMEOUT:-7200}

usage() {
  sed -n '4,13p' "$0" | sed 's/^# \{0,1\}//' >&2
  exit 2
}

die() {
  echo "❌ $*" >&2
  exit 1
}

[ $# -ge 1 ] || usage
VERB=$1
shift
case "$VERB" in
status | export | import | restore | discard | cleanup) ;;
*) usage ;;
esac

for tool in curl jq docker git; do
  command -v "$tool" >/dev/null 2>&1 || die "$tool is required by this command"
done
[ -f compose.yaml ] && [ -f .env ] || die "run from the checkout of the deployment (compose.yaml and .env)"

graph_status() {
  curl -sf --max-time 15 "$GRAPH_API/migration/status"
}

graph_databases() {
  curl -sf --max-time 30 "$GRAPH_API/databases" | jq -r '.databases | length'
}

wait_for_graph_api() {
  local waited=0
  until curl -sf --max-time 5 -o /dev/null "$GRAPH_API/health"; do
    [ "$waited" -lt 300 ] || die "the Graph API at $GRAPH_API did not answer for 300 seconds"
    sleep 5
    waited=$((waited + 5))
  done
}

# run_job <job> <run config as JSON>: in the webserver container, which the
# export and import never stop. The config travels on stdin, so nothing is
# written on the host.
run_job() {
  local job=$1 config=$2
  echo "$config" | ${COMPOSE} exec -T dagster-webserver sh -c \
    "cat >/tmp/${job}.yaml && timeout ${JOB_TIMEOUT} uv run dagster job execute -m robosystems.dagster -j ${job} -c /tmp/${job}.yaml"
}

# The engine version a release pins, for the manifest's record.
engine_version() {
  git show "$1:pyproject.toml" 2>/dev/null | sed -n 's/.*"ladybug==\([^"]*\)".*/\1/p' | head -1
}

state_get() {
  jq -r "$1" "$STATE"
}

require_phase() {
  [ -f "$STATE" ] || die "no engine migration in progress ($STATE does not exist)"
  [ "$(state_get .phase)" = "$1" ] || die "the engine migration is at phase '$(state_get .phase)', not '$1'"
}

# on_the_disk <action>: run the Graph API's restore or discard with the Graph
# API stopped, since both move files it may hold open.
on_the_disk() {
  ${COMPOSE} stop ${WRITERS} graph-api
  ${COMPOSE} run --rm --no-deps -T --entrypoint uv graph-api \
    run python -m robosystems.graph_api.core.migration_service "$1"
}

cmd_status() {
  if [ -f "$STATE" ]; then
    jq -r '"Engine migration: \(.phase), \(.from.tag) (format \(.from.format)) → \(.to.tag) (format \(.to.format)), \(.databases) database(s)"' "$STATE"
  else
    echo "No engine migration in progress."
  fi
  local status
  if status=$(graph_status); then
    echo "$status" | jq -r '"Graph API: export waiting to be imported: \(.migration_pending), import running: \(.migration_in_progress), originals kept (.pre-migration): \(.pre_migration_files | length)"'
  else
    echo "Graph API: not answering at $GRAPH_API"
  fi
}

cmd_export() {
  [ $# -eq 4 ] || usage
  local from_tag=$1 from_format=$2 to_tag=$3 to_format=$4 status databases config
  status=$(graph_status) || die "the Graph API at $GRAPH_API does not answer; the export runs on the running stack"
  [ "$(echo "$status" | jq -r .migration_in_progress)" = "false" ] || die "an import is already running on the Graph API"

  echo "⏸️  Pausing writes: stopping ${WRITERS}"
  ${COMPOSE} stop ${WRITERS}
  export_failed() {
    echo "↩️  Nothing has changed; restarting ${WRITERS}" >&2
    ${COMPOSE} start ${WRITERS} >&2 || true
    die "$1"
  }

  config=$(jq -n --arg s "$(engine_version HEAD)" --arg t "$(engine_version "$to_tag")" \
    '{ops: {export_all_instances: {config: {
      source_version: (if $s == "" then "unknown" else $s end),
      target_version: (if $t == "" then "unknown" else $t end)}}}}')
  echo "📦 Exporting every graph on the current engine (format ${from_format})"
  run_job ladybug_migration_export_job "$config" || export_failed "the export job failed; see its log above"

  status=$(graph_status) || export_failed "the Graph API stopped answering after the export"
  if [ "$(echo "$status" | jq -r .migration_pending)" = "true" ]; then
    databases=$(echo "$status" | jq -r '.manifest.databases | length')
  else
    databases=$(graph_databases) || export_failed "the Graph API stopped answering after the export"
    [ "$databases" = "0" ] ||
      export_failed "the export job ended but left no manifest for ${databases} database(s)"
  fi

  mkdir -p .local
  jq -n --arg ft "$from_tag" --arg ff "$from_format" --arg tt "$to_tag" --arg tf "$to_format" \
    --argjson n "$databases" --arg at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    '{phase: "exported", from: {tag: $ft, format: $ff}, to: {tag: $tt, format: $tf}, databases: $n, exported_at: $at}' >"$STATE"
  echo "✅ Exported ${databases} database(s). Writes stay paused until the import."
}

cmd_import() {
  require_phase exported
  local databases status kept daemon_log waited=0
  databases=$(state_get .databases)

  # The daemon applies the release's PostgreSQL migrations at boot; it is
  # stopped again once they are done, so no scheduled run writes a graph
  # during the import.
  echo "🚀 Starting the Graph API, Dagster and the databases on the new image"
  ${COMPOSE} up --detach graph-api dagster-webserver dagster-daemon
  # A here-string, not a pipe: grep -q stops at the first match, and under
  # pipefail the echo it cut off would fail the check on a long log.
  until daemon_log=$(${COMPOSE} logs --no-log-prefix dagster-daemon 2>&1) &&
    grep -q "Database initialization complete" <<<"$daemon_log"; do
    if grep -q "Database initialization failed" <<<"$daemon_log"; then
      die "the Dagster daemon's database migrations failed; see: docker compose logs dagster-daemon"
    fi
    [ "$waited" -lt 900 ] || die "the Dagster daemon did not finish its database migrations in 900 seconds"
    sleep 5
    waited=$((waited + 5))
  done
  ${COMPOSE} stop dagster-daemon
  wait_for_graph_api

  if [ "$databases" = "0" ]; then
    echo "✅ No graphs to import."
  else
    status=$(graph_status)
    [ "$(echo "$status" | jq -r .migration_pending)" = "true" ] ||
      die "the Graph API has no export waiting; the data volume is not the one exported from"
    echo "📥 Importing ${databases} database(s) on the new engine"
    if ! run_job ladybug_migration_import_job '{}'; then
      die "the import failed and the Graph API put the original databases back; they are still in format $(state_get .from.format). Writes stay paused. Retry: just upgrade-to $(state_get .to.tag) --migrate-engine. Go back: just upgrade-to $(state_get .from.tag) --migrate-engine"
    fi
    status=$(graph_status)
    kept=$(echo "$status" | jq -r '.pre_migration_files | length')
    [ "$(echo "$status" | jq -r .migration_pending)" = "false" ] && [ "$kept" = "$databases" ] ||
      die "the import job ended but the Graph API reports pending=$(echo "$status" | jq -r .migration_pending), originals kept=${kept} of ${databases}"
  fi

  jq --arg at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" '.phase = "imported" | .imported_at = $at' "$STATE" >"$STATE.tmp"
  mv "$STATE.tmp" "$STATE"
  echo "✅ Imported ${databases} database(s); the originals are kept until: just engine-migration cleanup"
}

cmd_restore() {
  require_phase imported
  echo "↩️  Putting the original databases back (format $(state_get .from.format))"
  on_the_disk restore
  rm -f "$STATE"
}

cmd_discard() {
  require_phase exported
  echo "↩️  Dropping the export; the databases on disk are still the originals (format $(state_get .from.format))"
  on_the_disk discard
  rm -f "$STATE"
}

cmd_cleanup() {
  require_phase imported
  local result
  result=$(curl -sf --max-time 120 -X POST "$GRAPH_API/migration/cleanup") ||
    die "the Graph API refused the cleanup or did not answer at $GRAPH_API"
  rm -f "$STATE"
  echo "$result" | jq -r '"🧹 Deleted \(.files_deleted | length) original database(s), \(.total_freed_bytes / 1048576 | floor) MB freed. Going back to the old engine is now a restore from backup."'
}

"cmd_$VERB" "$@"

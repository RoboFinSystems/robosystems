#!/bin/bash
# Copy a single node's semantic memory from LanceDB into the platform database.
#
#   bin/tools/memory-migration.sh status
#   bin/tools/memory-migration.sh sync
#
# and, run by `upgrade-to.sh` before a move to a release whose only memory
# store is Postgres (not by hand):
#
#   cutover
#
# Memory lives in LanceDB on the graph volume until that release. `status`
# counts each graph's rows on both sides and runs nothing. `sync` makes the
# platform database hold exactly what LanceDB holds, per graph: it upserts
# every row with its stored vector, deletes rows LanceDB no longer has, and
# fails unless the counts are equal. It only reads LanceDB, so it can be run
# as often as wanted while the stack is up. `cutover` is the last sync: it
# stops the API, the worker and the Dagster daemon first, so nothing is
# remembered after the copy, and leaves them stopped for the upgrade to start
# on the new image. If that sync fails, they are started again and nothing
# has changed. The job is the fleet's own (semantic_memory_migration_job), run
# here in the Dagster webserver container.
set -euo pipefail

PROFILE=${PROFILE:-robosystems}
COMPOSE="docker compose -f compose.yaml --env-file .env --profile ${PROFILE}"
GRAPH_API=${GRAPH_API:-http://127.0.0.1:8001}
WRITERS="api worker dagster-daemon"
JOB=semantic_memory_migration_job
JOB_TIMEOUT=${MEMORY_MIGRATION_TIMEOUT:-1800}

usage() {
  sed -n '4,10p' "$0" | sed 's/^# \{0,1\}//' >&2
  exit 2
}

die() {
  echo "❌ $*" >&2
  exit 1
}

[ $# -eq 1 ] || usage
VERB=$1
case "$VERB" in
status | sync | cutover) ;;
*) usage ;;
esac

for tool in curl jq docker; do
  command -v "$tool" >/dev/null 2>&1 || die "$tool is required by this command"
done
[ -f compose.yaml ] && [ -f .env ] || die "run from the checkout of the deployment (compose.yaml and .env)"

# Each graph's rows on both sides, read directly: LanceDB from the Graph API,
# the platform database from its own container. Returns 1 when any differ.
counts() {
  local lance postgres
  lance=$(curl -sf --max-time 30 "$GRAPH_API/migration/memory") ||
    die "the Graph API at $GRAPH_API does not answer, or is a release without the memory export"
  postgres=$(${COMPOSE} exec -T pg sh -c \
    'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -AtF" " -c "select graph_id, count(*) from semantic_memories group by 1"') ||
    die "the platform database does not answer, or has no semantic_memories table yet (the Dagster daemon creates it when it starts)"
  {
    jq -r '.graphs[] | "L \(.graph_id) \(.rows)"' <<<"$lance"
    [ -z "$postgres" ] || sed 's/^/P /' <<<"$postgres"
  } | awk '
    $1 == "L" { lance[$2] = $3; seen[$2] = 1 }
    $1 == "P" { pg[$2] = $3; seen[$2] = 1 }
    END {
      differ = 0
      for (g in seen) {
        l = (g in lance) ? lance[g] : "none"
        p = (g in pg) ? pg[g] : 0
        same = (l == p)
        if (!same) differ = 1
        printf "  %s  LanceDB %s  Postgres %s  %s\n", g, l, p, (same ? "equal" : "differs")
        n++
      }
      if (n == 0) print "  No graph on this node has memories."
      exit differ
    }' | sort
}

# run_job: the sync. Its exit says whether every graph ended with equal
# counts; on failure its whole log is printed. The config travels on stdin,
# so nothing is written on the host.
run_job() {
  local log
  curl -sf --max-time 15 -o /dev/null "$GRAPH_API/health" ||
    die "the Graph API at $GRAPH_API does not answer; the memory is read from the running Graph API"
  if log=$(echo '{}' | ${COMPOSE} exec -T dagster-webserver sh -c \
    "cat >/tmp/${JOB}.yaml && timeout ${JOB_TIMEOUT} uv run dagster job execute -m robosystems.dagster -j ${JOB} -c /tmp/${JOB}.yaml" 2>&1); then
    return 0
  fi
  echo "$log" >&2
  return 1
}

cmd_status() {
  if counts; then
    echo "✅ Every graph has the same number of rows on both sides. This counts rows; it does not compare them, so a memory edited since the last sync still needs one."
  else
    echo "The two differ. \`just memory-migration sync\` copies LanceDB's rows across; a graph that still differs after it has no account behind it."
  fi
}

cmd_sync() {
  run_job || die "the memory sync failed; see its log above. LanceDB is untouched and is still the live store."
  counts || true
  echo "✅ Synced. LanceDB is still the live store; anything remembered from here on needs another sync."
}

cmd_cutover() {
  echo "⏸️  Pausing memory: stopping ${WRITERS}"
  ${COMPOSE} stop ${WRITERS}
  if ! run_job; then
    echo "↩️  Nothing has changed; restarting ${WRITERS}" >&2
    ${COMPOSE} start ${WRITERS} >&2 || true
    die "the memory sync failed; see its log above. LanceDB is untouched and is still the live store."
  fi
  # An independent recount gates the one-way move. A graph LanceDB holds that
  # has no account behind it is the one difference the copy leaves on purpose.
  if ! counts; then
    echo "↩️  Restarting ${WRITERS}" >&2
    ${COMPOSE} start ${WRITERS} >&2 || true
    die "the copy ran, but the graphs marked 'differs' above do not have the same number of memories on both sides. A graph that differs after a sync has no row in the platform database, so its memories cannot be reached and will not be carried across. Delete its directory under the LanceDB data folder if it is not wanted, then run the upgrade again."
  fi
  echo "✅ Memory copied to the platform database. ${WRITERS} stay stopped until the upgrade starts them."
}

"cmd_$VERB"

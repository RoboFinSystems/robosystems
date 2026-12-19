#!/bin/bash
# Move a deployment that runs the published images to a release.
#
#   bin/tools/upgrade-to.sh v1.22.0 [--dry-run] [--migrate-engine]
#   bin/tools/upgrade-to.sh latest  [--dry-run] [--migrate-engine]   # the newest release tag
#
# For a stack that pins ROBOSYSTEMS_IMAGE to a registry image (a self-hosted
# server; not a laptop that builds from source). The platform services (API,
# worker, Graph API, Dagster) share that one image; the apps have their own
# image settings and their own releases. "latest" is resolved to a release tag
# before anything moves; the pin written to .env is always that tag, never
# "latest", so the deployment stays on a version it can name. In order:
#   1. preflight: no uncommitted tracked changes, the tag exists, its image is published
#   2. settings drift: what the release's .env.example has that .env lacks
#   2a. the graph engine's storage format (graph-storage-format in each ref's
#       pyproject.toml): a release that changes it cannot open the graphs on
#       disk, so a plain move is refused and --migrate-engine carries them
#       across with migrate-engine.sh (export on the old image, import on the
#       new; back, the originals)
#   2b. where semantic memory lives (memory-store in each ref's pyproject.toml):
#       a move from a release that keeps it in LanceDB and can sync it
#       ("lance-sync") to one that keeps it only in Postgres ("postgres") runs
#       the last sync first, on the old image, with memory paused
#       (memory-migration.sh cutover); from a release older than the sync it
#       is refused
#   3. the checkout moves to the tag, so compose, scripts and image are one ref
#   4. ROBOSYSTEMS_IMAGE is pinned to the tag (the old .env is kept under .local/env-backups)
#   5. upgrade.sh pulls and recreates what changed
#   6. the API must report the new version before this exits 0
# The last line is the rollback command. Migrations run forward only.
#
# The scripts this needs after the switch are copied to .local/release-tools
# first, because the target checkout may predate them; a rollback to such a
# release runs the copy.
set -euo pipefail

USAGE="usage: $0 v<major>.<minor>.<patch>|latest [--dry-run] [--migrate-engine]"
TAG=${1:-}
DRY_RUN=0
MIGRATE=0
if [ $# -gt 3 ]; then
  echo "$USAGE" >&2
  exit 2
fi
[ $# -eq 0 ] || shift
for flag in ${@+"$@"}; do
  case "$flag" in
  --dry-run) DRY_RUN=1 ;;
  --migrate-engine) MIGRATE=1 ;;
  *)
    echo "$USAGE" >&2
    exit 2
    ;;
  esac
done
case "$TAG" in
v[0-9]*.[0-9]*.[0-9]* | latest) ;;
*)
  echo "$USAGE" >&2
  exit 2
  ;;
esac

HERE=$(cd "$(dirname "$0")" && pwd)
PROFILE=${PROFILE:-robosystems}
STATUS_URL=${STATUS_URL:-http://localhost:8000/v1/status}
TOOLS=.local/release-tools

die() {
  echo "❌ $*" >&2
  exit 1
}

[ -f .env ] || die "no .env here; run from the checkout of the deployment"
IMAGE_LINE=$(grep -E '^ROBOSYSTEMS_IMAGE=' .env | head -1) || true
[ -n "$IMAGE_LINE" ] || die ".env does not set ROBOSYSTEMS_IMAGE"
IMAGE_REF=${IMAGE_LINE#ROBOSYSTEMS_IMAGE=}
IMAGE_REF=${IMAGE_REF%%[[:space:]]*}
IMAGE_REPO=${IMAGE_REF%:*}
CURRENT_TAG=${IMAGE_REF##*:}
case "$IMAGE_REPO" in
*/*) ;;
*) die "ROBOSYSTEMS_IMAGE=${IMAGE_REF} is built from source here; upgrade-to is for a deployment on published images (see docs/technical/Self-Hosting-on-a-Server.md)" ;;
esac
[ "$IMAGE_REF" != "$IMAGE_REPO" ] || die "ROBOSYSTEMS_IMAGE=${IMAGE_REF} carries no tag to move"

[ -z "$(git status --porcelain --untracked-files=no)" ] || die "the working tree has uncommitted changes to tracked files; commit, stash or discard first"
git fetch --tags --quiet origin
if [ "$TAG" = "latest" ]; then
  TAG=$(git tag --list 'v[0-9]*.[0-9]*.[0-9]*' --sort=-v:refname | head -1)
  [ -n "$TAG" ] || die "no release tag in the repository"
  echo "🔍 latest → ${TAG}"
fi
echo "🔍 Preflight for ${TAG} (currently ${CURRENT_TAG}, checkout $(git describe --tags --exact-match 2>/dev/null || git rev-parse --short HEAD))"
git rev-parse -q --verify "refs/tags/${TAG}" >/dev/null || die "tag ${TAG} is not in the repository"
"$HERE/check-release-image.sh" "${IMAGE_REPO}:${TAG}"

echo "🔍 Settings the release knows about:"
EXAMPLE_TMP=$(mktemp)
trap 'rm -f "$EXAMPLE_TMP"' EXIT
git show "${TAG}:.env.example" >"$EXAMPLE_TMP"
"$HERE/settings-drift.sh" .env "$EXAMPLE_TMP" | sed "s#${EXAMPLE_TMP}#.env.example@${TAG}#g"

# The graph engine's on-disk format at each ref, from pyproject.toml's
# [tool.robosystems] graph-storage-format. A ref without the key predates this
# check and counts as unchanged. The script that runs this is the installed
# release's copy, so the check protects only a stack already on a release that
# carries it.
storage_format() {
  git show "$1:pyproject.toml" 2>/dev/null |
    sed -n 's/^graph-storage-format *= *\([0-9][0-9]*\).*/\1/p' | head -1 || true
}
CURRENT_FORMAT=$(storage_format HEAD)
TARGET_FORMAT=$(storage_format "$TAG")
ENGINE_STATE=.local/engine-migration.json
PHASE="" FROM_TAG="" FROM_FORMAT="" TO_TAG="" TO_FORMAT=""
if [ -f "$ENGINE_STATE" ]; then
  command -v jq >/dev/null 2>&1 || die "jq is required to read ${ENGINE_STATE}"
  PHASE=$(jq -r .phase "$ENGINE_STATE")
  FROM_TAG=$(jq -r .from.tag "$ENGINE_STATE")
  FROM_FORMAT=$(jq -r .from.format "$ENGINE_STATE")
  TO_TAG=$(jq -r .to.tag "$ENGINE_STATE")
  TO_FORMAT=$(jq -r .to.format "$ENGINE_STATE")
fi
FORMAT_CHANGES=0
if [ -n "$CURRENT_FORMAT" ] && [ -n "$TARGET_FORMAT" ] && [ "$CURRENT_FORMAT" != "$TARGET_FORMAT" ]; then
  FORMAT_CHANGES=1
fi
# export: forward, export on this image and import on the target's.
# resume: an export was switched but not imported; import first.
# restore: back after an import; the .pre-migration originals return.
# discard: back before an import; the originals never moved.
ENGINE_STEP=""
if [ "$FORMAT_CHANGES" = 1 ]; then
  echo "🔍 ${TAG} moves the graph engine's storage format: ${CURRENT_FORMAT} → ${TARGET_FORMAT}"
  case "$PHASE" in
  "") ENGINE_STEP="export" ;;
  exported)
    if [ "$CURRENT_FORMAT" = "$FROM_FORMAT" ]; then
      ENGINE_STEP="export"
    elif [ "$TARGET_FORMAT" = "$FROM_FORMAT" ]; then
      ENGINE_STEP="discard"
    else
      die "an export from ${FROM_TAG} to ${TO_TAG} is waiting to be imported; finish it (upgrade-to ${TO_TAG} --migrate-engine) or go back to ${FROM_TAG} first"
    fi
    ;;
  imported)
    if [ "$TARGET_FORMAT" = "$FROM_FORMAT" ]; then
      ENGINE_STEP="restore"
    else
      die "the move from ${FROM_TAG} (format ${FROM_FORMAT}) still keeps its original databases; once ${TO_TAG} is working, run: just engine-migration cleanup"
    fi
    ;;
  *) die "${ENGINE_STATE} records an unknown phase '${PHASE}'" ;;
  esac
elif [ "$PHASE" = "exported" ] && [ "$CURRENT_FORMAT" = "$TO_FORMAT" ]; then
  echo "🔍 The graphs exported from ${FROM_TAG} have not been imported on this engine (format ${TO_FORMAT})"
  ENGINE_STEP="resume"
elif [ "$MIGRATE" = 1 ]; then
  echo "🔍 ${TAG} keeps the graph engine's storage format${TARGET_FORMAT:+ (${TARGET_FORMAT})}: no engine migration needed"
fi
if [ -n "$ENGINE_STEP" ] && [ "$MIGRATE" = 0 ]; then
  case "$ENGINE_STEP" in
  export) die "a plain upgrade would leave every graph unreadable, because the new engine cannot open the old format. Run: just upgrade-to ${TAG} --migrate-engine (on RoboSystems Serve: just serve migrate ${TAG}). It pauses writes, exports every graph, moves the image and imports them; back up the data first." ;;
  resume) die "the graph engine cannot open graphs that were exported but not imported. Finish the import: just upgrade-to ${TAG} --migrate-engine" ;;
  *) die "going back across the storage format (${CURRENT_FORMAT} → ${TARGET_FORMAT}) needs the original databases put back: just upgrade-to ${TAG} --migrate-engine" ;;
  esac
fi

# Where semantic memory lives at each ref, from pyproject.toml's
# [tool.robosystems] memory-store: "lance-sync" (LanceDB live, the sync to
# Postgres available), "postgres" (Postgres only), or no key (LanceDB, a
# release older than the sync). Crossing into "postgres" needs the memories
# copied first; the release that reads Postgres leaves LanceDB on disk but
# never opens it. Like the format check, this runs in the installed release's
# copy, so it protects a stack already on a release that carries it.
memory_store() {
  git show "$1:pyproject.toml" 2>/dev/null |
    sed -n 's/^memory-store *= *"\([a-z-]*\)".*/\1/p' | head -1 || true
}
CURRENT_MEMORY=$(memory_store HEAD)
TARGET_MEMORY=$(memory_store "$TAG")
MEMORY_STEP=""
if [ "$TARGET_MEMORY" = "postgres" ] && [ "$CURRENT_MEMORY" != "postgres" ]; then
  echo "🔍 ${TAG} keeps semantic memory in the platform database only"
  case "$CURRENT_MEMORY" in
  lance-sync) MEMORY_STEP="cutover" ;;
  *) die "${TAG} reads semantic memory from the platform database only, and this release cannot copy it there: the memories in LanceDB would be left behind. Move to the release its notes name first (the last one before it that syncs memory), then run this again; the sync runs on the way." ;;
  esac
elif [ "$CURRENT_MEMORY" = "postgres" ] && [ "$TARGET_MEMORY" != "postgres" ]; then
  echo "🔍 ${TAG} reads semantic memory from LanceDB as it was when this stack left it; memories written since stay in the platform database and are not served there."
fi

# How to come back. A release older than this tool has no `just upgrade-to`,
# so the hint names the copy kept outside the tree.
rollback_hint() {
  local back=""
  [ "$FORMAT_CHANGES" = 0 ] || back=" --migrate-engine"
  case "$CURRENT_TAG" in
  v[0-9]*.[0-9]*.[0-9]*)
    if git cat-file -e "${CURRENT_TAG}:bin/tools/upgrade-to.sh" 2>/dev/null; then
      echo "just upgrade-to ${CURRENT_TAG}${back}"
    else
      echo "bash ${TOOLS}/upgrade-to.sh ${CURRENT_TAG}${back}   (that release predates the command)"
    fi
    ;;
  *) echo "the previous pin was ${IMAGE_REPO}:${CURRENT_TAG}, which names no version to return to; the previous .env is kept under .local/env-backups" ;;
  esac
}

MEMORY_BEFORE=""
[ -z "$MEMORY_STEP" ] || MEMORY_BEFORE="pause memory and copy it to the platform database on ${CURRENT_TAG} (memory-migration.sh cutover); "

ENGINE_BEFORE="" ENGINE_AFTER=""
case "$ENGINE_STEP" in
export)
  ENGINE_BEFORE="pause writes and export every graph on ${CURRENT_TAG} (migrate-engine.sh export); "
  ENGINE_AFTER=" import every graph on ${TAG} (migrate-engine.sh import);"
  ;;
resume) ENGINE_BEFORE="import the graphs exported from ${FROM_TAG} (migrate-engine.sh import); " ;;
restore) ENGINE_BEFORE="put the original databases back (migrate-engine.sh restore); " ;;
discard) ENGINE_BEFORE="drop the export that was not imported (migrate-engine.sh discard); " ;;
esac

if [ "$DRY_RUN" = 1 ]; then
  echo ""
  echo "Dry run. Would: ${MEMORY_BEFORE}${ENGINE_BEFORE}git switch --detach ${TAG}; pin ROBOSYSTEMS_IMAGE=${IMAGE_REPO}:${TAG};${ENGINE_AFTER} run upgrade.sh ${PROFILE}; wait for ${STATUS_URL} to report ${TAG#v}."
  echo "Rollback afterwards: $(rollback_hint)"
  exit 0
fi

mkdir -p "$TOOLS" .local/env-backups
# Run from the kept copy itself (a rollback does), there is nothing to copy.
if [ "$HERE" != "$(cd "$TOOLS" && pwd)" ]; then
  cp "$HERE/upgrade-to.sh" "$HERE/check-release-image.sh" "$HERE/settings-drift.sh" "$HERE/wait-for-version.sh" "$HERE/upgrade.sh" "$HERE/migrate-engine.sh" "$TOOLS/"
fi
BACKUP=".local/env-backups/env-$(date +%Y%m%d-%H%M%S)"
cp .env "$BACKUP"
ROLLBACK=$(rollback_hint)

# Memory is copied first, on the image that can still read LanceDB. A failed
# sync restarts what it stopped and ends here, with nothing changed.
if [ -n "$MEMORY_STEP" ]; then
  # The copy is the tool of the release being left, which still reads LanceDB.
  [ -x bin/tools/memory-migration.sh ] || die "this checkout has no bin/tools/memory-migration.sh to copy semantic memory with"
  PROFILE="$PROFILE" bin/tools/memory-migration.sh "$MEMORY_STEP"
fi

# The graphs move before the checkout does: each of these stops on failure
# with the checkout, .env and the stack where they were (writes stay paused
# after a failed import, and the message names both ways on).
case "$ENGINE_STEP" in
export) PROFILE="$PROFILE" "$TOOLS/migrate-engine.sh" export "$CURRENT_TAG" "$CURRENT_FORMAT" "$TAG" "$TARGET_FORMAT" ;;
resume) PROFILE="$PROFILE" "$TOOLS/migrate-engine.sh" import ;;
restore) PROFILE="$PROFILE" "$TOOLS/migrate-engine.sh" restore ;;
discard) PROFILE="$PROFILE" "$TOOLS/migrate-engine.sh" discard ;;
esac
# From here on a failure leaves the checkout and .env on the new tag; say how to come back.
trap 'echo ""; echo "❌ Stopped before the API reported ${TAG#v}. The checkout and .env are on ${TAG}; the previous .env is ${BACKUP}. Rollback: ${ROLLBACK}" >&2' ERR

echo "📌 Checkout → ${TAG}"
git switch --detach "${TAG}" --quiet
NEW_ENV=$(mktemp)
awk -v repo="$IMAGE_REPO" -v tag="$TAG" '
  /^ROBOSYSTEMS_IMAGE=/ && !done { print "ROBOSYSTEMS_IMAGE=" repo ":" tag; done = 1; next }
  { print }
' .env >"$NEW_ENV"
mv "$NEW_ENV" .env
echo "📌 ROBOSYSTEMS_IMAGE=${IMAGE_REPO}:${TAG} (previous .env kept as ${BACKUP})"

if [ "$ENGINE_STEP" = "export" ]; then
  PROFILE="$PROFILE" "$TOOLS/migrate-engine.sh" import
fi

echo "🚀 Upgrading"
if [ -x bin/tools/upgrade.sh ]; then
  bin/tools/upgrade.sh "$PROFILE" # the target release's own copy
else
  "$TOOLS/upgrade.sh" "$PROFILE"
fi

echo "🩺 Waiting for the API"
"$TOOLS/wait-for-version.sh" "$STATUS_URL" "${TAG#v}" 300
docker compose -f compose.yaml --env-file .env --profile "$PROFILE" ps --format 'table {{.Name}}\t{{.Status}}\t{{.Image}}'

trap - ERR
echo ""
echo "✅ On ${TAG}. Rollback: ${ROLLBACK}  (migrations run forward only; a release that migrated the database does not roll back)"
[ -z "$MEMORY_STEP" ] || echo "   Semantic memory is now read from the platform database. The LanceDB files are left on disk; going back to ${CURRENT_TAG} serves them as they were at this move."
case "$ENGINE_STEP" in
export | resume) echo "   The original databases are kept as .pre-migration files. Once ${TAG} has been used, delete them: just engine-migration cleanup (on RoboSystems Serve: just serve migrate cleanup). After that, going back is a restore from backup." ;;
esac

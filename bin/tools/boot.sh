#!/bin/bash
# Everything the stack needs in the checkout before compose starts it. Safe to
# run again: each step does nothing when its work is already done.
#
#   bin/tools/boot.sh [env-file] [local-env-file]
set -euo pipefail

ENV_FILE="${1:-.env}"
LOCAL_ENV_FILE="${2:-.env.local}"

# The image's user (appuser in the Dockerfile).
IMAGE_UID=1000
DIRS="data/lbug-dbs data/staging data/artifacts data/lance dagster_home/storage"
EXAMPLE_ADMIN_KEY="dev-admin-key-for-testing-only"

env_files() {
  [ -f "$ENV_FILE" ] || cp .env.example "$ENV_FILE"
  [ -f "$LOCAL_ENV_FILE" ] || cp .env.local.example "$LOCAL_ENV_FILE"
}

git_hooks() {
  git rev-parse --git-dir >/dev/null 2>&1 || return 0
  git config core.hooksPath .githooks
}

# Create the directories compose mounts from the checkout, before Docker does.
# On Linux a mounted directory keeps its host owner, and one Docker creates is
# root's, so the Graph API cannot create a database in it and Dagster cannot
# write a run. Made here first, they belong to whoever runs the stack. Docker
# Desktop on a Mac hides file ownership, so there this only makes them.
data_dirs() {
  local DIR WRONG=""
  # shellcheck disable=SC2086
  mkdir -p $DIRS

  [ "$(uname -s)" = "Linux" ] || return 0

  for DIR in $DIRS; do
    [ "$(stat -c %u "$DIR")" = "$IMAGE_UID" ] || WRONG="$WRONG $DIR"
  done
  [ -n "$WRONG" ] || return 0

  # shellcheck disable=SC2086
  if chown -R "$IMAGE_UID:$IMAGE_UID" $WRONG 2>/dev/null; then
    return 0
  fi
  echo "These directories are not owned by the image's user (uid $IMAGE_UID), so the"
  echo "stack cannot write to them and graph creation will fail:$WRONG"
  echo "Fix it once with: sudo chown -R $IMAGE_UID:$IMAGE_UID$WRONG"
}

# .env.example's ADMIN_API_KEY is public. That is fine on a developer's laptop
# and is refused at startup when ENVIRONMENT=selfhost, so there the example's
# value is replaced with a generated one. Nothing stored depends on the key.
# .env.local gets the same value, because the admin CLI reads it from there. A
# key the operator set is never touched.
selfhost_admin_key() {
  local ENVIRONMENT_VALUE NEW_KEY
  ENVIRONMENT_VALUE=$(grep -E '^ENVIRONMENT=' "$ENV_FILE" | tail -n 1 | cut -d= -f2- | cut -d'#' -f1 | tr -d "\"' " | tr '[:upper:]' '[:lower:]' || true)
  [ "$ENVIRONMENT_VALUE" = "selfhost" ] || return 0
  grep -qx "ADMIN_API_KEY=$EXAMPLE_ADMIN_KEY" "$ENV_FILE" || return 0

  if ! command -v openssl >/dev/null 2>&1; then
    echo "openssl is required to generate ADMIN_API_KEY for a selfhost stack" >&2
    exit 1
  fi
  NEW_KEY=$(openssl rand -hex 32)
  set_admin_key "$ENV_FILE" "$NEW_KEY"
  if [ -f "$LOCAL_ENV_FILE" ]; then
    if grep -q '^ADMIN_API_KEY=' "$LOCAL_ENV_FILE"; then
      set_admin_key "$LOCAL_ENV_FILE" "$NEW_KEY"
    else
      echo "ADMIN_API_KEY=$NEW_KEY" >>"$LOCAL_ENV_FILE"
    fi
  fi
  echo "Generated ADMIN_API_KEY in $ENV_FILE: the example's key is public."
}

set_admin_key() {
  local FILE="$1" KEY="$2" TMP
  TMP=$(mktemp)
  sed "s|^ADMIN_API_KEY=.*|ADMIN_API_KEY=$KEY|" "$FILE" >"$TMP"
  cat "$TMP" >"$FILE"
  rm -f "$TMP"
}

env_files
git_hooks
data_dirs
selfhost_admin_key

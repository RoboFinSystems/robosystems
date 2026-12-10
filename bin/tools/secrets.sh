#!/bin/bash
# Read and change one key at a time in an environment's application secret,
# robosystems/{env}. The per-service secrets under robosystems/{env}/ are left
# alone: the rotation state machine owns them.
#
# A value never passes through an argument (shell history, ps): `set` reads it
# from a hidden prompt, or from stdin when piped, and the merged document reaches
# the AWS CLI through a private temporary file, removed on exit. (Not a pipe: the
# CLI reads a parameter file twice.) Runs as the admin profile, the only one that
# can read the application secret.
#
# Usage: bin/tools/secrets.sh <keys|get|set|unset|check|rollback> <env> [key]

set -euo pipefail

# shellcheck source=bin/setup/profiles.sh
source "$(dirname "${BASH_SOURCE[0]}")/../setup/profiles.sh"
AWS_PROFILE="$(resolve_admin_profile "")"
export AWS_PROFILE

# The values bin/setup/aws.sh seeds for a key that is configured later.
PLACEHOLDER_PATTERN='your[_-]|yourcompany|example\.com'

usage() {
    echo "Usage: bin/tools/secrets.sh <keys|get|set|unset|check|rollback> <prod|staging> [key]" >&2
    exit 1
}

die() {
    echo "$1" >&2
    exit 1
}

VERB="${1:-}"
ENVIRONMENT="${2:-}"
KEY="${3:-}"

case "$ENVIRONMENT" in
    prod|staging) ;;
    *) usage ;;
esac
case "$VERB" in
    get|set|unset) [ -n "$KEY" ] || usage ;;
    keys|check|rollback) [ -z "$KEY" ] || usage ;;
    *) usage ;;
esac

SECRET_ID="robosystems/${ENVIRONMENT}"

read_secret() {
    aws secretsmanager get-secret-value \
        --secret-id "$SECRET_ID" \
        --query SecretString \
        --output text
}

DOCUMENT=""
trap '[ -z "$DOCUMENT" ] || rm -f "$DOCUMENT"' EXIT

write_secret() {
    DOCUMENT="$(umask 077 && mktemp)"
    printf '%s' "$1" >"$DOCUMENT"
    aws secretsmanager put-secret-value \
        --secret-id "$SECRET_ID" \
        --secret-string "file://${DOCUMENT}" \
        --query VersionId \
        --output text >/dev/null
}

has_key() {
    jq -e --arg k "$KEY" 'has($k)' >/dev/null
}

case "$VERB" in
    keys)
        read_secret | jq -r 'keys[]'
        ;;

    get)
        current="$(read_secret)"
        has_key <<<"$current" || die "${SECRET_ID} has no key ${KEY}"
        jq -r --arg k "$KEY" '.[$k]' <<<"$current"
        ;;

    set)
        if [ -t 0 ]; then
            read -rsp "Value for ${KEY} in ${SECRET_ID}: " value
            echo ""
        else
            value="$(cat)"
        fi
        [ -n "$value" ] || die "Empty value; nothing changed"
        current="$(read_secret)"
        if has_key <<<"$current"; then action="Replaced"; else action="Added"; fi
        write_secret "$(jq -c --arg k "$KEY" --arg v "$value" '.[$k] = $v' <<<"$current")"
        echo "${action} ${KEY} in ${SECRET_ID}; services pick it up within an hour (secret cache TTL)"
        ;;

    unset)
        current="$(read_secret)"
        has_key <<<"$current" || die "${SECRET_ID} has no key ${KEY}; nothing changed"
        write_secret "$(jq -c --arg k "$KEY" 'del(.[$k])' <<<"$current")"
        echo "Removed ${KEY} from ${SECRET_ID}"
        ;;

    check)
        if ! aws secretsmanager describe-secret --secret-id "$SECRET_ID" >/dev/null 2>&1; then
            die "${SECRET_ID} does not exist; create it with: just setup-aws"
        fi
        placeholders="$(read_secret | jq -r --arg p "$PLACEHOLDER_PATTERN" \
            'to_entries[] | select(.value | tostring | test($p; "i")) | .key')"
        if [ -z "$placeholders" ]; then
            echo "${SECRET_ID}: no placeholder values"
        else
            echo "${SECRET_ID}: still a placeholder (configure only the integrations you turn on):"
            while read -r key; do echo "  ${key}"; done <<<"$placeholders"
        fi
        ;;

    rollback)
        stages="$(aws secretsmanager describe-secret --secret-id "$SECRET_ID" --query VersionIdsToStages --output json)"
        current_id="$(jq -r 'to_entries[] | select(.value | index("AWSCURRENT")) | .key' <<<"$stages")"
        previous_id="$(jq -r 'to_entries[] | select(.value | index("AWSPREVIOUS")) | .key' <<<"$stages")"
        [ -n "$previous_id" ] || die "${SECRET_ID} has no previous version to restore"
        read -rp "Restore ${SECRET_ID} to its previous version? (y/N): " reply
        [[ "$reply" =~ ^[Yy]$ ]] || die "Cancelled; nothing changed"
        aws secretsmanager update-secret-version-stage \
            --secret-id "$SECRET_ID" \
            --version-stage AWSCURRENT \
            --move-to-version-id "$previous_id" \
            --remove-from-version-id "$current_id" >/dev/null
        echo "Restored ${SECRET_ID} to version ${previous_id}"
        ;;
esac

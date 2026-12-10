#!/bin/bash
# Read-only checks of a deployment's setup.
#
#   setup          What a deployment still needs: AWS identity, the GitHub repo,
#                  the variables setup-gha manages, the workflow secrets, and
#                  application-secret keys still holding a placeholder
#   ses <domain>   A domain's SES verification, DKIM records and production access
#
# Usage: bin/setup/check.sh setup | ses <domain> [region]

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=bin/setup/profiles.sh
source "${SCRIPT_DIR}/profiles.sh"
AWS_PROFILE="$(resolve_admin_profile "")"
export AWS_PROFILE

ok() { echo "  ✓ $1"; }
warn() { echo "  ⚠ $1"; }

check_setup() {
    local tool
    for tool in aws gh jq; do
        command -v "$tool" >/dev/null 2>&1 || { echo "$tool is not installed" >&2; exit 1; }
    done

    echo "GitHub"
    if ! gh auth status >/dev/null 2>&1; then
        warn "gh is not authenticated: gh auth login"
        exit 1
    fi
    local repo owner
    repo="$(gh repo view --json nameWithOwner -q .nameWithOwner)"
    owner="${repo%%/*}"
    ok "repository ${repo}"

    echo "AWS (profile ${AWS_PROFILE})"
    local account var_account
    if ! account="$(aws sts get-caller-identity --query Account --output text 2>/dev/null)"; then
        warn "no session: aws sso login --profile ${AWS_PROFILE}"
        account=""
    else
        ok "account ${account}"
    fi

    local repo_vars org_vars all_vars
    repo_vars="$(gh variable list --json name -q '.[].name')"
    org_vars="$(gh variable list --org "$owner" --json name -q '.[].name' 2>/dev/null || true)"
    all_vars="$(printf '%s\n%s\n' "$repo_vars" "$org_vars" | sort -u)"

    var_account="$(gh variable get AWS_ACCOUNT_ID 2>/dev/null || true)"
    if [ -n "$account" ] && [ -n "$var_account" ] && [ "$account" != "$var_account" ]; then
        warn "AWS_ACCOUNT_ID is ${var_account}, but this profile is in ${account}"
    fi

    echo "GitHub variables"
    local staging=false
    grep -qx ENVIRONMENT_STAGING <<<"$all_vars" && staging=true
    local managed missing optional name
    managed="$(grep -oE 'gh variable set [A-Z0-9_]+' "${SCRIPT_DIR}/gha.sh" | awk '{print $4}' | sort -u)"
    missing=""
    optional=""
    while read -r name; do
        grep -qx "$name" <<<"$all_vars" && continue
        if [ "$staging" = false ] && [[ "$name" == *_STAGING ]]; then
            continue
        fi
        if [[ "$name" =~ DOMAIN_NAME|_URL_ ]]; then
            optional+="${name} "
        else
            missing+="${name} "
        fi
    done <<<"$managed"
    if [ -z "$missing" ]; then
        ok "every variable setup-gha manages is set$([ "$staging" = false ] && echo " (production only)")"
    else
        warn "not set: ${missing}(just setup-gha, or just gha-set NAME VALUE)"
    fi
    [ -z "$optional" ] || echo "  · not set, needed only with a domain: ${optional}"

    echo "GitHub secrets"
    local secrets_set
    secrets_set="$(printf '%s\n%s\n' \
        "$(gh secret list --json name -q '.[].name')" \
        "$(gh secret list --org "$owner" --json name -q '.[].name' 2>/dev/null || true)" | sort -u)"
    while read -r name; do
        if grep -qx "$name" <<<"$secrets_set"; then
            ok "$name"
        else
            echo "  · ${name} not set (optional: just gha-secret-set ${name})"
        fi
    done < <(grep -rhoE 'secrets\.[A-Z0-9_]+' "${SCRIPT_DIR}/../../.github/workflows" | sed 's/secrets\.//' | grep -vx GITHUB_TOKEN | sort -u)

    echo "Application secrets"
    if [ -z "$account" ]; then
        warn "skipped: no AWS session"
        return
    fi
    local environment
    for environment in prod staging; do
        [ "$environment" = staging ] && [ "$staging" = false ] && continue
        "${SCRIPT_DIR}/../tools/secrets.sh" check "$environment" 2>&1 | sed 's/^/  /'
    done
}

check_ses() {
    local domain="${1:-}" region="${2:-us-east-1}"
    [ -n "$domain" ] || { echo "Usage: bin/setup/check.sh ses <domain> [region]" >&2; exit 1; }

    echo "SES identity ${domain} (${region})"
    aws sesv2 get-email-identity --email-identity "$domain" --region "$region" \
        --query '{DkimStatus: DkimAttributes.Status, VerifiedForSending: VerifiedForSendingStatus}' \
        --output table || return 1

    echo "SES account"
    aws sesv2 get-account --region "$region" \
        --query '{ProductionAccess: ProductionAccessEnabled, SendingEnabled: SendingEnabled}' \
        --output table

    echo "DKIM records in Route 53"
    local zone_id
    zone_id="$(aws route53 list-hosted-zones \
        --query "HostedZones[?Name=='${domain}.'].Id" --output text | sed 's|/hostedzone/||')"
    if [ -z "$zone_id" ] || [ "$zone_id" = "None" ]; then
        warn "no Route 53 hosted zone for ${domain}; check the DKIM CNAMEs at your DNS provider"
        return
    fi
    aws route53 list-resource-record-sets --hosted-zone-id "$zone_id" \
        --query "ResourceRecordSets[?contains(Name, '_domainkey')].[Name,ResourceRecords[0].Value]" \
        --output table
}

case "${1:-}" in
    setup) check_setup ;;
    ses) shift; check_ses "$@" ;;
    *) echo "Usage: bin/setup/check.sh setup | ses <domain> [region]" >&2; exit 1 ;;
esac

# =============================================================================
# ROBOSYSTEMS JUSTFILE DEVELOPMENT & DEPLOYMENT COMMANDS
# =============================================================================
#
# ENVIRONMENT CONFIGURATION:
#   - .env: Container hostnames for Docker services (required by compose.yaml)
#   - .env.local: Localhost overrides for justfile commands (default: most recipes use this)
#
# QUICK START:
#   just start             # Full Docker setup (creates .env files automatically)
#   just upgrade           # Fetch the latest images / rebuild, recreate what changed
#   just restart           # After code changes to a local build (no rebuild)
#   just test              # Run tests
#   just logs api          # View API logs
#
# =============================================================================

_env := ".env"
_local_env := ".env.local"
_store_volumes := "robosystems-pg-data robosystems-valkey-data robosystems-opensearch-data robosystems-seaweedfs-data robosystems-dynamodb-data"
# Makes `up` rebuild the images built here. A published image keeps the pull
# policy set beside it in .env, so it is never built over.
_build_local := "ROBOSYSTEMS_LOCAL_PULL_POLICY=build"
# OpenSearch holds the text of shared repositories and is opt-in: a stack whose
# .env sets OPENSEARCH_ENABLED=true runs its container with the rest. The match
# takes the values the app reads as true (true, 1, yes, on, in any case); the
# same line is in bin/tools/upgrade.sh and migrate-engine.sh.
_search := `grep -qsiE '^OPENSEARCH_ENABLED="?(true|1|yes|on)"?[[:space:]]*$' .env && echo '--profile opensearch' || true`

# Default recipe (runs when `just` is invoked with no args) — lists all recipes
default:
    @just --list


## Docker ##

# Start service
start profile="robosystems" build="":
    @bin/tools/boot.sh {{_env}} {{_local_env}}
    {{ if build != "" { _build_local } else { "" } }} docker compose -f compose.yaml \
        --env-file {{_env}} --profile {{profile}} {{_search}} up --detach

# Stop containers without removing them (restart with `just start`)
stop profile="robosystems":
    docker compose -f compose.yaml --profile {{profile}} --profile opensearch stop

# Tear down and remove containers entirely
teardown profile="robosystems":
    docker compose -f compose.yaml --profile {{profile}} --profile opensearch down

# Pull or rebuild this checkout's images and recreate what changed
upgrade profile="robosystems" scope="":
    @bin/tools/upgrade.sh {{profile}} {{scope}}

# Move a published-image deployment to a release tag or `latest` (--dry-run, --migrate-engine)
upgrade-to tag *flags:
    @bin/tools/upgrade-to.sh {{tag}} {{flags}}

# Status or cleanup of a graph-engine migration made by `upgrade-to --migrate-engine`
engine-migration verb="status":
    @bin/tools/migrate-engine.sh {{verb}}

# Settings the .env.example catalog has that this .env lacks (--strict exits 2 when a set key is missing)
settings-drift env=".env" example=".env.example" flags="":
    @bin/tools/settings-drift.sh {{env}} {{example}} {{flags}}

# Rebuild the images built here and force recreate (package/env changes); a published image is recreated as pulled
rebuild profile="robosystems":
    @bin/tools/boot.sh {{_env}} {{_local_env}}
    {{_build_local}} docker compose -f compose.yaml --env-file {{_env}} --profile {{profile}} {{_search}} up \
        --force-recreate --detach

# Quick restart to pick up code changes in a locally built backend, via its source mount (no rebuild)
restart profile="robosystems":
    docker compose -f compose.yaml --profile {{profile}} {{_search}} restart

# Restart specific service(s) without stopping everything
restart-container container="worker":
    docker compose -f compose.yaml restart {{container}}

# Show running containers
ps:
    docker compose -f compose.yaml ps

# Docker logs (use follow=1 for tail -f style)
logs container="worker" lines="100" follow="":
    docker logs robosystems-{{container}} --tail {{lines}} \
        {{ if follow != "" { "--follow" } else { "" } }}

# Docker logs with grep filter
logs-grep container="worker" pattern="ERROR" lines="100":
    docker logs robosystems-{{container}} --tail {{lines}} | grep -E "{{pattern}}"

# Shell into a container
exec container="api" shell="bash":
    docker exec -it robosystems-{{container}} {{shell}}


## Development Environment ##

# Initialize complete development environment (run after bootstrap)
init:
    uv python install $(cat .python-version)
    @bin/tools/boot.sh {{_env}} {{_local_env}}
    @just venv

# Create virtual environment (assumes uv is installed)
venv:
    uv venv
    @just install

# Install dependencies from lock file
install:
    uv sync --all-extras --dev

# Update dependencies and regenerate lock file
update:
    uv lock --upgrade
    uv run --frozen --no-sync python bin/tools/check_lock.py
    uv sync --all-extras --dev

# Install local Python SDK (editable, overrides PyPI version; `just install` to restore)
sdk-local:
    uv pip install -e ../robosystems-python-client

# Update Python SDK
sdk-update:
    uv pip install --upgrade robosystems-client
    @just install


## Testing ##

# Run all tests (excludes slow tests)
test-all:
    @just test
    @just test-dbt quickbooks
    -@just lint fix
    @just lint
    @just format
    @just typecheck
    @just cf-lint-all
    @just lint-actions

# Run tests, excluding slow ones — optional module path
test module="":
    uv run pytest \
        {{ if module != "" { "tests/" + module } else { "" } }} \
        -n logical --dist loadfile \
        -m "not slow"

# Run ALL tests including slow ones
test-full:
    uv run pytest -n auto --dist loadfile

# Run tests with coverage
test-cov:
    uv run pytest -n auto --dist loadfile --cov=robosystems tests/

# Run the tenant-isolation harness against a deployment (default: local stack)
test-isolation target="http://localhost:8000":
    TARGET_API_URL={{ target }} uv run pytest tests/security/isolation -m isolation \
        -o addopts="-v -ra" -s

# Run dbt models and tests for an adapter
test-dbt adapter tmpdir=`mktemp -d`:
    DBT_DUCKDB_PATH="{{ tmpdir }}/{{ adapter }}.duckdb" uv run dbt build \
        --profiles-dir "robosystems/adapters/{{ adapter }}/dbt" \
        --project-dir "robosystems/adapters/{{ adapter }}/dbt" \
        --target-path "{{ tmpdir }}/target" \
        --vars '{"use_seeds": true}'

# Run code quality checks (auto-fix first, then verify)
test-code:
    -@just lint fix
    @just lint
    @just format
    @just typecheck
    @just cf-lint-all
    @just lint-actions

# Run linting
lint fix="":
    @uv run ruff check . {{ if fix != "" { "--fix --unsafe-fixes" } else { "" } }}

# Format code
format:
    @uv run ruff format .

# Run type checking
typecheck module="":
    @uv run basedpyright {{ if module != "" { "robosystems/" + module } else { "" } }}

# Lint + validate one CloudFormation template
cf-lint template:
    @uv run cfn-lint -t cloudformation/{{template}}.yaml
    @size=$(wc -c < cloudformation/{{template}}.yaml | tr -d ' '); \
    if [ "$size" -gt 51200 ]; then \
      echo "{{template}}.yaml is $size bytes (over the 51,200-byte --template-body limit); deploys from S3, skipping validate-template"; \
    else \
      uv run aws cloudformation validate-template --template-body file://cloudformation/{{template}}.yaml > /dev/null; \
    fi

# Lint all CloudFormation templates
cf-lint-all:
    @uv run cfn-lint -t cloudformation/*.yaml

# Lint GitHub Actions workflows and composite actions
lint-actions:
    @uv run actionlint -shellcheck=

# Same, with shellcheck integration on (noisy; not part of the gate)
lint-actions-shell:
    @uv run actionlint

# Validate the rs-gaap framework: structure, package integrity, CoA coverage
framework-validate *args="":
    UV_ENV_FILE={{_local_env}} uv run python -m robosystems.scripts.framework_validate {{args}}


## Demo Scripts ##

# Run all demos except SEC, in dependency order (long)
demo:
    @just demo-user
    @just demo-roboledger
    @just demo-coffee-roaster
    @just demo-saas-startup
    @just demo-roboinvestor
    @just demo-custom-graph

# Create or reuse demo user (uses shared .local/config.json)
demo-user *args="":
    UV_ENV_FILE={{_local_env}} uv run --extra dev python -m examples.credentials.main {{args}}

# Set up the SEC repository demo — load filings, subscribe, run queries
demo-sec *args="":
    UV_ENV_FILE={{_local_env}} uv run --extra dev python -m examples.sec_demo.main {{args}}

# Create the SEC subscription only, no data load
demo-sec-subscribe plan="sec-starter":
    UV_ENV_FILE={{_local_env}} uv run --extra dev python -m examples.sec_demo.main --subscribe-only --plan {{plan}}

# Run SEC demo preset queries (pass any args: --all, --preset NAME, --search "query", --list)
[positional-arguments]
demo-sec-query *args:
    UV_ENV_FILE={{_local_env}} uv run --extra dev python -m examples.sec_demo.query_examples "$@"

# Run the RoboLedger demo — Cascade Advisory, the full accounting arc
demo-roboledger *args="":
    UV_ENV_FILE={{_local_env}} uv run --extra dev python -m examples.roboledger_demo.main {{args}}

# Run the Coffee Roaster showcase — Driftline, profitable but cash-poor
demo-coffee-roaster *args="":
    UV_ENV_FILE={{_local_env}} uv run --extra dev python -m examples.coffee_roaster_demo.main {{args}}

# Run the SaaS Startup showcase — Cadence Labs, burn behind deferred revenue
demo-saas-startup *args="":
    UV_ENV_FILE={{_local_env}} uv run --extra dev python -m examples.saas_startup_demo.main {{args}}

# Run the RoboInvestor demo — Meridian fund, incl. the cross-graph report share
demo-roboinvestor *args="":
    UV_ENV_FILE={{_local_env}} uv run --extra dev python -m examples.roboinvestor_demo.main {{args}}

# Run the standardization demo — a PDF from the internet into a fund's framework
[positional-arguments]
demo-standardization *args:
    UV_ENV_FILE={{_local_env}} uv run --extra dev python -m examples.standardization_demo.main "$@"

# Run the custom graph demo end-to-end — your own schema
demo-custom-graph *args="":
    UV_ENV_FILE={{_local_env}} uv run --extra dev python -m examples.custom_graph_demo.main {{args}}


## Agentic Evaluations ##

# Run the ledger operations benchmark (see benchmarks/ledger/README.md)
bench-ledger *args="":
    uv run python -m benchmarks.ledger {{args}}

# Run the standardization ladder (see benchmarks/investor/README.md)
bench-investor *args="":
    uv run python -m benchmarks.investor {{args}}

# Check a graph's statements against its ledger (see benchmarks/reporting/README.md)
bench-reporting *args="":
    uv run python -m benchmarks.reporting {{args}}


## CI/CD ##

# Create a feature branch
create-feature type="feature" name="" base="main" update="no":
    @bin/tools/create-feature.sh {{type}} {{name}} {{base}} {{update}}

# Create a release branch from main with deployment option
create-release version="patch" deploy="staging":
    @bin/tools/create-release.sh {{version}} {{deploy}}

# Deploy current branch/tag to specified environment
deploy environment="prod" ref="":
    @bin/tools/deploy.sh {{environment}} {{ref}}

# RoboSystems Serve: the platform on one EC2 instance in your AWS account (no arguments lists the verbs)
[positional-arguments]
serve *args="":
    @bin/tools/serve.sh "$@"


## Bootstrap ##

# Bootstrap AWS OIDC federation for GitHub Actions (admin profile: robosystems-admin by default)
bootstrap profile="" region="us-east-1":
    @bin/setup/bootstrap.sh "{{profile}}" "{{region}}"

# Re-apply the GitHub OIDC stack only — previews the change set, asks before applying
bootstrap-oidc profile="" region="us-east-1":
    @bin/setup/bootstrap.sh --oidc "{{profile}}" "{{region}}"

# Install or update the daily SSO permission sets and split the CLI profiles
bootstrap-sso profile="" region="us-east-1":
    @bin/setup/bootstrap-sso.sh "{{profile}}" "{{region}}"

# Apply the bundled ECR lifecycle policy, replacing a live policy that differs
bootstrap-ecr-lifecycle profile="" region="us-east-1":
    @bin/setup/bootstrap.sh --ecr "{{profile}}" "{{region}}"

# Seed Secrets Manager and SSM Parameter Store (never overwrites an existing secret)
setup-aws:
    @bin/setup/aws.sh

# Set the GitHub variables the workflows use (re-asserts values already set)
setup-gha:
    @bin/setup/gha.sh

# Bedrock local dev setup — creates IAM user, updates .env; pass "rotate" to rotate the key
setup-bedrock *args:
    @bin/setup/bedrock.sh {{ args }}

# Report what a deployment still needs: GitHub variables and secrets, placeholder secrets
setup-check:
    @bin/setup/check.sh setup

# Check a domain's SES verification, DKIM records and production access
setup-check-ses domain region="us-east-1":
    @bin/setup/check.sh ses "{{domain}}" "{{region}}"

# Send an SES verification email so a sandboxed account can deliver to that address
setup-ses-verify email region="us-east-1":
    @aws sesv2 create-email-identity --email-identity "{{email}}" --region "{{region}}" --query IdentityType --output text

# Generate a secure random key for a single secret
generate-key:
    @echo "Generated secure 32-byte base64 key:"
    @openssl rand -base64 32

# Generate secure random keys for all secrets
generate-keys:
    @echo "CONNECTION_CREDENTIALS_KEY=$(openssl rand -base64 32)"
    @echo "JWT_SECRET_KEY=$(openssl rand -base64 32)"
    @echo "ADMIN_API_KEY=$(openssl rand -base64 32)"


## SSM Tunnels & Bastion ##

# SSM tunnel to private resources (via bastion host, no SSH keys required)
tunnel environment service="all":
    @bin/tools/tunnels.sh {{environment}} {{service}}

# Start the Postgres MCP against a hosted database (opens the tunnel, reads the secret at start, read-only)
pg-mcp environment="prod" database="robosystems" *args="":
    @bin/tools/pg-mcp.sh {{environment}} {{database}} {{args}}

# Show the bastion host's state and its active SSM sessions
bastion-status environment="prod":
    @bin/tools/bastion.sh {{environment}} status

# Start the bastion host and return once its SSM agent is online (so a tunnel can connect)
bastion-start environment="prod":
    @bin/tools/bastion.sh {{environment}} start

# Stop the bastion host (a script-started tunnel leaves it running; this is the off switch)
bastion-stop environment="prod" *args="":
    @bin/tools/bastion.sh {{environment}} stop {{args}}


## AWS Secrets Manager ##

# List the keys in an environment's application secret (names only)
secret-keys env:
    @bin/tools/secrets.sh keys "{{env}}"

# Print one key's value from an environment's application secret
secret-get env key:
    @bin/tools/secrets.sh get "{{env}}" "{{key}}"

# Set one key in an environment's application secret (prompts for the value, hidden)
secret-set env key:
    @bin/tools/secrets.sh set "{{env}}" "{{key}}"

# Remove one key from an environment's application secret
secret-unset env key:
    @bin/tools/secrets.sh unset "{{env}}" "{{key}}"

# List the keys still holding a placeholder from setup-aws
secret-check env:
    @bin/tools/secrets.sh check "{{env}}"

# Restore an environment's application secret to its previous version
secret-rollback env:
    @bin/tools/secrets.sh rollback "{{env}}"


## AWS SSM Parameter Store ##

# List SSM parameters by category (features, tuning)
ssm-list env category:
    @aws ssm get-parameters-by-path \
        --path "/robosystems/{{env}}/{{category}}" \
        --recursive \
        --query "Parameters[*].[Name,Value]" \
        --output table

# Get a single SSM parameter
ssm-get env path:
    @aws ssm get-parameter \
        --name "/robosystems/{{env}}/{{path}}" \
        --query "Parameter.Value" \
        --output text

# Set a single SSM parameter
ssm-set env path value:
    @aws ssm put-parameter \
        --name "/robosystems/{{env}}/{{path}}" \
        --value "{{value}}" \
        --type String \
        --overwrite
    @echo "Set /robosystems/{{env}}/{{path}} = {{value}}"

# Delete a single SSM parameter
ssm-delete env path:
    @aws ssm delete-parameter \
        --name "/robosystems/{{env}}/{{path}}"
    @echo "Deleted /robosystems/{{env}}/{{path}}"


## GitHub Actions Variables & Secrets ##

# List all GitHub repository variables (optionally filter by pattern)
gha-list filter="":
    @gh variable list {{ if filter != "" { "| grep -i " + filter } else { "" } }}

# Get a single GitHub variable value
gha-get name:
    @gh variable get {{name}}

# Set a single GitHub variable
gha-set name value:
    @gh variable set {{name}} --body "{{value}}"
    @echo "Set {{name}} = {{value}}"

# Delete a single GitHub variable
gha-delete name:
    @gh variable delete {{name}}
    @echo "Deleted {{name}}"

# List GitHub organization variables (optionally filter by pattern)
gha-list-org filter="":
    @gh variable list --org $(gh repo view --json owner -q .owner.login) {{ if filter != "" { "| grep -i " + filter } else { "" } }}

# List GitHub Actions secrets at repository and organization level
gha-secret-list:
    @echo "Repository:" && gh secret list
    @echo "Organization:" && (gh secret list --org $(gh repo view --json owner -q .owner.login) 2>/dev/null || echo "  none readable")

# Set a GitHub Actions repository secret (prompts for the value)
gha-secret-set name:
    @gh secret set {{name}}


## Admin CLI ##

# Admin CLI via the admin API — dev | staging | prod (staging/prod need a tunnel)
admin environment="dev" *args="":
    UV_ENV_FILE={{_local_env}} uv run python -m robosystems.admin.cli -e {{environment}} {{args}}


## Database Operations ##
# Usage: just migrate-up [db] — db is "platform" (default) or "extensions"

# Create new migration
migrate-create message db="platform":
    UV_ENV_FILE={{_local_env}} uv run alembic -c migrations/{{db}}.ini revision --autogenerate -m "{{message}}"

# Run migrations
migrate-up db="platform":
    UV_ENV_FILE={{_local_env}} uv run alembic -c migrations/{{db}}.ini upgrade head

# Rollback migration
migrate-down db="platform":
    UV_ENV_FILE={{_local_env}} uv run alembic -c migrations/{{db}}.ini downgrade -1

# Show migration history
migrate-history db="platform":
    UV_ENV_FILE={{_local_env}} uv run alembic -c migrations/{{db}}.ini history

# Show current migration
migrate-current db="platform":
    UV_ENV_FILE={{_local_env}} uv run alembic -c migrations/{{db}}.ini current

# Reset database
migrate-reset db="platform":
    UV_ENV_FILE={{_local_env}} uv run alembic -c migrations/{{db}}.ini downgrade base
    UV_ENV_FILE={{_local_env}} uv run alembic -c migrations/{{db}}.ini upgrade head


## Graph API ##

# Graph API - health check
graph-health url="http://localhost:8001":
    UV_ENV_FILE={{_local_env}} uv run python -m robosystems.scripts.graph_query \
        --url {{url}} \
        --command health

# Graph API - get database info
graph-info graph_id url="http://localhost:8001":
    UV_ENV_FILE={{_local_env}} uv run python -m robosystems.scripts.graph_query \
        --url {{url}} \
        --graph-id {{graph_id}} \
        --command info

# Examples:
#   just graph-query sec "MATCH (e:Entity {ticker: 'AAPL'}) RETURN e.name"
#   just graph-query sec "MATCH (e:Entity) WHERE e.ticker IN ['AAPL', 'MSFT'] RETURN e.name"
# Graph API - execute Cypher query (single quotes auto-converted to double quotes for Cypher)
graph-query graph_id query format="table" url="http://localhost:8001":
    UV_ENV_FILE={{_local_env}} uv run python -m robosystems.scripts.graph_query \
        --url {{url}} \
        --graph-id {{graph_id}} \
        --query "{{query}}" \
        --format {{format}}

# Graph API - execute SQL query on staging tables (DuckDB-based)
tables-query graph_id query format="table" url="http://localhost:8001":
    UV_ENV_FILE={{_local_env}} uv run python -m robosystems.scripts.tables_query \
        --url {{url}} \
        --graph-id {{graph_id}} \
        --query "{{query}}" \
        --format {{format}}

# LadybugDB embedded database direct query (bypasses API)
lbug-query graph_id query format="table":
    UV_ENV_FILE={{_local_env}} uv run python -m robosystems.scripts.lbug_query \
        --db-path ./data/lbug-dbs/{{graph_id}}.lbdb \
        --query "{{query}}" \
        --format {{format}}

# DuckDB staging database direct query (bypasses API)
duckdb-query graph_id query format="table":
    UV_ENV_FILE={{_local_env}} uv run python -m robosystems.scripts.duckdb_query \
        --db-path ./data/staging/{{graph_id}}.duckdb \
        --query "{{query}}" \
        --format {{format}}

# Search OpenSearch for filing text content (semantic search on by default)
search graph_id query *flags:
    UV_ENV_FILE={{_local_env}} uv run python -m robosystems.scripts.search_query \
        --graph-id {{graph_id}} \
        --semantic \
        {{flags}} \
        "{{query}}"

# Show OpenSearch document count and breakdown
search-count graph_id="sec":
    UV_ENV_FILE={{_local_env}} uv run python -m robosystems.scripts.search_query \
        --graph-id {{graph_id}} --count


## SEC Pipeline ##
# Examples:
#   just sec-load NVDA 2024
#   just sec-download 50 2024
#   just sec-process all=1                    # Process all pending files
#   just sec-process reset_errors=1           # Retry failed files
#   just sec-pipeline 50 2024
#   just sec-dump                             # Pull the prebuilt public dump instead of running the pipeline

# --- Dump (the prebuilt corpus, no pipeline) ---

# Download the public SEC .lbdb dump from Hugging Face (tens of GiB down, >100 GiB on disk), then restart a running graph-api and wait for health
sec-dump *flags="":
    @just sec-dump-no-restart {{flags}}
    @[ -z "$(docker ps --filter name=^robosystems-graph-api$ -q)" ] || docker compose -f compose.yaml restart graph-api
    @[ -z "$(docker ps --filter name=^robosystems-graph-api$ -q)" ] || (curl -fs --retry 30 --retry-delay 2 --retry-all-errors -o /dev/null http://localhost:8001/health && echo "graph-api healthy")

# Same download, without the graph-api restart
sec-dump-no-restart *flags="":
    UV_ENV_FILE={{_local_env}} uv run python -m robosystems.scripts.sec_dump {{flags}}

# Download the public ESEF .lbdb dump from Hugging Face (a few GiB) for direct queries: just lbug-query esef "MATCH ..."
esef-dump *flags="":
    UV_ENV_FILE={{_local_env}} uv run python -m robosystems.scripts.sec_dump --repo robosystems/esef-xbrl-knowledge-graphs --filename esef.lbdb.zst {{flags}}

# --- Full Pipeline (convenience) ---

# Full pipeline: download → process → materialize (top N companies by market cap)
sec-pipeline count="10" year="":
    @just sec-download {{count}} {{year}}
    @just sec-process
    @just sec-materialize

# Load single ticker end-to-end (download + process + materialize)
sec-load ticker year="":
    UV_ENV_FILE={{_local_env}} uv run python -m robosystems.scripts.sec_pipeline run \
        --tickers {{ticker}} \
        {{ if year != "" { "--year " + year } else { "" } }} \
        {{ if _search == "" { "--skip-text-index" } else { "" } }}

# --- Phase 1: Download ---

# Download raw XBRL ZIPs to S3 (top N companies by market cap)
sec-download count="10" year="":
    UV_ENV_FILE={{_local_env}} uv run python -m robosystems.scripts.sec_pipeline download \
        --count {{count}} \
        {{ if year != "" { "--year " + year } else { "" } }}

# --- Phase 2: Process ---

# Process pending SEC filings by quarter
sec-process reset_errors="":
    UV_ENV_FILE={{_local_env}} uv run python -m robosystems.scripts.sec_pipeline process \
        {{ if reset_errors != "" { "--reset-errors" } else { "" } }}

# --- Phase 3: Materialize ---

# Rebuild the graph from every processed filing (staging, then the graph)
sec-materialize:
    @just sec-stage ""
    @just sec-materialize-graph

# Stage the processed SEC filings to DuckDB only
sec-stage year="":
    UV_ENV_FILE={{_local_env}} uv run python -m robosystems.scripts.sec_pipeline stage \
        --graph-id sec \
        {{ if year != "" { "--year " + year } else { "" } }}

# Rebuild the graph from the existing DuckDB staging
sec-materialize-graph:
    UV_ENV_FILE={{_local_env}} uv run python -m robosystems.scripts.sec_pipeline materialize-graph \
        --graph-id sec

# --- Phase 4: Text Search Indexing ---

# Index text blocks + narratives into OpenSearch (partitioned by quarter)
sec-index quarter:
    @{{ if _search == "" { "echo 'This stack does not run OpenSearch, which is where filing text is indexed. Set OPENSEARCH_ENABLED=true in .env, run just start, then run this again.' >&2; exit 1" } else { "true" } }}
    UV_ENV_FILE={{_local_env}} uv run python -m robosystems.scripts.sec_pipeline index {{quarter}} \
        --graph-id sec

# --- Utilities ---

# Reset SEC database and S3 data (use clear_s3="" to skip S3/SourceFiles cleanup)
sec-reset clear_s3="true":
    UV_ENV_FILE={{_local_env}} uv run python -m robosystems.scripts.sec_pipeline reset \
        {{ if clear_s3 != "" { "--clear-s3" } else { "" } }}

# Validate SEC repository integrity
sec-health verbose="" json="" api_url="http://localhost:8001":
    UV_ENV_FILE={{_local_env}} uv run python -m robosystems.scripts.graph_health sec \
        --api-url {{api_url}} \
        {{ if verbose != "" { "--verbose" } else { "" } }} \
        {{ if json != "" { "--json" } else { "" } }}


## Misc ##

# Build the public docs catalog locally (docs/technical + docs/product) into .local/docs, as the Publish Docs workflow does
docs-build out=".local/docs":
    uv run --no-project python robosystems/scripts/publish_docs.py --technical docs/technical --product docs/product --out {{out}}

# Build the public vocabulary catalog as the Publish Docs workflow does (needs a case-sensitive disk)
vocabulary-build out=".local/vocabulary":
    uv run --no-project --with "rdflib>=7.0.0,<8.0" python robosystems/scripts/publish_vocabulary.py --frameworks frameworks --out {{out}}

# Forward Stripe webhook events to local API
stripe-webhook url="http://localhost:8000":
    stripe listen --all-snapshot --forward-to {{url}}/admin/v1/webhooks/stripe

# Clone frontend app repositories
clone-apps:
    @test -d ../robosystems-app || git clone https://github.com/RoboFinSystems/robosystems-app.git ../robosystems-app
    @test -d ../roboledger-app || git clone https://github.com/RoboFinSystems/roboledger-app.git ../roboledger-app
    @test -d ../roboinvestor-app || git clone https://github.com/RoboFinSystems/roboinvestor-app.git ../roboinvestor-app

# Clean up development artifacts
clean:
    rm -rf .pytest_cache
    rm -rf .ruff_cache
    rm -rf __pycache__
    rm -rf robosystems_service.egg-info
    find . -type d -name "__pycache__" -exec rm -rf {} +
    find . -type f -name "*.pyc" -delete

# Clean up development data (reset all local data)
clean-data:
    @just clean
    rm -rf ./data/lbug-dbs
    rm -rf ./data/staging
    rm -rf ./data/lance
    docker volume rm -f {{_store_volumes}}
    rm -rf ./.local/config.json

# Wipe Postgres, Valkey, OpenSearch, SeaweedFS and DynamoDB Local (stops the stack first; `just start` brings it back empty)
clean-volumes:
    @just teardown
    docker volume rm -f {{_store_volumes}}
    rm -rf ./.local/config.json

# Full local reset — tear down, wipe local data, rebuild the stack
reset-local:
    @just teardown
    @just clean-data
    @just rebuild

# Show help
help:
    @just --list

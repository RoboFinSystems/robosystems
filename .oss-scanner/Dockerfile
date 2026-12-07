# Build RoboSystems for Anthropic's OSS Scanner.
# The scanner uses the repository root as the build context and audits /src offline, so everything the
# tests need is installed here: the Python environment from uv.lock, and the PostgreSQL and Valkey
# servers the unit suite talks to (CI runs them as service containers; here they run inside the image).
FROM python:3.14-slim

SHELL ["/bin/bash", "-o", "pipefail", "-c"]

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential ca-certificates curl git libpq-dev postgresql valkey-server \
    && rm -rf /var/lib/apt/lists/*

# The uv the repository pins: it moves with the other pins listed in the root Dockerfile.
COPY --from=ghcr.io/astral-sh/uv:0.13.7 /uv /usr/local/bin/uv

# Scanner contract: the checkout lives inside the image, at /src.
COPY . /src
WORKDIR /src

# The whole development environment, as CI installs it.
RUN uv sync --frozen --all-extras --dev

# What pytest.ini sets for the suite, set for the whole image so alembic, scripts and an
# ad-hoc API server see the same configuration as the tests.
ENV ENVIRONMENT=test \
    DATABASE_URL=postgresql://postgres:postgres@localhost:5432/robosystems_test \
    TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/robosystems_test \
    EXTENSIONS_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/extensions \
    POSTGRES_PASSWORD=postgres \
    VALKEY_URL=redis://localhost:6379 \
    VALKEY_AUTH_TOKEN=valkey \
    JWT_SECRET_KEY=test-jwt-secret-key-12345678901234567890abcdef \
    CONNECTION_CREDENTIALS_KEY=test-connection-credentials-key-12345678901234567890abcdef \
    GRAPH_API_URL=http://localhost:8001 \
    LBUG_DATABASE_PATH=/src/data/lbug-dbs

# Create both databases and migrate the extensions one now: its first migration seeds the taxonomy
# library from frameworks/, which takes over a minute. The platform database is built by the test
# fixtures themselves. The data directory is part of the image, so services.sh only has to start
# the servers.
RUN mkdir -p /src/data/lbug-dbs \
    && .oss-scanner/services.sh \
    && uv run alembic -c migrations/extensions.ini upgrade head \
    && uv run alembic -c migrations/extensions.ini current | grep -q "(head)" \
    && .oss-scanner/services.sh stop

# The network is gone after this point, so `uv run` must use the environment built above as it is.
ENV UV_FROZEN=1 \
    UV_NO_SYNC=1 \
    UV_OFFLINE=1 \
    VIRTUAL_ENV=/src/.venv \
    PATH=/src/.venv/bin:$PATH

# A fast slice of the security tests, so the image is known to work; a failing test must not abort
# the build. Start the servers first in any new shell: `.oss-scanner/services.sh`.
RUN .oss-scanner/services.sh \
    && (pytest tests/security -q -p no:cacheprovider -o addopts="" \
        || echo "WARNING: pytest reported failures") \
    && .oss-scanner/services.sh stop

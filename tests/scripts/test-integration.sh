#!/bin/bash
# Runs the whole pepdbagent test suite, including tests/integration, against a throwaway
# PostgreSQL in Docker, then removes the database. Each run gets its own port and container,
# so several can run at once.
#
# Usage:
#   ./tests/scripts/test-integration.sh                  # install with uv, run all tests
#   ./tests/scripts/test-integration.sh -k "test_views"  # extra arguments go to pytest
#   ./tests/scripts/test-integration.sh --no-install     # skip the install step
#
# Python environment: the active virtualenv ($VIRTUAL_ENV) if there is one, otherwise ./.venv
# (created with `uv venv` if missing). The install step runs: uv pip install -e ".[test]"

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
cd "$PROJECT_ROOT"

SERVICES_SCRIPT="$SCRIPT_DIR/services.sh"

SKIP_INSTALL=false
PYTEST_ARGS=()
for arg in "$@"; do
    if [ "$arg" = "--no-install" ]; then
        SKIP_INSTALL=true
    else
        PYTEST_ARGS+=("$arg")
    fi
done

if [ -z "${VIRTUAL_ENV:-}" ]; then
    if [ ! -d .venv ] && [ "$SKIP_INSTALL" = false ]; then
        uv venv -q .venv
    fi
    if [ -d .venv ]; then
        export VIRTUAL_ENV="$PROJECT_ROOT/.venv"
    fi
fi
if [ -n "${VIRTUAL_ENV:-}" ]; then
    PYTHON="$VIRTUAL_ENV/bin/python"
else
    PYTHON="python3"
fi

# A free port and a container name of our own.
export PEPDBAGENT_TEST_RUN_ID="$$"
export PEPDBAGENT_TEST_DB_PORT="${PEPDBAGENT_TEST_DB_PORT:-$(python3 -c 'import socket; s=socket.socket(); s.bind(("",0)); print(s.getsockname()[1]); s.close()')}"
export PEPDBAGENT_TEST_CONTAINER="pepdbagent-db-test-${PEPDBAGENT_TEST_RUN_ID}"

SERVICES_STARTED=false
cleanup() {
    local exit_code=$?
    if [ "$SERVICES_STARTED" = true ]; then
        "$SERVICES_SCRIPT" stop
    fi
    exit $exit_code
}
trap cleanup EXIT INT TERM

if [ "$SKIP_INSTALL" = false ]; then
    echo "Installing pepdbagent into ${VIRTUAL_ENV:-the current environment} with uv..."
    uv pip install -q -e ".[test]"
fi

"$SERVICES_SCRIPT" start
SERVICES_STARTED=true

# With this set, tests/integration runs, and stops loudly if the database can't be reached.
export RUN_INTEGRATION_TESTS=true
"$PYTHON" -m pytest tests/ -x -vv "${PYTEST_ARGS[@]}"

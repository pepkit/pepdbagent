#!/bin/bash
# Test services for pepdbagent: the PostgreSQL that tests/integration needs.
#
# Usage:
#   ./tests/scripts/services.sh start   # Start PostgreSQL
#   ./tests/scripts/services.sh stop    # Stop and remove it
#   ./tests/scripts/services.sh status  # Show whether it is running
#
# Several runs can go at once: each uses its own container and port (see the variables below).

set -e

RUN_ID="${PEPDBAGENT_TEST_RUN_ID:-$$}"
CONTAINER_NAME="${PEPDBAGENT_TEST_CONTAINER:-pepdbagent-db-test-${RUN_ID}}"
DB_PORT="${PEPDBAGENT_TEST_DB_PORT:-5432}"

# Must match DSN in tests/utils.py.
DB_USER="postgres"
DB_PASS="pass8743hf9h23f87h437"
DB_NAME="pep-db"

start_postgres() {
    echo "Starting PostgreSQL..."
    echo "  Container: $CONTAINER_NAME"
    echo "  Port: $DB_PORT"

    docker rm -f "$CONTAINER_NAME" 2>/dev/null || true

    docker run -d \
        --name "$CONTAINER_NAME" \
        -e POSTGRES_USER="$DB_USER" \
        -e POSTGRES_PASSWORD="$DB_PASS" \
        -e POSTGRES_DB="$DB_NAME" \
        -p "127.0.0.1:${DB_PORT}:5432" \
        --tmpfs /var/lib/postgresql/data \
        postgres:17 -c max_connections=500

    echo "Waiting for PostgreSQL..."
    for i in $(seq 1 30); do
        if docker exec "$CONTAINER_NAME" pg_isready -U "$DB_USER" -d "$DB_NAME" 2>/dev/null; then
            echo "PostgreSQL is ready!"
            return 0
        fi
        sleep 1
    done
    echo "Failed to start PostgreSQL"
    docker logs "$CONTAINER_NAME"
    return 1
}

stop_db() {
    echo "Stopping database ($CONTAINER_NAME)..."
    docker rm -f "$CONTAINER_NAME" 2>/dev/null || true
}

case "${1:-}" in
    start)
        start_postgres
        echo ""
        echo "To run the integration tests against it:"
        echo "  export PEPDBAGENT_TEST_DB_PORT=$DB_PORT RUN_INTEGRATION_TESTS=true"
        echo "  pytest"
        ;;
    stop)
        stop_db
        ;;
    status)
        docker ps -f "name=$CONTAINER_NAME" --format "DB: {{.Names}} | {{.Ports}} | {{.Status}}" 2>/dev/null || echo "DB: Not running"
        ;;
    *)
        echo "Usage: $0 {start|stop|status}"
        echo ""
        echo "Environment variables, for running several at once:"
        echo "  PEPDBAGENT_TEST_RUN_ID    - unique id (default: this shell's PID)"
        echo "  PEPDBAGENT_TEST_DB_PORT   - database port (default: 5432)"
        echo "  PEPDBAGENT_TEST_CONTAINER - container name (default: pepdbagent-db-test-\$RUN_ID)"
        exit 1
        ;;
esac

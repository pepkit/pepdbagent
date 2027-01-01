"""Fixtures for the tests that need a real PostgreSQL database.

Tests here are skipped unless RUN_INTEGRATION_TESTS=true (see tests/conftest.py). When it is
set, the database must be reachable: if it is not, the whole run stops with an error instead
of quietly skipping tests.

Run them with tests/scripts/test-integration.sh, which starts a throwaway PostgreSQL in
Docker, points the tests at it, and sets RUN_INTEGRATION_TESTS=true.
"""

import pytest
from sqlalchemy import create_engine, text

from ..conftest import RUN_INTEGRATION_TESTS
from ..utils import DB_HOST, DB_PORT, DSN


def _postgres_problem() -> str | None:
    """Return why the test database can't be used, or None if it can."""
    engine = create_engine(DSN, connect_args={"connect_timeout": 5})
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
    except Exception as e:
        return f"cannot connect to PostgreSQL at {DB_HOST}:{DB_PORT} ({type(e).__name__}: {e})"
    finally:
        engine.dispose()
    return None


@pytest.fixture(scope="session", autouse=True)
def require_postgres():
    """Stop the run loudly if integration tests are on but the database is unusable."""
    if not RUN_INTEGRATION_TESTS:
        return
    problem = _postgres_problem()
    if problem:
        pytest.exit(
            "RUN_INTEGRATION_TESTS=true but the test database is not usable: "
            f"{problem}\nStart one with tests/scripts/test-integration.sh "
            "(or tests/scripts/services.sh start, then export PEPDBAGENT_TEST_DB_PORT).",
            returncode=1,
        )

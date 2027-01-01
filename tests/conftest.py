"""Shared test setup.

Test layout:
- tests/             tests that need no outside service; they run with plain `pytest`.
- tests/integration  tests that need a real PostgreSQL. They run only when
                     RUN_INTEGRATION_TESTS=true, which tests/scripts/test-integration.sh sets
                     after it starts a throwaway database.
"""

import os
from pathlib import Path

import pytest

INTEGRATION_DIR = Path(__file__).parent / "integration"
RUN_INTEGRATION_TESTS = os.getenv("RUN_INTEGRATION_TESTS") == "true"


def pytest_collection_modifyitems(config, items):
    """Skip the tests in tests/integration unless RUN_INTEGRATION_TESTS=true."""
    if RUN_INTEGRATION_TESTS:
        return
    skip_integration = pytest.mark.skip(
        reason="needs PostgreSQL: run tests/scripts/test-integration.sh "
        "(or set RUN_INTEGRATION_TESTS=true with a test database running)"
    )
    for item in items:
        if INTEGRATION_DIR in Path(item.path).parents:
            item.add_marker(skip_integration)

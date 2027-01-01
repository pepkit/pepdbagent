# Test pepdbagent

Plain `pytest` runs the tests that need no outside service. The tests in
`tests/integration/` need a PostgreSQL database, so they are skipped unless
`RUN_INTEGRATION_TESTS=true`.

### Run every test, with a throwaway database

This needs Docker and uv. It starts PostgreSQL in a container, runs the whole suite
against it, and removes the container at the end:

```bash
./tests/scripts/test-integration.sh
```

Extra arguments go to pytest, for example `./tests/scripts/test-integration.sh -k test_views`.

### Keep a database running while you work

```bash
./tests/scripts/services.sh start     # PostgreSQL on port 5432
RUN_INTEGRATION_TESTS=true pytest
./tests/scripts/services.sh stop
```

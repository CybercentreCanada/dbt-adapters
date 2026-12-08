# Quickstart Validation: Quote and Backtick Handling

This guide describes the implemented quote and backtick checks. See [validation.md](validation.md) for executed results and environment limitations.

Refer to [contracts/quoting-and-partitions.md](contracts/quoting-and-partitions.md) for expected behavior and [data-model.md](data-model.md) for identifier/partition identity.

## Prerequisites

- Run adapter commands from `dbt-spark/`, following repository AGENTS.md.
- Hatch, the adapter environment, Docker Compose, Java 17, and access to the existing pinned Spark/Iceberg artifacts.
- The local catalog requires port 8181 and the matching warehouse mount to be available. Use the existing runner, which refuses an existing catalog and cleans up only what it starts.
- Keep credentials outside tracked files. For remote profiles, use `test.env.example` as the authoritative variable list and a private `test.env`.
- Changelog tooling must be available when implementing the user-facing fixes; add the entry with `changie new`.

```bash
cd /home/jbisson/github/dbt-adapters/dbt-spark
hatch run setup
```

## 1. Fast regression and quality checks

Existing commands:

```bash
hatch run code-quality
hatch run unit-tests
hatch run unit-tests tests/unit/test_identifier_quoting.py tests/unit/test_session_correctness.py tests/unit/test_partition_sync.py tests/unit/test_macros.py tests/unit/test_streaming_materialization.py tests/unit/test_microbatch_macros.py tests/unit/test_write_order.py -n 0
```

If adding arguments, include `tests/unit` or explicit files: Hatch's `{args:tests/unit}` replaces the default path, so `hatch run unit-tests -rs` alone can collect functional tests too.

Expected outcomes: existing cases stay green; new literal/partition cases exercise actual helpers and exact input round-trips. Compilation checks reject invalid generated code; writer recording doubles verify exact argument values, including emoji and literal backslashes. Unsupported types/options/transforms still fail validation. Default unit-suite live skips are expected and do not establish live correctness.

## 2. Full local acceptance run

The runner includes the quote and streaming-session cases in its Hatch suites:

```bash
SPARK_LOCAL_IP=127.0.0.1 bash scripts/run_local_tests.sh
```

Expected evidence:

- Six comment test classes pass, each building table/view/incremental/ephemeral behavior and checking two runs: 48 combinations.
- New `tests/functional/adapter/test_quote_handling.py` cases create/update/read/remove descriptions and properties with exact text preservation; simple controls retain results.
- Extended `test_streaming_session.py` and live writer cases cover SQL/Python streaming, ordinary Python creation, managed write-order creation, and the fallback template path.
- Partition metadata references the intended source field for embedded backticks, quoted periods, commas, and nested paths. Invalid partition configuration leaves a pre-existing schema/spec unchanged.
- Stream fixtures stop only their own queries and the runner tears down its own catalog. Do not stop unrelated services to force a run.

For focused functional diagnosis, use the existing local environment command while a catalog you started is running:

```bash
SPARK_LOCAL_IP=127.0.0.1 hatch run local-spark-iceberg:python -m pytest tests/functional/adapter/test_sql_comments.py tests/functional/adapter/test_quote_handling.py tests/functional/adapter/test_streaming_session.py --profile local_spark_iceberg -n 0
```

A missing catalog or unavailable artifact is an environment limitation, not a feature pass.

## 3. Opt-in writer and function checks

Existing commands; loopback avoids the connection-refusal problem seen earlier:

```bash
SPARK_LOCAL_IP=127.0.0.1 hatch run local-spark-tests:test
SPARK_LOCAL_IP=127.0.0.1 hatch run write-order-tests:test
DBT_RUN_SPARK_FUNCTION_TESTS=1 SPARK_LOCAL_IP=127.0.0.1 hatch run local-spark-iceberg:python -m pytest --noconftest tests/unit/test_functions_live.py -n 0
```

Expected outcomes: intended quote-bearing names resolve, writer properties retain text, and authoritative partition metadata preserves the source name. Python/streaming truncate remains rejected. If the detached write-order environment loads an older base-library version, record it; it does not replace the declared-floor qualification below.

## 4. Published dependency compatibility

Isolated environments `quote-compat-floor` and `quote-compat-current` use published dbt-adapters 1.24.6 and 1.25.0 respectively, install the local Spark project, and omit editable base-library pre-install commands. Let the resolver select a compatible dbt-core; do not force an incompatible core into the floor environment.

Run the installed environments:

```bash
hatch run quote-compat-floor:python -m pip show dbt-adapters dbt-core dbt-spark
hatch run quote-compat-floor:python -m pytest tests/unit/test_identifier_quoting.py tests/unit/test_session_correctness.py tests/unit/test_partition_sync.py tests/unit/test_quote_literals.py tests/unit/test_quote_python_literals.py tests/unit/test_quote_partition_rendering.py tests/unit/test_quote_target_paths.py -n 0
hatch run quote-compat-current:python -m pip show dbt-adapters dbt-core dbt-spark
hatch run quote-compat-current:python -m pytest tests/unit/test_identifier_quoting.py tests/unit/test_session_correctness.py tests/unit/test_partition_sync.py tests/unit/test_quote_literals.py tests/unit/test_quote_python_literals.py tests/unit/test_quote_partition_rendering.py tests/unit/test_quote_target_paths.py -n 0
```

Record base-library import locations as well as versions; an editable-install request alone does not prove the imported implementation. Both matrices must produce the same names/results with no duplicated escaping. Use the declared package floor at implementation time if it changes.

## 5. Existing remote SQL integration profile

Where the existing Apache Spark service/artifacts are available, exercise changed SQL grammar through the normal integration runner:

```bash
hatch run integration-tests --profile apache_spark --test-path tests/functional/adapter/test_sql_comments.py
```

The existing Dagger runner accepts `--test-path`; this command targets the verified comment fixture. Do not report a profile you could not execute as passed. Session-only Iceberg/streaming features remain covered by the local catalog profile.

## Evidence to retain

Record the revision, Python/Spark/base-library/core versions and source locations, parser settings, executed test files and outcomes, and any runtime-specific skips. Distinguish the already-verified baseline from newly fixed cases. Acceptance requires exact observed values, successful supported flows, unchanged targets on invalid partition inputs, the 48 comment combinations, and green existing controls. Executed qualification is recorded in validation.md.

# Quickstart: Validate Spark Streaming Models

Run commands from the `dbt-spark` package directory. The precise configuration contract is in [streaming-model.md](contracts/streaming-model.md); see [data-model.md](data-model.md) for state and precedence.

## Prerequisites

- Use the repository's existing Hatch environment and dbt-spark development setup.
- For the opt-in live test, provide Java 11 or 17, PySpark 4.1.4, and the Iceberg runtime used by the local fixture. First-time runtime resolution may need network access. Use temporary local storage, not production credentials.

## Focused unit validation

```bash
cd dbt-spark
hatch run unit-tests tests/unit/test_streaming_materialization.py tests/unit/test_macros.py -n 0
```

Expected: all selected tests pass, including the added cases for pre-mutation validation, both model languages, reuse and wait behavior, options, and SQL rewrite failures. Confirm that assertions exercise behavior rather than only rendered source text.

## Opt-in local Spark validation

```bash
cd dbt-spark
hatch run local-spark-tests:test
```

Expected: the local Iceberg sink receives stream output, a second execution reuses the active query, and partitioned sink creation succeeds. This suite executes rendered code directly; it does not replace the end-to-end dbt validation below. A skipped suite is not a passing live test. Fixtures must stop their own queries and Spark session.

## End-to-end local dbt validation

Run:

```bash
cd dbt-spark
hatch run local-spark-iceberg:python -m pytest tests/functional/adapter/test_streaming_session.py --profile local_spark_iceberg -n 0
```

Expected: actual dbt runs start one target-named query for each SQL and Python streaming model and create the expected Iceberg targets. The test overrides the local profile's REST catalog with an isolated Hadoop catalog, and stops its queries before cleanup. Report missing prerequisites or skips rather than claiming a passing end-to-end run.

## Before completion

- Verify both missing and existing targets, checkpoint/trigger precedence, model-level wait override, invalid option side-effect ordering, and metadata handling in focused tests.
- Run `hatch run code-quality` for code changes and include a changelog entry for user-facing behavior changes.
- Keep any external integration test credentials outside version control; report unavailable live prerequisites explicitly.

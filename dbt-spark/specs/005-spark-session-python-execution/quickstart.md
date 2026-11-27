# Quickstart: Validate Spark Session Python Model Execution

Run commands from the `dbt-spark` package directory. The configuration and outcome contract is in [session-python-model-execution.md](contracts/session-python-model-execution.md); lifecycle details are in [data-model.md](data-model.md).

## Prerequisites

- Use the repository's existing dbt-spark Hatch development environment.
- For local Spark/Iceberg validation, use the configured `local_spark_iceberg` environment and profile, compatible Java/Spark components, and isolated temporary storage/catalog state.
- Install any optional model-result dependencies needed by a test. The adapter does not install model dependencies automatically.
- Do not use production credentials or storage for functional tests.

## Focused unit validation

```bash
cd dbt-spark
hatch run unit-tests -- tests/unit/test_adapter.py tests/unit/test_session_correctness.py tests/unit/test_macros.py tests/unit/test_microbatch_macros.py tests/unit/test_streaming_materialization.py
```

Expected: explicit submission selection and unchanged defaults are covered; configured session behavior and generated table/incremental paths remain valid; unsupported outputs and model exceptions fail explicitly with the original cause available. Keep focused helper error cases in the selected unit coverage.

## Local Spark incremental validation

```bash
cd dbt-spark
hatch run local-spark-iceberg:python -m pytest tests/functional/adapter/test_python_incremental_staging_location.py tests/functional/adapter/incremental_strategies/test_microbatch_session.py --profile local_spark_iceberg -n 0
```

Expected: repeated incremental runs apply the configured changes, session-based staging remains a temporary view rather than a physical staging table, and supported session microbatches retain their behavior. A skipped or unavailable local Spark environment is not a passing live validation.

## Boundaries and regression checks

- Verify in tests that session connection selection alone does not change Python submission defaults.
- Verify that the configured session parameters and compiled model context reach model execution; do not assert universal session identity across runtime contexts.
- Keep streaming and managed write-order tests separate. Run their focused suites when a shared helper or publication path changes.
- Confirm temporary-view cleanup/lifetime and ordinary physical-create limitations are not silently changed.
- Run `hatch run code-quality` for Python or macro code changes. Add a changelog entry only when the verified change is user-facing.

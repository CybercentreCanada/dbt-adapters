# Quickstart: Validate Python Incremental Staging Locations

Run commands from `dbt-spark/`.

## Prerequisites

- Python dependencies and the dbt-spark Hatch environment are installed.
- For the functional test, local Spark/Iceberg dependencies and the `local_spark_iceberg` profile are available.
- Start the local Iceberg REST catalog as described in the dbt-spark README, without replacing an existing shared service.
- Tests use isolated disposable local storage; do not use production storage locations or credentials.

## Macro unit tests

```bash
hatch run unit-tests tests/unit/test_macros.py
```

Expected result: the location macro tests pass for permanent targets, default staging identifiers, microbatch-suffixed identifiers, and format-specific location clauses. Permanent paths remain alias-based.

## Local Spark Iceberg functional test

```bash
hatch run local-spark-iceberg:python -m pytest tests/functional/adapter/test_python_incremental_staging_location.py --profile local_spark_iceberg -n 0
```

Expected result: an existing-target Python incremental run succeeds with physical staging; catalog locations distinguish the permanent target from staging; incremental results are correct; physical staging is cleaned up; and temporary-view behavior remains compatible.

The test uses a test-only `spark_resolve_incremental_tmp_relation` override to verify custom relation routing, location selection, cleanup, and rejection of a staging identifier that matches the target. It does not certify remote Databricks submission or physical microbatch execution; those need a suitable integration environment.

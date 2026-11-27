# Quickstart: Validate Spark SQL and Python UDF Registration

## Prerequisites

- dbt-spark checkout and Hatch environment
- PySpark 4.1.4 for live local tests
- Optional Apache Polaris/Iceberg environment for catalog coexistence tests

## 1. Run Unit and Registry Tests

```shell
cd dbt-spark
hatch run unit-tests -- tests/unit/test_functions.py -v
```

Expected outcome:
- SQL and Python contracts validate.
- Invalid names, scopes, volatility, grants, runtime versions, and data types fail.
- Repeated registration is idempotent.
- Session replay and cleanup behave according to invocation ownership.
- Function dependency checks fail before unselected functions execute.

## 2. Run Live Local Spark Registration Tests

```shell
cd dbt-spark
DBT_RUN_SPARK_FUNCTION_TESTS=1 hatch run unit-tests -- tests/unit/test_functions_live.py -n 0 -v
```

Expected outcome:
- SQL and Python functions execute with expected scalar results.
- Multiple arguments and null inputs preserve result values.
- A second Spark session receives replayed functions.
- Changing a function source replaces or validates the existing registration according to Spark behavior.
- Distributed Python rows execute successfully.
- Cleanup removes adapter-owned temporary functions.

## 3. Run Native dbt Functional Tests

```shell
cd dbt-spark
hatch run integration-tests -- tests/functional/adapter/test_functions.py --profile spark_session -n 0
```

Expected outcome:
- Parse and compile do not register functions.
- A concurrent build succeeds for SQL/Python functions and consumers.
- Function result reporting returns normal dbt function results.
- Model-only selection fails with missing-selection guidance.
- Rebuilding function ancestors restores availability.

## 4. Run Polaris/Iceberg Validation

Provision credentials and then run:

```shell
cd dbt-spark
hatch run integration-tests -- tests/functional/adapter/test_functions.py --profile polaris -n 0
```

The profile must use:
- Apache Spark 4.x
- Native parser configuration
- Iceberg 1.12.0-compatible runtime libraries
- `flags.spark_table_only: true`
- No `IcebergSparkSessionExtensions` for SQL routine registration

Expected outcome:
- SQL and Python table consumers succeed through the Polaris catalog.
- Iceberg table provider metadata is preserved.
- Temporary functions disappear from the session after invocation cleanup.
- Persistent view materialization and incompatible parser configuration fail explicitly.

## 5. Run Quality Checks

```shell
cd dbt-spark
hatch run code-quality
```

Implementation changes must pass targeted unit, live, functional, and quality checks where the environment is available.

## 6. Verify FR-029 and FR-031

Run:

```shell
cd dbt-spark
hatch run unit-tests -- tests/unit/test_functions.py tests/unit/test_functions_live.py -n 0 -v
```

Verify:
- Native-parser table-only mode lists tables without view discovery.
- Persistent view materialization is rejected in table-only mode.
- SQL routine registration rejects `IcebergSparkSessionExtensions`.
- Python registration namespaces contain no profile or session objects.
- Registration and worker errors remain actionable without credential or profile disclosure.
- The live function suite passed on PySpark 4.3.0 in this workspace; version-pinned 4.1.4/4.1.3 and minimum feature-capable dbt-core matrix certification remains environment-dependent.
- Databricks persistent-function and live Polaris suites were not available in this workspace; they remain separate regression requirements.

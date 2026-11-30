# Quickstart Validation

## Prerequisites

- Run commands from `dbt-spark/`.
- Use the existing dbt-spark hatch environment.
- Use unit fixtures or an isolated local Spark/Iceberg test profile.

## Focused unit validation

```bash
hatch run unit-tests -- tests/unit/test_partition_sync.py tests/unit/test_session_correctness.py tests/unit/test_microbatch_macros.py tests/unit/test_streaming_materialization.py
```

## Expected cases

- Disabled and non-Iceberg checks make no metadata calls.
- Equivalent expressions, quoting variants, and unpartitioned tables do not drift.
- Changed order or transform arguments produce warning or error output.
- Session connections follow live Spark case sensitivity.
- Invalid configuration and malformed DDL fail explicitly in warning mode.
- Incremental microbatches claim sync once per target and invocation.
- Streaming existing targets are checked before execution without stopping
  active queries.

## Functional validation

Run the metadata functional tests only when a configured local Spark profile is
available:

```bash
hatch run local-spark-iceberg:adapter-tests -- tests/functional/adapter/test_metadata_session.py
```

Functional coverage must use the `local_spark_iceberg` profile, isolated schemas,
and existing fixture cleanup. If the local Spark/Iceberg prerequisites are not
available, record functional validation as not run rather than substituting the
unit-only result.

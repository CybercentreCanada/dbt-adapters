# Quickstart: Validate the Feature

All commands run from `dbt-spark/`. For details on entities and expectations, see [data-model.md](data-model.md) and [contracts/version-partition-assertion.md](contracts/version-partition-assertion.md).

## Prerequisites

- Java 17, Hatch, Docker with Compose, and network access to PyPI, Maven Central, and archive.apache.org.
- Start the local Iceberg REST catalog as described in README "Local Spark Iceberg Functional Tests".

## 1. New test on Spark 4.1.4 + Iceberg (US1, US2, FR-001–FR-013)

```shell
hatch env remove local-spark-iceberg   # picks up the pyspark==4.1.4 pin
hatch run local-spark-iceberg:unit-tests
hatch run local-spark-iceberg:functional-tests -k MicrobatchVersionedHourly
```

**Expected outcome**:

- The unit suite passes, including the 4.1.4 pin assertion.
- 6 test classes pass. Each covers one declaration style (model YAML, version YAML, or SQL `config()`) in one batch mode (sequential or concurrent).
- In every class, both versions report partition fields `['hours(event_time)']` and per-hour counts `{0: 2, 1: 2}` after both builds.

Finally, run the whole command without `-k` and confirm that it passes.

## 2. Remaining Spark runtimes at 4.1.4 (FR-014, FR-015, scenario 1.6)

```shell
hatch env remove local-spark-tests && hatch run local-spark-tests:test
hatch env remove write-order-tests && hatch run write-order-tests:test
docker build -f docker/spark.Dockerfile docker/ -t dbt-spark-thrift:4.1.4
docker run --rm --entrypoint /usr/spark/bin/spark-submit dbt-spark-thrift:4.1.4 --version
hatch run integration-tests   # dagger CI container, apache_spark profile
```

**Expected outcome**: Each suite passes. `spark-submit --version` prints `version 4.1.4`, and the write-order live session reports Spark 4.1.4.

## 3. Quality gates

```shell
hatch run code-quality
ls .changes/unreleased/   # Breaking Changes (write-order gate), Under the Hood (runtime), Fixes (only if adapter fixed)
```

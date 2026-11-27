# Phase 0 Research: Versioned Microbatch Hourly Partitioning on Spark 4.1.4

The Technical Context has no open NEEDS CLARIFICATION items. Each section below records one decision as Decision, Rationale, and Alternatives.

## R1. Reading a version table's partition specification

- **Decision**: For each version relation, run `SHOW CREATE TABLE` and parse the result with `PartitionProcessor.from_show_create_table(...)` from `src/dbt/adapters/spark/relation_configs/partitions.py`. That helper uses `_parse_partition_spec` internally. Then compare the parsed partition list to exactly `['hours(event_time)']`.
- **Rationale**: This is the same path `adapter.check_partition_sync` uses (`impl.py`), so the test and the adapter share one definition of "partition spec". The parser also normalizes Iceberg's `hours(event_time)` output, and it reports the actual fields, which FR-003 needs for its failure message.
- **Alternatives**:
  - Iceberg metadata table `<table>.partitions`: it shows partition *values*, not the transform, so it is weaker for FR-002.
  - `DESCRIBE EXTENDED` "# Partitioning" rows: its format differs between Spark versions and nothing else in the suite uses it.
  - `adapter.check_partition_sync`: it raises or warns only on drift and doesn't expose the actual fields.

## R2. Version relation naming and config precedence

- **Decision**:
  - The model is declared once in `schema.yml` with `versions: [{v: 1}, {v: 2, …}]`. The files are named `<model>_v1.sql` and `<model>_v2.sql`, and the relations default to `<model>_v1` and `<model>_v2`. The test resolves them with `relation_from_name(project.adapter, "<model>_v<N>")`.
  - **Style A (model-level YAML)**: the model-level `config:` sets every microbatch and partition key. `v2` adds a column (via `columns: - include: all` plus the new column in SQL), which is the unrelated override.
  - **Style B (version-level YAML)**: each `versions[].config:` block repeats the full set of keys, and the model has no model-level partition.
  - **Style C (SQL `config()`)**: each version's SQL file calls `config()` with the full set. YAML only declares the versions.
- **Rationale**: dbt-core applies config precedence SQL `config()` > version-level YAML > model-level YAML > `dbt_project.yml`. Covering each layer isolates where a lost `partition_by` could come from (FR-004/FR-005).
- **Alternatives**: one parametrized model file with Jinja branches. It was rejected because it hides which declaration style failed.

## R3. Test structure for 3 styles × 2 batch modes

- **Decision**:
  - The new module `tests/functional/adapter/incremental_strategies/test_microbatch_versioned_hourly.py` contains a base class with the shared assertions.
  - Six concrete classes (`Test…ModelYaml{Sequential,Concurrent}`, `Test…VersionYaml{…}`, `Test…SqlConfig{…}`) override only the `models` fixture.
  - Each `models` fixture depends on `local_session_profile`, as `test_microbatch_session.py` does, so the tests skip outside `--profile local_spark_iceberg`.
  - `concurrent_batches` is set by the fixture string.
- **Rationale**: dbt-tests-adapter's `project` fixture is class-scoped. One class per setup gives each its own schema and cleanup, and the class name shows which style and mode failed (FR-003/FR-011).
- **Alternatives**: `pytest.mark.parametrize` on a single class. It was rejected because the class-scoped `project` fixture can't be parametrized cleanly per setup.

## R4. Build window, expected counts, and assertions

- **Decision**:
  - Reuse the 5-row input model from `test_microbatch_session.py`.
  - Call `run_dbt(["run", "--event-time-start", "2020-01-01T00:00:00", "--event-time-end", "2020-01-01T02:00:00"])` twice. Use the identical window both times (Clarification, OS-004).
  - After each run, assert for each version:
    - status Success with 2 successful batches;
    - partitions equal to `['hours(event_time)']`;
    - per-hour counts equal to `{00: 2, 01: 2}`, from `select hour(event_time), count(*) … group by 1`.
  - Failure messages name the version and the actual partition list (FR-003).
- **Rationale**: This is the proven window from the existing hourly test. The 02:30 row falls outside the window, so the count check also catches any batch that overwrote another hour or leaked outside the window.
- **Alternatives**: a growing window on the second build. It was rejected by the user (OS-004).

## R5. Spark 4.1.4 artifacts

- **Decision**: Use `pyspark==4.1.4`, which is on PyPI, and the tarball `https://archive.apache.org/dist/spark/spark-4.1.4/spark-4.1.4-bin-hadoop3.tgz` (HTTP 200 verified).
- **Rationale**: Spark 4.x publishes only the Hadoop 3 binary. The 4.1.4 tarball verified above is the Hadoop 3 one.
- **Alternatives**: none viable. The old `hadoop3.2` and `-scala2.13` naming doesn't apply to 4.x.

## R6. Java 17 container base images

- **Decision**:
  - `docker/spark.Dockerfile`: set `OPENJDK_VERSION=17`. Its base image `eclipse-temurin:${OPENJDK_VERSION}-jre` then resolves to `eclipse-temurin:17-jre`.
  - Dagger: `eclipse-temurin:17-jre`.
- **Rationale**: Spark 4.0 and later require Java 17 or newer. The local host also runs Java 17.0.20.
- **Alternatives**: Java 21, which Spark 4.x also supports. It was rejected so all environments stay on the version used for local testing.

## R7. Hudi bundle in the thrift/dagger containers

- **Decision**: In `docker/spark-defaults.conf` and `dagger/spark-container/spark-defaults.conf`, replace `org.apache.hudi:hudi-spark3-bundle_2.12:0.10.0` with `org.apache.hudi:hudi-spark4.1-bundle_2.13:1.2.1`. The latest release was verified in Maven Central metadata. Keep `HoodieSparkSessionExtension`, and add `spark.kryo.registrator org.apache.spark.HoodieSparkKryoRegistrar` if Hudi 1.x requires it at container startup.
- **Rationale**: A Spark 3 / Scala 2.12 bundle can't load on Spark 4.1 / Scala 2.13, so the container would fail to start. No functional test references the Hudi fixtures (`fixtures.py` defines them, but no test uses them), so the risk is limited to session startup.
- **Alternatives**: removing Hudi from the containers. It was rejected because it removes a capability without being asked to.

## R8. Write-order certification move (FR-015)

- **Decision**:
  - In `WriteOrderManager.supported` (`src/dbt/adapters/spark/relation_configs/write_order.py`), change the version gate from `^4\.0\.` to `^4\.1\.` and the error text to "certified Spark 4.1.x".
  - Update `tests/unit/test_write_order.py`: supported fixture `4.1.4`, unsupported set `3.5.6`, `4.0.3`, `4.2.0`, `5.0.0`.
  - Update `tests/unit/test_write_order_live.py`: runtime `iceberg-spark-runtime-4.1_2.13:1.12.0`, session check `4.1.`.
  - Update the README write-order section and the design spec (CON-002, PLT-001).
  - Add a **Breaking Changes** changie entry.
- **Rationale**: The clarification says the 4.1.4 certification *supersedes* 4.0.x, and the live suite will no longer run on 4.0. Accepting 4.0.x after it is no longer tested would contradict the certification model.
- **Alternatives**: accepting both 4.0.x and 4.1.x. It was rejected because 4.0.x would no longer be live-tested. If the live matrix fails on 4.1.4, the failure is a blocker to raise with the user, not a reason to keep the 4.0 gate.

## R9. Adapter fix path, if the test fails (FR-010)

- **Decision**: Diagnose the failure in this order:
  1. Confirm that the compiled `create table … partitioned by` DDL is present in the version's first-batch SQL (`target/run`).
  2. Check whether the version node's resolved `config.partition_by` is populated (`manifest.json`).
  3. Inspect the microbatch path in `incremental.sql` (batch 0 creates the table, and later batches insert overwrite).

  Then fix it in the macro or `impl.py` and add a **Fixes** changie entry.
- **Rationale**: The diagnosis follows the order data moves through: config resolution, then DDL compile, then execution.
- **Alternatives**: none. The fix is mandatory under the clarification.

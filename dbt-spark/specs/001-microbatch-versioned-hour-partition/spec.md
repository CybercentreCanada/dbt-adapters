# Feature Specification: Hourly Partitioning Is Preserved Across All Versions of a Microbatch Model

**Feature Branch**: `001-microbatch-versioned-hour-partition`

**Created**: 2026-11-26

**Status**: Implemented — tests passed without an adapter fix (FR-010 conditional path not triggered)

**Input**: User description: "this spec applies to the dbt-spark module, write a test case to make sure models with multiple version that are of type microbatch and are partition by hour endup both version being partition by hour, this is running on apache spark 4.1.4 , apache iceberg"

## Clarifications

### Session 2026-11-26

- Q: Where should the test be guaranteed to run, given the local Iceberg environment pins pyspark 4.1.3? → A: Bump the local Iceberg environment to pyspark 4.1.4 and run the test there.
- Q: Which configuration declaration styles must the test cover? → A: All three: model-level YAML inherited by all versions, version-level YAML `config:`, and SQL `config()` in each version file.
- Q: If the test exposes a defect, is fixing the adapter in scope? → A: Yes; fix the adapter in this feature so the test passes.
- Q: Should the test run hourly batches sequentially or concurrently? → A: Both; run each declaration style once with sequential batches and once with concurrent batches.
- Q: Keep the selective single-version build scenario (User Story 3 / FR-008)? → A: No; drop it.
- Q: Add a permanent negative test proving the check catches a missing hourly partition (SC-004)? → A: No; keep FR-003's failure-message requirement, drop SC-004, add no negative test.
- Q: Keep a test duration target (SC-005)? → A: No numeric target; drop SC-005.
- Q: What does "partitioned by hour" mean for the test? → A: The Iceberg hour transform `hours(event_time)` only.
- Q: Should the `local-spark-tests` environment also move to pyspark 4.1.4? → A: No; bump only `local-spark-iceberg`. → Superseded by "Which Spark environments move to 4.1.4": every Spark runtime in the module.
- Q: What should the second build process? → A: Rerun exactly the same event-time window as the first build, as the existing hourly test does.
- Q: Which Spark environments move to 4.1.4? → A: Every Spark runtime in the module: all three hatch envs (write-order moves to the Iceberg 4.1 runtime, superseding its 4.0.x certification), the Docker thrift image and the dagger CI container (both to Java 17), and the README.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Every version of a versioned hourly microbatch model is partitioned by hour (Priority: P1)

An analytics engineer maintains a model that has two versions (for example `v1` and `v2`). The model is incrementally built in hourly batches, and its hourly partitioning is declared once for the model so that all versions share it. When the engineer builds the project, each version produces its own table, and each of those tables must be partitioned by the hour of the event timestamp. A regression test guards this so that no version silently loses (or alters) its partitioning.

**Why this priority**: If any version loses its hourly partitioning, hourly batch overwrites can replace far more data than intended (or fail), and query pruning disappears. This is the core guarantee the user asked to protect.

**Independent Test**: Build a project containing one microbatch model with two versions and a shared hourly partition setting, then inspect the physical partitioning of both resulting tables and confirm each is partitioned by the hour of the event timestamp.

**Acceptance Scenarios**:

1. **Given** a microbatch model with versions `v1` and `v2`, hourly batches, and an hourly partition on the event timestamp declared at the model level, **When** the project is built for the first time, **Then** both the `v1` table and the `v2` table exist and each reports exactly one partition field: the hour of the event timestamp.
2. **Given** the same project already built once, **When** it is built again over exactly the same event-time window, **Then** both tables still report the `hours(event_time)` partition, no partition field has been added, removed, or changed, and the per-hour row counts are identical to the first build.
3. **Given** both versions have been built, **When** the rows in each table are counted per hour, **Then** each table contains the expected rows for every hourly batch in the input data and no batch overwrote another hour's data.
4. **Given** any declaration style, **When** the project is built once with sequential hourly batches and, in a separate setup, once with concurrent hourly batches, **Then** in both modes both version tables are partitioned only by the hour of the event timestamp and hold the expected rows per hour (verifies Clarifications: sequential and concurrent).
5. **Given** the `local-spark-iceberg` environment pinned to `pyspark==4.1.4`, **When** that environment's unit suite and `functional-tests` command run, **Then** the pin assertion passes and the new versioned microbatch test runs and passes on Spark 4.1.4 with Iceberg (verifies Clarifications: all Spark runtimes to 4.1.4; FR-009, FR-012, FR-013).
6. **Given** every Spark runtime aligned to 4.1.4, **When** the `local-spark-tests` and `write-order-tests` suites run and the Docker thrift image and dagger CI container are built, **Then** each reports Spark version 4.1.4 and its suite passes (verifies Clarifications: all Spark runtimes to 4.1.4; FR-014, FR-015).
7. **Given** a model-level hourly partition where `v2` also adds a column, **When** the project is built, **Then** both version tables are partitioned by the hour of the event timestamp.

---

### User Story 2 - Hourly partitioning holds when each version declares its own configuration (Priority: P2)

The engineer declares the hourly partitioning and microbatch settings separately on each version instead of once at the model level, either in the version's YAML `config:` block or in a `config()` call inside the version's SQL file. One version may also override unrelated settings (e.g., add a column). Both tables must still end up partitioned by hour.

**Why this priority**: Version-level overrides are a common way configuration gets dropped or replaced. It is a secondary path after the shared-config case.

**Independent Test**: For each declaration style (version-level YAML, per-file SQL `config()`), build a project where `v2` also adds a column and confirm both version tables are partitioned by the hour of the event timestamp.

**Acceptance Scenarios**:

1. **Given** a microbatch model where each version declares the same hourly partition and microbatch settings in its own version-level YAML `config:` block, **When** the project is built, **Then** both version tables are partitioned by the hour of the event timestamp.
2. **Given** a microbatch model where each version's SQL file declares the hourly partition and microbatch settings in its own `config()` call, **When** the project is built, **Then** both version tables are partitioned by the hour of the event timestamp.

---

### Edge Cases

- The latest version and a non-latest version both exist; the test must check each physically distinct table (not only the one reachable through the unversioned name/alias).
- The input data spans multiple hours within the same day; hourly partitioning must keep those hours separate (a day-level partition would incorrectly merge them).
- A rebuild runs after both tables already exist; partitioning must not drift between runs.
- If one version is missing its hourly partition, the test must fail with a message naming the version and showing the actual partition fields found.
- A project that uses `write_order` on Spark 4.0.x fails after this change with a "requires certified Spark 4.1.x" error. If `write_order` is omitted, behaviour is unchanged.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The test suite MUST include a functional test that builds a single microbatch model defined with at least two versions (`v1`, `v2`), configured with hourly batches and an hourly partition on its event timestamp, using the Iceberg table format.
- **FR-002**: The test MUST verify, for every version, that the resulting table's partition specification contains exactly one partition field, the Iceberg hour transform `hours(event_time)`; a derived hour column does not satisfy this.
- **FR-003**: The test MUST check each version's table independently and report, on failure, which version is incorrect and what partition fields it actually has.
- **FR-004**: The test MUST cover the case where the hourly partition is declared once at the model level and inherited by all versions (User Story 1).
- **FR-005**: The test MUST cover two further declaration styles, each in its own project setup: (a) the hourly partition and microbatch settings declared in each version's own YAML `config:` block, and (b) declared in a `config()` call inside each version's SQL file; in each setup one version also overrides an unrelated setting such as its column list (User Story 2).
- **FR-006**: The test MUST perform two builds over exactly the same event-time window (the second reprocesses the same hourly batches into the existing tables) and confirm that partitioning and per-hour row counts are identical after each.
- **FR-007**: The test MUST verify that each version's table contains the expected number of rows per hour after the builds, confirming hourly batches did not overwrite each other.
- **FR-009**: The test MUST run under the local Spark Iceberg test environment (`local_spark_iceberg` profile) on Spark 4.1.4, and MUST NOT require changes to unrelated adapters.
- **FR-010**: If the test reveals that any version is not partitioned by hour, the adapter behavior MUST be corrected so that all versions honour the hourly partition configuration, and the test MUST pass afterward; such a fix MUST include a changelog entry (VP-005).
- **FR-011**: Each declaration style (FR-004, FR-005a, FR-005b) MUST be run twice: once with sequential hourly batches (`concurrent_batches=false`) and once with concurrent hourly batches (`concurrent_batches=true`); every FR-002, FR-006, and FR-007 check applies to both modes.
- **FR-012**: Raising the `local-spark-iceberg` environment's pin to `pyspark==4.1.4` MUST update the unit test that asserts that pin, so the unit suite keeps passing (derived from Clarifications: all Spark runtimes to 4.1.4, and VP-002).
- **FR-013**: The new test MUST be included in the `local-spark-iceberg` environment's `functional-tests` command so it runs with that environment's functional suite (derived from Clarifications: all Spark runtimes to 4.1.4, and VP-003).
- **FR-014**: Every Spark runtime in the dbt-spark module MUST use Spark 4.1.4: the `local-spark-iceberg`, `local-spark-tests`, and `write-order-tests` hatch environments pin `pyspark==4.1.4`; `write-order-tests` and its live test load `iceberg-spark-runtime-4.1_2.13:1.12.0`; the Docker thrift image (`docker/spark.Dockerfile`) and the dagger CI Spark container (`dagger/spark-container/install_spark.sh` and its base image) install Spark 4.1.4 on Java 17 with the Hadoop 3 distribution; and the README documents 4.1.4 (Clarifications: all Spark runtimes to 4.1.4; VP-006).
- **FR-015**: The write-order feature's recorded Spark certification (`specs/spec-design-iceberg-write-order.md`, CON-002 and PLT-001) MUST be updated from Spark 4.0.x to Spark 4.1.4 with Iceberg 1.12.0. The adapter's write-order runtime check MUST accept Spark 4.1.x and MUST reject other versions, including 4.0.x. An explicit `write_order` on any other version raises an error naming the certified 4.1.x line. The write-order live tests MUST pass on that runtime, and this breaking change MUST have a **Breaking Changes** changelog entry (Clarifications: all Spark runtimes to 4.1.4).

### Key Entities

- **Versioned microbatch model**: A single logical model with two or more versions, each materialized as its own table; built incrementally in hourly batches keyed on an event timestamp.
- **Version table**: The physical table produced for one version (e.g., `<model>_v1`, `<model>_v2`).
- **Partition specification**: The set of partition fields recorded on a version table; expected to be exactly one field, the Iceberg hour transform `hours(event_time)`.
- **Hourly batch**: One hour's worth of input rows processed and written as a unit by the microbatch strategy.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: 100% of versions of the test model (at least 2 of 2) are partitioned by the hour of the event timestamp after the initial build.
- **SC-002**: 100% of versions remain partitioned by `hours(event_time)` after the second build over the same window, with zero partition fields added, removed, or changed.
- **SC-003**: For each version, the row count per hour after the builds matches the input data exactly (0 missing or duplicated rows across all hours).

## Assumptions

- "Partition by hour" means the Iceberg hour transform `hours(event_time)` on the event timestamp column; the derived-hour-column pattern is not covered (see OS-003).
- Microbatch on dbt-spark requires the Iceberg file format and a `partition_by` setting; the test uses both, consistent with the existing microbatch tests.
- The target runtime is Apache Spark 4.1.4 with Apache Iceberg. The versioned test runs in the existing local Spark Iceberg session environment, and every other Spark runtime in the module is aligned to 4.1.4 (FR-014); no new connection method is introduced.
- Two versions (`v1`, `v2`) are sufficient to demonstrate the guarantee; additional versions follow the same rule.
- The primary deliverable is the test; adapter code changes are in scope only if the test exposes a defect (FR-010).
- Partition fields are verified by reading the table's own partition metadata (e.g., the Iceberg partitions/metadata view or table description), not by inferring from file layout.
- The test is added alongside the existing microbatch functional tests in the dbt-spark module and follows existing test conventions there.

## Out of Scope and Limitations

- **OS-001**: Building a single selected version and checking that the sibling version's partitioning is unchanged is excluded. It was agent-introduced, and the stated goal is fully verified by building all versions together (Clarifications: drop User Story 3 / FR-008).
- **OS-002**: A permanent negative test that deliberately omits the hourly partition on a version is excluded (formerly SC-004). FR-003 still requires failures to name the version and its actual partition fields. The limitation is that the suite does not prove the partition check itself can fail (Clarifications: no negative test).
- **OS-003**: Models partitioned by a derived hour column (e.g. `date_trunc('hour', event_time)`) are not covered; only the `hours(event_time)` transform is verified. Versioned models using that pattern get no guarantee from this test (Clarifications: hour transform only).
- **OS-004**: Writing a brand-new hour into an already-existing version table is not exercised, because both builds use the same window. A version that loses its partition only when a new hour is appended would go undetected (Clarifications: second build reruns the same window).

## Verified Premises

- **VP-001**: pyspark 4.1.4 is published on PyPI (PyPI release list for `pyspark`), and the local Iceberg profile loads `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0`, which targets the Spark 4.1 line (`tests/functional/fixtures/profiles.py`).
- **VP-002**: The `local-spark-iceberg` environment pins `pyspark==4.1.3` (`hatch.toml`), and `tests/unit/test_local_spark_iceberg.py` asserts that exact pin.
- **VP-003**: The `local-spark-iceberg` `functional-tests` command lists its test files explicitly (`hatch.toml`), and it already runs the existing hourly microbatch test `test_microbatch_session.py`, which uses `partition_by=['hours(event_time)']` with `concurrent_batches=false`.
- **VP-004**: dbt-spark accepts the Iceberg `hours(<column>)` transform in `partition_by` (`validate.sql`), and it reads a table's partition spec from `SHOW CREATE TABLE`, normalizing it to the form `hours(event_time)` (`relation_configs/partitions.py`).
- **VP-005**: Every user-facing change in this repository requires a changelog entry created with `changie new` (`AGENTS.md`).
- **VP-006**: Spark pins before this feature: `local-spark-tests` and `local-spark-iceberg` use `pyspark==4.1.3`, `write-order-tests` uses `pyspark==4.0.3` with `iceberg-spark-runtime-4.0_2.13:1.10.0` (`hatch.toml`, `tests/unit/test_write_order_live.py`), `docker/spark.Dockerfile` uses `SPARK_VERSION=4.1.0` on `eclipse-temurin:8-jre`, and the dagger CI container installs Spark 3.1.3/hadoop3.2 on `eclipse-temurin:8-jre` (`dagger/spark-container/install_spark.sh`, `dagger/run_dbt_spark_tests.py`). Spark 4.x requires Java 17 or later (Apache Spark 4.0 release notes).

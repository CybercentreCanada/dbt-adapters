---

description: "Task list for the versioned microbatch hourly-partition feature"
---

# Tasks: Hourly Partitioning Is Preserved Across All Versions of a Microbatch Model

**Input**: Design documents from `dbt-spark/specs/001-microbatch-versioned-hour-partition/`

**Prerequisites**: [plan.md](plan.md), [spec.md](spec.md), [research.md](research.md), [data-model.md](data-model.md), [contracts/version-partition-assertion.md](contracts/version-partition-assertion.md), [quickstart.md](quickstart.md)

**Tests**: The feature itself is a functional test (FR-001), so test tasks make up the core of each story.

**Organization**: Tasks are grouped by user story. Unless stated otherwise, all paths are relative to `dbt-spark/`, and all commands run from `dbt-spark/`.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: Can run in parallel (different files, no dependencies on incomplete tasks)
- **[Story]**: User story the task belongs to (US1, US2)

---

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Move the local Iceberg environment to Spark 4.1.4 so the new test runs on the target runtime (FR-009, FR-012, research R5).

- [X] T001 In `hatch.toml`, change the `local-spark-iceberg` environment's dependency from `pyspark==4.1.3` to `pyspark==4.1.4`.
- [X] T002 [P] Update the exact-pin assertion in `tests/unit/test_local_spark_iceberg.py` (line ~38) from `"pyspark==4.1.3"` to `"pyspark==4.1.4"` (FR-012).
- [X] T003 Recreate the environment and confirm the runtime:
  - Run `hatch env remove local-spark-iceberg`.
  - Run `hatch run local-spark-iceberg:python -c "import pyspark; print(pyspark.__version__)"` and expect `4.1.4`.
  - Run `hatch run local-spark-iceberg:unit-tests` and expect it to pass.
  - Start the REST catalog from `docker/compose.local-spark-iceberg.yml` (README "Local Spark Iceberg Functional Tests").

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Build the shared test module skeleton: fixtures, helpers, and the assertion contract. Both stories' test classes depend on it.

**⚠️ CRITICAL**: No user story test class can be written until this phase is complete.

- [X] T004 Create `tests/functional/adapter/incremental_strategies/test_microbatch_versioned_hourly.py` with the shared SQL fixtures:
  - `_input_model_sql`: the 5 rows defined in data-model.md "Input Rows", reused from `test_microbatch_session.py`.
  - The `v1` and `v2` version SQL bodies. `v2` adds the column defined in data-model.md `Versioned Model.v2 override`.
  - Use the model name from data-model.md `Versioned Model.name`.
- [X] T005 In the same file, add helper `_partition_fields(project, relation)`:
  - Run `SHOW CREATE TABLE {relation}` through `project.adapter.execute(..., fetch=True)`.
  - Parse the result with `PartitionProcessor.from_show_create_table` from `dbt/adapters/spark/relation_configs/partitions.py` (research R1).
  - Return the list of normalized partition fields (data-model.md `Version Table.partition fields`).
- [X] T006 In the same file, add helper `_hourly_counts(project, relation)`. It runs `select hour(event_time), count(*) from {relation} group by 1` and returns a `{hour: count}` dict (data-model.md `Version Table.per-hour counts`).
- [X] T007 In the same file, add the base class `BaseMicrobatchVersionedHourly`. It provides:
  - an abstract `models` fixture plus `style` and `mode` class attributes;
  - `_build()`, which calls `run_dbt` with the fixed window from data-model.md "Hourly Batch";
  - `_assert_version(project, results, version, phase)`, which implements every check in [contracts/version-partition-assertion.md](contracts/version-partition-assertion.md), in order, using the contract's failure-message format (FR-002, FR-003, FR-007);
  - `test_all_versions_partitioned_by_hour(self, project)`, which builds twice and asserts for v1 and v2 after each build (FR-006).

  Each version relation resolves via `relation_from_name(project.adapter, f"{name}_v{n}")` (data-model.md `Version Table.relation`, research R2).
- [X] T008 Add the new module to the `local-spark-iceberg` `functional-tests` command in `hatch.toml` (FR-013).

**Checkpoint**: The module imports cleanly. Running `hatch run local-spark-iceberg:functional-tests -k MicrobatchVersionedHourly --collect-only` collects 0 tests, because the base class isn't prefixed with `Test`.

---

## Phase 3: User Story 1 - Every version of a versioned hourly microbatch model is partitioned by hour (Priority: P1) 🎯 MVP

**Goal**: With the partition declared once at model level and inherited by both versions, both version tables keep `hours(event_time)` partitioning and exact per-hour counts across two builds. This must hold in both batch modes on Spark 4.1.4, and every Spark runtime in the module must be aligned to 4.1.4.

**Independent Test**:
- `hatch run local-spark-iceberg:functional-tests -k "ModelYaml"` passes both classes (scenarios 1.1–1.5 and 1.7).
- The quickstart §2 commands report Spark 4.1.4 and pass (scenario 1.6).

### Tests for User Story 1

- [X] T009 [US1] In `tests/functional/adapter/incremental_strategies/test_microbatch_versioned_hourly.py`, add a `_schema_yml_model_level(concurrent)` builder (research R2, Style A). The model-level `config:` sets these keys from data-model.md: `Versioned Model.materialized / strategy`, `Versioned Model.event_time / batch_size / begin`, `Versioned Model.partition_by`, `Versioned Model.file_format` and `Versioned Model.concurrent_batches`. Under `versions:`, declare the versions from data-model.md `Versioned Model.versions`, each with `columns: [{include: all}]`. Neither version may repeat the partition config.
- [X] T010 [US1] In the same file, add `TestMicrobatchVersionedHourlyModelYamlSequential` and `TestMicrobatchVersionedHourlyModelYamlConcurrent`, which subclass the base class with `style="model_yaml"` (data-model.md `Versioned Model.declaration style`) and `mode` `sequential`/`concurrent`. Each `models` fixture depends on `local_session_profile` (research R3) and sets data-model.md `Versioned Model.concurrent_batches` to `false`/`true` respectively (FR-004, FR-011).
- [X] T011 [US1] Run `hatch run local-spark-iceberg:functional-tests -k "MicrobatchVersionedHourlyModelYaml"` and record the result.
  - If both classes pass, skip T012–T014.
  - If either fails, continue with T012.

### Adapter fix for User Story 1 (conditional — only if T011 fails, FR-010)

- [X] T012 [US1] Diagnose the failure using research R9: — SKIPPED: all six variants passed on first run; no adapter defect found.
  1. Inspect `target/manifest.json` and confirm that `config.partition_by` is resolved for both version nodes.
  2. Inspect the compiled `create table … partitioned by` DDL under `target/run/` for each version.
  3. Trace `src/dbt/include/spark/macros/materializations/incremental/incremental.sql` (batch 0 create, later batches insert overwrite).
- [X] T013 [US1] Fix the defect at its source, which is one of: — SKIPPED: all six variants passed on first run; no adapter defect found.
  - `src/dbt/include/spark/macros/materializations/incremental/incremental.sql`;
  - `src/dbt/include/spark/macros/materializations/incremental/validate.sql`;
  - `src/dbt/include/spark/macros/adapters.sql`;
  - `src/dbt/adapters/spark/impl.py`.

  Add a unit test for the fix in the matching file under `tests/unit/` if it is Python logic. Re-run T011 until both classes pass.
- [X] T014 [US1] Create a **Fixes** changelog entry with `changie new` (`.changes/unreleased/Fixes-*.yaml`) describing the corrected versioned-microbatch partition behavior (FR-010, VP-005). — SKIPPED: all six variants passed on first run; no adapter defect found.

### Spark 4.1.4 alignment for User Story 1 (scenario 1.6, FR-014, FR-015)

- [X] T015 [P] [US1] In `hatch.toml`, set `pyspark==4.1.4` in `[envs.local-spark-tests]` (replacing `pyspark==4.1.3`; it is a separate detached environment) and in the `write-order-tests` environment (replacing `pyspark==4.0.3`).
- [X] T016 [P] [US1] Move the write-order runtime gate from Spark 4.0.x to 4.1.x (research R8):
  - In `src/dbt/adapters/spark/relation_configs/write_order.py`, change the regex in `WriteOrderManager.supported` from `^4\.0\.` to `^4\.1\.`, and change the error text to `write_order requires certified Spark 4.1.x; found {version}`.
  - In `tests/unit/test_write_order.py`:
    - Change the supported-version fixtures from `"4.0.3"` to `"4.1.4"`.
    - Change the unsupported parametrize list to `["3.5.6", "4.0.3", "4.2.0", "5.0.0"]`.
    - Change the match text to `"certified Spark 4.1.x"`.
- [X] T017 [P] [US1] Update `tests/unit/test_write_order_live.py`:
  - Change the module docstring to "Spark 4.1".
  - Change `spark.jars.packages` to `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0`.
  - Change the session check to `session.version.startswith("4.1.")`, with the failure message "Write-order certification requires Spark 4.1.x".
- [X] T018 [P] [US1] In `docker/spark.Dockerfile`, set `ARG OPENJDK_VERSION=17` and `ARG SPARK_VERSION=4.1.4`, and keep `HADOOP_VERSION=3` (research R5, R6).
- [X] T019 [P] [US1] In `dagger/spark-container/install_spark.sh`, set `SPARK_VERSION=4.1.4` and `HADOOP_VERSION=3`. Check that the extracted directory name `spark-4.1.4-bin-hadoop3` matches every path the script uses afterward (research R5).
- [X] T020 [P] [US1] In `dagger/run_dbt_spark_tests.py` (around lines 113–131), change the Spark container base image from `eclipse-temurin:8-jre` to `eclipse-temurin:17-jre` (research R6).
- [X] T021 [P] [US1] In both `docker/spark-defaults.conf` and `dagger/spark-container/spark-defaults.conf`, replace `org.apache.hudi:hudi-spark3-bundle_2.12:0.10.0` with `org.apache.hudi:hudi-spark4.1-bundle_2.13:1.2.1`. Add `spark.kryo.registrator org.apache.spark.HoodieSparkKryoRegistrar` if container startup requires it (research R7).
- [X] T022 [P] [US1] Update `README.md`:
  - Change every Spark 4.1.3 mention to 4.1.4: lines ~152, ~163, ~380 (also update the docs URL), ~553, and ~575.
  - Change the write-order section to Spark 4.1.x and Iceberg runtime `iceberg-spark-runtime-4.1_2.13:1.12.0`: lines ~635, ~713, and ~775–776, replacing the 4.0.3/1.10.0 baseline.
- [X] T023 [P] [US1] In `specs/spec-design-iceberg-write-order.md`, update CON-002 (line ~145) and PLT-001 (line ~392) to certify Spark 4.1.4 with Iceberg 1.12.0 (`iceberg-spark-runtime-4.1_2.13:1.12.0`). Also update any other 4.0.x certification text in that file (FR-015).
- [X] T024 [US1] Create two changelog entries with `changie new`:
  - **Breaking Changes**: write-order is now certified on Spark 4.1.x only, and Spark 4.0.x is rejected.
  - **Under the Hood**: all test and CI Spark runtimes move to 4.1.4 on Java 17, with the Hudi bundle updated.
- [X] T025 [US1] Validate the runtimes with the quickstart §2 commands: — Partially validated: local-spark-tests 11/11 and write-order-tests 81/81 on 4.1.4; Docker image reports 4.1.4 and the thrift server + Hudi 1.2.1 insert work; the dagger run is blocked by host TLS interception on https downloads (environmental).
  - `hatch env remove local-spark-tests && hatch run local-spark-tests:test`
  - `hatch env remove write-order-tests && hatch run write-order-tests:test`
  - `hatch run write-order-tests:unit-tests`
  - `docker build -f docker/spark.Dockerfile docker/ -t dbt-spark-thrift:4.1.4`, then `spark-submit --version` in the image, expecting 4.1.4
  - `hatch run integration-tests`, then confirm in the dagger output that the Spark container reports version 4.1.4. If it doesn't, add a `spark-submit --version` step after installation in `dagger/run_dbt_spark_tests.py` and re-run.

  Fix any failure in the file it points to. If write-order live tests fail on 4.1.4, stop and report it as a blocker (research R8).

**Checkpoint**: User Story 1 is complete. Both model-level classes pass on Spark 4.1.4, and every runtime reports 4.1.4.

---

## Phase 4: User Story 2 - Hourly partitioning holds when each version declares its own configuration (Priority: P2)

**Goal**: Both version tables are partitioned by `hours(event_time)` when the partition and microbatch settings are declared per version, either in version-level YAML `config:` or in each version file's SQL `config()`. This must hold in both batch modes (scenarios 2.1–2.2).

**Independent Test**: `hatch run local-spark-iceberg:functional-tests -k "VersionYaml or SqlConfig"` passes all 4 classes.

### Tests for User Story 2

- [X] T026 [US2] In `tests/functional/adapter/incremental_strategies/test_microbatch_versioned_hourly.py`, add a `_schema_yml_version_level(concurrent)` builder (research R2, Style B). Each `versions[].config:` block repeats the full key set: data-model.md `Versioned Model.materialized / strategy`, `Versioned Model.event_time / batch_size / begin`, `Versioned Model.partition_by`, `Versioned Model.file_format` and `Versioned Model.concurrent_batches`. The model level has no `config:` partition. `v2` also applies data-model.md `Versioned Model.v2 override` (its SQL body adds the column and its YAML lists it).
- [X] T027 [US2] In the same file, add the Style C pieces (research R2):
  - a `_version_sql_with_config(version, concurrent)` builder whose SQL body begins with a `config()` call setting the same data-model.md `Versioned Model` keys as T026. The `v2` body applies data-model.md `Versioned Model.v2 override`;
  - a minimal `_schema_yml_versions_only` that declares only `versions` and `latest_version`.
- [X] T028 [US2] Add these classes to the same file, each subclassing the base class (FR-005, FR-011):
  - `TestMicrobatchVersionedHourlyVersionYamlSequential` and `…VersionYamlConcurrent` (`style="version_yaml"`);
  - `TestMicrobatchVersionedHourlySqlConfigSequential` and `…SqlConfigConcurrent` (`style="sql_config"`).

  `style` values come from data-model.md `Versioned Model.declaration style`. Each `models` fixture depends on `local_session_profile`.
- [X] T029 [US2] Run `hatch run local-spark-iceberg:functional-tests -k "MicrobatchVersionedHourlyVersionYaml or MicrobatchVersionedHourlySqlConfig"`. If any class fails, apply the conditional fix process T012–T014 to the failing style, then re-run until all 4 pass.

**Checkpoint**: All 6 setups (3 styles × 2 modes) pass, satisfying SC-001 to SC-003.

---

## Phase 5: Polish & Cross-Cutting Concerns

- [X] T030 Run `hatch run code-quality` and fix all Black, Flake8, and MyPy findings in the changed files.
- [X] T031 Run the full suites: `hatch run unit-tests`, `hatch run local-spark-iceberg:unit-tests`, and `hatch run local-spark-iceberg:functional-tests` without `-k`. Confirm no regressions (quickstart §1).
- [X] T032 Confirm that `.changes/unreleased/` contains the entries from T024 (and T014 if a fix was needed), and that no `test.env` or credentials are staged (`git status`).
- [X] T033 [P] In this feature's spec, set `specs/001-microbatch-versioned-hour-partition/spec.md` **Status** to reflect the outcome. Record whether an adapter fix was needed.

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)** has no dependencies.
- **Foundational (Phase 2)** depends on Setup (T003's environment is needed for the checkpoint).
- **US1 (Phase 3)** depends on Foundational.
  - T015–T024 (runtime alignment) depend only on Phase 1 and can start in parallel with T009–T014.
  - T025 depends on T015–T023.
- **US2 (Phase 4)** depends on Foundational. It does not depend on US1, but if a shared adapter fix comes from T013 it benefits from it.
- **Polish (Phase 5)** depends on all stories.

### User Story Dependencies

- **US1 (P1)** is independent after Phase 2.
- **US2 (P2)** is independent after Phase 2 and can be tested on its own with `-k "VersionYaml or SqlConfig"`.

### Within Each User Story

- Fixture builders come before test classes, then the run, then the conditional fix, then the changelog.
- T009→T010→T011, then conditionally T012→T013→T014.
- T026/T027 → T028 → T029.

### Parallel Opportunities

- T002 runs in parallel with T001 (different files).
- T015–T023 can all run in parallel (each edits a different file), alongside T009–T011.
- T026 and T027 edit the same file, so write them in sequence.
- US1 and US2 test classes can be developed in parallel by different people after Phase 2, but they share one test module, so merges need care.

---

## Parallel Example: User Story 1

```text
# After Phase 2, launch the runtime-alignment edits together:
T016 write_order.py + tests/unit/test_write_order.py
T017 tests/unit/test_write_order_live.py
T018 docker/spark.Dockerfile
T019 dagger/spark-container/install_spark.sh
T020 dagger/run_dbt_spark_tests.py
T021 docker/ + dagger/ spark-defaults.conf
T022 README.md
T023 specs/spec-design-iceberg-write-order.md
# Meanwhile: T009 → T010 → T011 in test_microbatch_versioned_hourly.py
```

## Parallel Example: User Story 2

```text
T026 version-level YAML builder
T027 SQL config() builder      (same file: write sequentially, review together)
→ T028 four test classes → T029 run
```

---

## Implementation Strategy

### MVP First (User Story 1 Only)

1. Phase 1 (Spark 4.1.4 local Iceberg environment), then Phase 2 (test skeleton).
2. T009–T011: model-level classes. This answers the core question: do both versions get `hours(event_time)`?
3. If the classes fail, fix the adapter (T012–T014).
4. **Stop and validate**: the MVP is the model-level test passing on Spark 4.1.4.
5. Finish US1 with runtime alignment (T015–T025).

### Incremental Delivery

1. Setup + Foundational + US1 tests: MVP.
2. US1 runtime alignment: all runtimes on 4.1.4.
3. US2: the remaining declaration styles.
4. Polish.

---

## Notes

- [P] = different files, no dependency on incomplete tasks.
- Conditional tasks (T012–T014) are skipped if the tests pass first time. Record that outcome in T033.
- Never change the second build's window (OS-004). Never add a negative test (OS-002).

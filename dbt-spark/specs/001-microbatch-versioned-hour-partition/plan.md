# Implementation Plan: Hourly Partitioning Is Preserved Across All Versions of a Microbatch Model

**Branch**: `001-microbatch-versioned-hour-partition` | **Date**: 2026-11-26 | **Spec**: [spec.md](spec.md)

**Input**: Feature specification from `dbt-spark/specs/001-microbatch-versioned-hour-partition/spec.md`

## Summary

Add a functional test, run under the `local_spark_iceberg` profile, that builds a microbatch model with two versions (`v1`, `v2`). The model uses hourly batches and `partition_by=['hours(event_time)']`. Each version's Iceberg table must have exactly one partition field, `hours(event_time)`, and exact per-hour row counts after two builds over the same event-time window. The test covers 3 declaration styles × 2 batch modes:

- **Styles:** model-level YAML, version-level YAML `config:`, and SQL `config()` in each version file.
- **Batch modes:** sequential and concurrent.

If any version loses its hourly partition, fix the adapter (FR-010).

Separately, align every Spark runtime in the module to Spark 4.1.4 on Java 17 (FR-014/FR-015). That covers:

- the three hatch environments;
- the write-order Iceberg runtime, its live test, and its version gate in `write_order.py`;
- the Docker thrift image and the dagger CI container, including their Hudi bundle;
- the README and the write-order design spec.

## Technical Context

**Language/Version**: Python 3.10+ (local environment: 3.12.3); Jinja SQL macros; Java 17 for Spark 4.x

**Primary Dependencies**: dbt-core 1.14.0a1 (latest, installed via `hatch run setup`), dbt-adapters, dbt-tests-adapter, pyspark 4.1.4, `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0`, Iceberg REST catalog fixture (`docker/compose.local-spark-iceberg.yml`), `org.apache.hudi:hudi-spark4.1-bundle_2.13:1.2.1` (thrift/dagger containers only)

**Storage**: Iceberg tables in the local REST catalog (`iceberg` database) used by `local_spark_iceberg`

**Testing**: pytest through hatch with dbt-tests-adapter fixtures (`project`, `run_dbt`); the new test is gated by `local_session_profile` (see [research.md](research.md) R3)

**Target Platform**: Linux, in-process Spark session (`method: session`); containers based on Debian with Java 17

**Project Type**: Library (dbt adapter plugin) — test suite + build/runtime configuration, with a conditional adapter fix

**Performance Goals**: N/A (SC-005 dropped; no duration target)

**Constraints**:

- Spark 4.x requires Java 17.
- The Iceberg runtime artifact must match the Spark minor version (4.1) and Scala 2.13.
- The second build must use exactly the same window (OS-004).
- Must not change unrelated adapters (FR-009).

**Scale/Scope**: 1 new test module (6 project setups × 2 versions × 2 builds), ~11 configuration and documentation files, 1 adapter gate (`write_order.py`), and possibly the incremental and microbatch macros

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

`dbt-spark/.specify/memory/constitution.md` is still an unfilled template, so it defines no principles to gate on. The plan instead follows the repository rules in `AGENTS.md` and `.github/copilot-instructions.md`:

| Gate | Status |
|------|--------|
| Spec Kit artifacts live under `dbt-spark/` | PASS — `dbt-spark/specs/001-…` |
| Tests inherit dbt-tests-adapter fixtures / existing patterns | PASS — reuses `test_microbatch_session.py` pattern |
| `hatch run code-quality` passes before submission | Planned (tasks) |
| `changie new` entry for user-facing changes | PASS: planned entries:<ul><li>**Breaking Changes**: the write-order gate moves from 4.0.x to 4.1.x.</li><li>**Under the Hood**: the Spark 4.1.4 test runtime.</li><li>**Fixes**: the conditional adapter fix.</li></ul> |
| No credentials committed | PASS — local catalog only |
| Only dbt-spark modified | PASS |

Post-design re-check (after Phase 1): **PASS**. No new violations; Complexity Tracking is empty.

## Project Structure

### Documentation (this feature)

```text
dbt-spark/specs/001-microbatch-versioned-hour-partition/
├── plan.md              # This file
├── research.md          # Phase 0
├── data-model.md        # Phase 1
├── quickstart.md        # Phase 1
├── contracts/
│   └── version-partition-assertion.md   # Phase 1: test assertion/failure contract
├── checklists/requirements.md
└── tasks.md             # Phase 2 (/speckit-tasks, not created here)
```

### Source Code (dbt-spark/)

```text
tests/functional/adapter/incremental_strategies/
└── test_microbatch_versioned_hourly.py   # NEW: 6 test classes (3 styles × 2 modes)

hatch.toml                                 # pyspark==4.1.4 in local-spark-tests,
                                           # local-spark-iceberg, write-order-tests;
                                           # add new test to local-spark-iceberg functional-tests
tests/unit/test_local_spark_iceberg.py     # pin assertion 4.1.3 → 4.1.4
tests/unit/test_write_order.py             # supported/unsupported version fixtures → 4.1.x
tests/unit/test_write_order_live.py        # runtime-4.1_2.13:1.12.0; session gate 4.1.x
src/dbt/adapters/spark/relation_configs/write_order.py   # gate ^4\.0\. → ^4\.1\.
docker/spark.Dockerfile                    # Java 17, Spark 4.1.4, hadoop3
docker/spark-defaults.conf                 # Hudi bundle → hudi-spark4.1-bundle_2.13:1.2.1
dagger/spark-container/install_spark.sh   # Spark 4.1.4, hadoop3
dagger/spark-container/spark-defaults.conf # Hudi bundle → hudi-spark4.1-bundle_2.13:1.2.1
dagger/run_dbt_spark_tests.py              # base image eclipse-temurin:17-jre
README.md                                  # 4.1.3 / 4.0.x / 4.0.3 mentions → 4.1.4
specs/spec-design-iceberg-write-order.md   # CON-002, PLT-001 → Spark 4.1.4 + Iceberg 1.12.0
.changes/unreleased/*.yaml                 # changie entries

# Only if the new test fails (FR-010):
src/dbt/include/spark/macros/materializations/incremental/incremental.sql
src/dbt/include/spark/macros/materializations/incremental/validate.sql
src/dbt/include/spark/macros/adapters.sql  # create table … partitioned by
src/dbt/adapters/spark/impl.py
```

**Structure Decision**: This is a single library project. All changes are in the `dbt-spark/` package: new tests in `tests/functional/adapter/incremental_strategies/`, plus runtime and config files.

## Complexity Tracking

No constitution violations to justify.

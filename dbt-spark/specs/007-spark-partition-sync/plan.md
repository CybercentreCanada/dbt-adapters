# Implementation Plan: Spark Partition Sync Check

**Branch**: `007-spark-partition-sync` | **Date**: 2026-11-30 | **Spec**: [spec.md](spec.md)

## Summary

Validate the existing opt-in `check_partition_sync` behavior flag and preserve
its observational contract: read existing Iceberg table DDL, normalize configured
and existing ordered partition expressions through the shared parser, then warn
or raise on drift without altering the table. Preserve incremental and streaming
call-site guards and fix streaming to pass the raw format value.

## Technical Context

**Language/Version**: Python 3.11+ for dbt-spark adapter code; SQL/Jinja for macros

**Primary Dependencies**: dbt behavior flags, Spark partition parser, SQLGlot
Spark dialect, Agate metadata results

**Storage**: Existing Iceberg table DDL retrieved at validation time

**Testing**: Existing pytest unit and local Spark functional suites

**Target Platform**: dbt-spark SQL, session, incremental, and streaming execution

**Project Type**: Python library adapter with Jinja materialization macros

**Performance Goals**: Disabled and non-Iceberg checks perform zero metadata
reads; eligible checks fetch table DDL once

**Constraints**: Preserve existing public interfaces and target guards; do not
evolve or repair partition specifications; do not infer Iceberg from a missing
raw format; do not stop active streaming queries on drift

**Scale/Scope**: One adapter method, incremental and streaming call sites,
shared partition normalization, unit and functional coverage

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

The module constitution is a placeholder and imposes no additional enforceable
principles. Repository guidance applies:

- Keep changes focused and preserve existing behavior.
- Use focused pytest coverage for changed behavior.
- Do not expose credentials or require production systems.
- Preserve existing macro guard and microbatch metadata-claim patterns.
- Run targeted unit tests and code quality checks for affected modules.

No unresolved constitution violations are identified.

### Post-design re-evaluation

Phase 1 design remains within the existing adapter and macro surfaces, introduces
no new service or persistence model, and keeps all user-visible behavior defined
by the specification. The explicit exclusions prevent scope creep into
partition evolution, default-format inference, or active-query lifecycle changes.
No constitution or repository-guidance violations are identified.

## Project Structure

### Documentation

```text
specs/007-spark-partition-sync/
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── contracts/
│   └── check-partition-sync.md
└── spec.md
```

### Source and tests

```text
src/dbt/adapters/spark/
├── impl.py
└── relation_configs/partitions.py

src/dbt/include/spark/macros/materializations/
├── incremental/incremental.sql
└── streaming.sql

tests/unit/
├── test_partition_sync.py
├── test_session_correctness.py
├── test_microbatch_macros.py
└── test_streaming_materialization.py

tests/functional/adapter/test_metadata_session.py
```

**Structure Decision**: Modify only existing dbt-spark adapter, macro, unit-test,
and functional-test locations. No new package or service is required.

## Complexity Tracking

No constitution-check violations require justification.

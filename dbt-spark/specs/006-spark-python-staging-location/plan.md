# Implementation Plan: Spark Python Incremental Staging Location

**Branch**: `006-spark-python-staging-location` | **Date**: 2026-11-27 | **Spec**: [spec.md](./spec.md)

**Input**: Feature specification from `specs/006-spark-python-staging-location/spec.md`

## Summary

Ensure physical Python incremental staging writes use a storage location derived from the final staging relation, distinct from the permanent model location. Preserve alias-based permanent writes, SQL and temporary-view behavior, staging cleanup, and existing lifecycle paths. The shared Python writer and location macro already handle relation-based paths; the incremental path must supply the staging relation for physical staging writes and the permanent target for permanent writes. If the resolved staging identifier equals the target identifier, fail before staging creation rather than risk a path collision.

## Technical Context

**Language/Version**: Python 3.10+ and Jinja macros

**Primary Dependencies**: dbt-spark, dbt-adapters, Apache Spark or Databricks; Iceberg catalog behavior is relevant to the physical-location integration test.

**Storage**: Catalog-managed table storage under a configured `location_root`; Iceberg location properties must be honored.

**Testing**: pytest via Hatch; focused macro unit tests and the local Spark Iceberg functional test, including an override of `spark_resolve_incremental_tmp_relation` to verify the final relation is used and routed correctly.

**Target Platform**: dbt-spark-compatible Spark or Databricks runtimes; local Spark 4.1.4 with Iceberg is available for focused integration coverage.

**Project Type**: Python database adapter package with Jinja materialization and writer macros.

**Performance Goals**: Location selection adds no Spark queries or writes; verify the change only alters relation-based location selection and does not add query/write calls.

**Constraints**: Keep changes within dbt-spark; do not alter permanent Python paths, SQL models, temporary-view staging, new-target/full-refresh behavior, or existing cleanup. Use the final staging identifier, including microbatch suffixes and supported custom relation changes. Reject a resolved physical staging identifier equal to the permanent target identifier before creating staging.

**Scale/Scope**: Shared Python write-location selection and existing-target physical Python staging; cover default staging, microbatch naming, permanent-write compatibility, temporary-view compatibility, and cleanup.

## Constitution Check

The project constitution file exists but contains only unfilled template placeholders; it establishes no effective project-specific principles or gates. Apply the repository's existing adapter constraints and test conventions.

**Pre-research gate**: PASS — no applicable constitution rules or unexplained scope expansion.

## Project Structure

### Documentation (this feature)

```text
specs/006-spark-python-staging-location/
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── checklists/requirements.md
└── spec.md
```

No `contracts/` artifacts are required: this is an internal adapter behavior change and adds no public external interface.

### Source Code (repository root)

```text
dbt-spark/
├── src/dbt/include/spark/macros/
│   ├── adapters.sql
│   └── materializations/
│       ├── incremental/incremental.sql
│       └── table.sql
└── tests/
    ├── unit/test_macros.py
    └── functional/adapter/test_python_incremental_staging_location.py
```

**Structure Decision**: Keep changes in the existing dbt-spark location macro, incremental materialization, and shared Python writer only as needed; add or adjust focused tests in the existing macro unit and staging-location functional tests. No new runtime package or public contract is needed.

The incremental materialization resolves the provisional staging relation through `spark_resolve_incremental_tmp_relation` before writing it and dispatches to the incremental strategy afterward. Because location selection occurs at this shared write boundary, a strategy matrix is not required for this location-only change; the functional test covers the shared path end-to-end, while unit tests cover final relation identifiers. The custom resolver test must exercise the hook itself, not only pass a fabricated identifier to the location macro.

## Complexity Tracking

No constitution violations or additional project complexity identified.

## Phase 0: Research

Research decisions and alternatives are recorded in [research.md](./research.md). There are no unresolved technical clarifications.

## Phase 1: Design

The relevant relation entities, invariants, and lifecycle are documented in [data-model.md](./data-model.md). End-to-end validation steps are in [quickstart.md](./quickstart.md). Coverage includes the custom resolver flow and rejection of an identifier collision before staging creation.

**Post-design constitution gate**: PASS — the design stays within dbt-spark and follows existing macro and test structure; no additional dependencies or public interfaces are introduced.

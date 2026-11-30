# Implementation Plan: Spark V2 Relation Listing

**Branch**: `010-spark-v2-relation-listing` | **Date**: 2026-11-30 | **Spec**: [spec.md](./spec.md)

**Input**: Feature specification from `/specs/010-spark-v2-relation-listing/spec.md`

## Summary

Preserve and verify the existing `use_v2_relation_listing` dispatch contract. Outside table-only mode, the implementation must continue to prefer regular V2 listing by default, allow eligible fast Iceberg listing to take precedence, fall back narrowly to V1 for recognized unsupported-operation errors, and provide V1-first fallback to regular V2 only for the specific unsupported-v2-tables message. Table-only mode retains its separate describe path unless eligible fast listing is selected.

The implementation should remain localized to Spark relation listing: verify behavior flags and dispatch, tighten or complete focused unit coverage, preserve missing-object and disappeared-relation handling, and document the internal listing contract.

## Technical Context

<!--
  ACTION REQUIRED: Replace the content in this section with the technical details
  for the project. The structure here is presented in advisory capacity to guide
  the iteration process.
-->

**Language/Version**: Python 3.10 or newer

**Primary Dependencies**: dbt-adapters, dbt-core, agate, Spark SQL drivers, and optional PySpark session support

**Storage**: N/A; listing state is supplied by the Spark catalog and the adapter's session/catalog cache

**Testing**: pytest with mocked adapter unit tests and opt-in local Spark Iceberg functional tests

**Target Platform**: dbt-spark adapter across Spark and Databricks-compatible SQL execution modes

**Project Type**: Python adapter library with Spark SQL macros and unit/functional tests

**Performance Goals**: Eligible fast listing must avoid per-relation DESCRIBE operations; no constant-query target is specified for regular V2 listing

**Constraints**: No broad exception handling; only established compatibility and missing-object messages may trigger empty results or fallback; relation identity and quoting policies must remain intact

**Scale/Scope**: Changes limited to `dbt-spark/src/dbt/adapters/spark/impl.py`, directly related unit tests, and this feature's documentation artifacts

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

The checked-in constitution is an unresolved template and defines no enforceable project principles. The repository development guide supplies the applicable gates: targeted unit tests, code quality, changelog for user-facing behavior, and integration validation for SQL or connection changes.

- PASS: Feature scope is limited to existing relation listing behavior and direct tests.
- PASS: Public adapter interfaces remain unchanged.
- PASS: Existing behavior is grounded in implementation and unit tests.
- PASS: Any code change must preserve missing-object and permission failure behavior.

## Project Structure

### Documentation (this feature)

```text
specs/010-spark-v2-relation-listing/
├── plan.md              # This file (/speckit-plan command output)
├── research.md          # Phase 0 output (/speckit-plan command)
├── data-model.md        # Phase 1 output (/speckit-plan command)
├── quickstart.md        # Phase 1 output (/speckit-plan command)
├── contracts/           # Phase 1 output (/speckit-plan command)
└── tasks.md             # Phase 2 output (/speckit-tasks command - NOT created here)
```

### Source Code (repository root)

```text
src/dbt/adapters/spark/
├── impl.py              # behavior flag, dispatch, fallbacks, relation construction
└── relation.py          # relation rendering and quote/include policies

tests/unit/
├── test_adapter.py
└── test_session_correctness.py

tests/functional/adapter/
└── test_iceberg_listing.py
```

**Structure Decision**: Modify only the existing dbt-spark package and directly related unit/functional tests. No new service, storage, API, or module structure is required.

## Complexity Tracking

No constitution or architecture violations are introduced by this feature. No complexity exceptions are required.

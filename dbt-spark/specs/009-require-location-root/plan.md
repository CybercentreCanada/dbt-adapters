# Implementation Plan: Require Explicit Spark Storage Locations

**Branch**: `009-require-location-root` | **Date**: 2026-11-30 | **Spec**: [spec.md](./spec.md)

**Input**: Feature specification from `specs/009-require-location-root/spec.md`

## Summary

Require `location_root` by default whenever dbt-spark renders a persistent table location, while allowing projects to opt into provider-managed placement by disabling `require_location_root`. Preserve configured permanent and physical-staging derivation, format-specific writer output, and helper-bypass behavior. The runtime implementation already follows this model; implementation work should validate and close any test/documentation gaps rather than introduce a second enforcement mechanism.

## Technical Context

**Language/Version**: Python 3.10+ and Jinja macros

**Primary Dependencies**: dbt-spark, dbt-adapters, dbt-core behavior-flag support, Apache Spark or Databricks

**Storage**: Explicit provider/catalog locations derived from `location_root`; provider-managed placement remains supported when the flag is disabled

**Testing**: pytest through Hatch, with focused macro-rendering unit tests and existing local Spark Iceberg functional coverage

**Target Platform**: dbt-spark-supported Spark and Databricks runtimes

**Project Type**: Python database adapter package with Jinja materialization macros

**Performance Goals**: Enforcement and location derivation perform no storage probes or additional Spark operations

**Constraints**: Keep behavior inside dbt-spark; enforce only when a location helper renders; do not add parse-time validation, path normalization, URI validation, authorization checks, writability checks, relocation, or migration

**Scale/Scope**: Flag registration, shared SQL and Python location helpers, and their table, seed, incremental, write-order, physical-staging, and streaming callers

## Constitution Check

The module constitution contains unfilled placeholders and defines no enforceable project-specific gates. Repository instructions require module-local work, focused tests, code-quality validation, preservation of downstream behavior, and no credential-bearing test data.

**Pre-research gate**: PASS — the design is module-local, uses existing infrastructure, and introduces no dependency or public-surface expansion beyond the already registered project flag.

## Project Structure

### Documentation (this feature)

```text
specs/009-require-location-root/
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── contracts/
│   └── location-contract.md
├── checklists/requirements.md
└── spec.md
```

### Source Code (repository root)

```text
dbt-spark/
├── src/dbt/
│   ├── adapters/spark/impl.py
│   └── include/spark/macros/
│       ├── adapters.sql
│       ├── materializations/
│       │   ├── seed.sql
│       │   ├── streaming.sql
│       │   └── table.sql
│       └── relations/write_order.sql
└── tests/
    ├── unit/
    │   ├── test_macros.py
    │   ├── test_streaming_materialization.py
    │   └── test_write_order_parse.py
    └── functional/adapter/
        └── test_python_incremental_staging_location.py
```

**Structure Decision**: Retain the registered behavior flag in the adapter implementation and the shared location policy in the two existing macros. Extend existing tests to cover the full matrix; do not add parallel validators to individual materializations. A contract artifact documents the user-visible flag and macro outputs because this is a project configuration and compilation behavior exposed to adapter users.

## Complexity Tracking

No constitution violations or additional project complexity identified.

## Phase 0: Research

Research decisions, verified call sites, and alternatives are recorded in [research.md](./research.md). No unresolved technical clarifications remain.

## Phase 1: Design

The entities and invariants are documented in [data-model.md](./data-model.md). The externally observable configuration and rendering behavior is defined in [contracts/location-contract.md](./contracts/location-contract.md). Runnable validation steps are in [quickstart.md](./quickstart.md).

**Post-design constitution gate**: PASS — the design keeps one shared policy boundary, reuses existing tests and dependencies, preserves existing managed-placement opt-out behavior, and adds no unsupported authorization or storage guarantees.

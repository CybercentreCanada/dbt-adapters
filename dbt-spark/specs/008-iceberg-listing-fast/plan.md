# Implementation Plan: Iceberg Listing Fast Mode

**Branch**: `008-iceberg-listing-fast` | **Date**: 2026-11-27 | **Spec**: [spec.md](./spec.md)

**Input**: Feature specification from `/specs/008-iceberg-listing-fast/spec.md`

## Summary

Verify and, where coverage exposes defects, complete the existing Spark adapter optimization that lists persistent relations in confirmed `org.apache.iceberg.spark.SparkCatalog` session catalogs with `SHOW TABLES` and `SHOW VIEWS`, while preserving regular listing for disabled, unknown, mixed, custom, and remote cases.

The implementation must maintain exact catalog-class eligibility, session/catalog cache isolation, constant namespace query counts, persistent view deduplication, on-demand column metadata, and visible error behavior.

## Technical Context

**Language/Version**: Python 3.10-3.13

**Primary Dependencies**: dbt adapters/core, PySpark optional session support, Py4J, Spark SQL

**Storage**: Spark catalog metadata; no separate persistence

**Testing**: pytest, unittest mocks, concurrent cache tests, and opt-in live Spark functional tests

**Target Platform**: dbt-spark adapter across HTTP, Thrift, ODBC, and local Spark session connections

**Project Type**: Python adapter library

**Performance Goals**: Exactly two namespace listing queries for eligible fast-listing calls, regardless of relation count

**Constraints**: Fast listing is limited to confirmed local session Iceberg catalogs; catalog detection failures remain non-fatal; listing failures must remain visible

**Scale/Scope**: Relation listing for one requested namespace, including at least 1,000 mocked relation rows

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

The module constitution is an unresolved placeholder and imposes no additional concrete gates. The plan follows repository conventions: preserve existing behavior, use focused unit tests, run Spark unit and code-quality checks, and keep live tests opt-in.

**Post-design result**: Pass. The design remains internal to the Spark adapter, reuses existing regular listing and on-demand metadata paths, adds no external interface, and preserves error visibility.

## Project Structure

### Documentation (this feature)

```text
specs/008-iceberg-listing-fast/
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── contracts/
└── spec.md
```

### Source Code

```text
dbt-spark/src/dbt/adapters/spark/
└── impl.py

dbt-spark/tests/unit/
├── test_adapter.py
└── test_session_correctness.py

dbt-spark/tests/functional/adapter/
└── test_iceberg_listing.py
```

**Structure Decision**: This is an internal adapter behavior change. Implementation belongs in the existing Spark adapter module and unit/functional suites; no public API package or service structure is introduced.

## Complexity Tracking

No constitution violations or unresolved technical clarifications remain.

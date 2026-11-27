# Implementation Plan: Iceberg Write Order

**Branch**: `001-iceberg-write-order` | **Date**: 2026-11-27 | **Spec**: [spec.md](./spec.md)

**Input**: Feature specification from `/specs/001-iceberg-write-order/spec.md`

## Summary

Implement one `write_order` model configuration contract across dbt-spark SQL and Python table materializations. Normalize and validate sort terms restricted to column references and optional ordering clauses, capture authoritative ordered/unordered/unknown metadata, synchronize existing incremental targets before DML, preserve atomic replacement behavior, and provide owned cleanup and actionable failures.

Reuse existing adapter macro and relation-config patterns. Keep the implementation dbt-spark-only and do not raise the package-wide Spark minimum.

## Technical Context

**Language/Version**: Python 3.12 for live validation; repository-supported Python versions for package compatibility

**Primary Dependencies**: dbt-core, dbt-adapters, PySpark 4.1.4, Iceberg Spark runtime 1.12.0

**Storage**: Iceberg table metadata and warehouse storage managed by the configured Spark catalog

**Testing**: pytest, dbt unit fixtures, rendered macro tests, live local Spark/Iceberg tests, Hatch environments

**Target Platform**: dbt-spark on a Linux CI host with Spark 4.1.4 and an Iceberg Hadoop or compatible catalog

**Project Type**: Python adapter package with Jinja SQL/Python materialization macros

**Performance Goals**: At most one policy synchronization per target per invocation; no redundant ALTER for semantically equivalent policies

**Constraints**: No package-wide Spark floor increase; no dynamic extension installation; no historical data rewrite; Iceberg formats v2/v3 only

**Scale/Scope**: dbt-spark table and incremental materializations, with SQL/Python and batch microbatch coverage

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

- **Repository scope**: PASS. Work is confined to dbt-spark, existing adapter/macros/tests/docs/changelog surfaces.
- **Governance**: PASS WITH NOTE. The project constitution is an unfilled template and defines no additional enforceable principles.
- **Test-first behavior**: PASS. Existing unit, parse, macro, and opt-in live test groups cover the feature contract.
- **Compatibility**: PASS. Explicit configuration is rejected outside the certified runtime and format boundary; omission preserves existing behavior.
- **Safety**: PASS. Atomic replacement, operation-owned cleanup, and unknown-metadata failure prevent silent or unsafe mutations.

## Project Structure

### Documentation (this feature)

```text
specs/001-iceberg-write-order/
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── contracts/
└── tasks.md
```

### dbt-spark source and tests

```text
dbt-spark/
├── src/dbt/adapters/spark/
│   ├── impl.py
│   ├── relation.py
│   └── relation_configs/write_order.py
├── src/dbt/include/spark/macros/
│   ├── materializations/table.sql
│   ├── materializations/incremental/incremental.sql
│   └── relations/write_order.sql
├── tests/unit/
│   ├── test_write_order.py
│   ├── test_write_order_parse.py
│   ├── test_write_order_live.py
│   └── test_microbatch_macros.py
└── hatch.toml
```

**Structure Decision**: Keep the shared parser, comparator, metadata, and lifecycle manager in `relation_configs/write_order.py`; expose macro-accessible adapter operations in `impl.py`; dispatch SQL and generated-Python lifecycle work through existing table and incremental materializations.

## Complexity Tracking

| Violation | Why Needed | Simpler Alternative Rejected Because |
|---|---|---|
| None | No constitution violations or unresolved design decisions require a documented exception | Not applicable |

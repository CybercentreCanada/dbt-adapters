# Implementation Plan: Spark Streaming Models

**Branch**: `feature/dbt-spark-tblproperties` (actual Git branch); `003-spark-streaming-models` (Spec Kit feature identifier) | **Date**: 2026-11-27 | **Spec**: [spec.md](spec.md)

**Input**: [Feature specification](spec.md) and [existing streaming design](../spec-design-spark-streaming-models.md)

## Summary

Preserve and verify the existing SQL and Python streaming materialization rather than building a new lifecycle manager. Audit the current implementation against the specified public configuration and execution contracts, add focused behavioral tests where proof is missing, and fix only demonstrated deviations. In particular, validate stream settings before hooks or existing-target synchronization can mutate a target, and make the reuse message cover changed model code as well as read and write settings. Keep query shutdown, checkpoint management, full-refresh semantics, mixed batch/stream inputs, and ongoing supervision outside this feature.

## Technical Context

**Language/Version**: Python >=3.10; Jinja macros generating Python and Spark SQL; supported session extra is PySpark >=4.0,<5.0.

**Primary Dependencies**: dbt-core and dbt-adapters, Jinja2, SQLGlot >=30.8,<31.0, PySpark and a compatible Iceberg runtime.

**Storage**: Spark catalog and sink table storage; Spark-writable, stable checkpoint storage. Recovery guarantees remain those of Spark, the connector, and the operator's deployment.

**Testing**: Existing pytest/Jinja unit tests, opt-in local Spark/Iceberg macro tests, and an end-to-end local dbt test for both model languages. Baseline: 50 focused streaming unit tests passed using the existing local environment; live behavior was not verified during planning.

**Target Platform**: `spark_session_based_cluster`; local test suite pins PySpark 4.1.4 and requires Java 11 or 17 plus access to its compatible Iceberg runtime.

**Project Type**: dbt-spark adapter package and its model materialization.

**Performance Goals**: No new throughput, startup-latency, or availability target; measure startup regressions if changes add substantive work.

**Constraints**: Preserve existing public option names, precedence, sink and metadata behavior. Fail invalid configuration before target mutation. Do not promise cross-invocation synchronization, automatic query restart, checkpoint cleanup, schema evolution, or new connector semantics.

**Scale/Scope**: One target-named query per sequential reuse in the same Spark session, SQL and Python paths, new and existing targets. Concurrent start coordination is not specified and must not be claimed.

## Constitution Check

**Before research**: The package constitution is an unfilled template; no ratified, actionable project-specific gates can be derived from it. Apply repository development rules instead: reuse existing adapter patterns and dependencies, cover SQL and Python, preserve existing behavior and explicitly surface failures. Integration tests requiring external infrastructure are not mandatory for the existing contract.

**After design**: PASS against the applicable repository rules. The design reuses existing macro and test infrastructure, contains no new dependency, and limits changes to demonstrated contract gaps. No constitution violation is asserted because no operative principles are present.

## Project Structure

### Documentation (this feature)

```text
specs/003-spark-streaming-models/
├── spec.md
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── contracts/
│   └── streaming-model.md
└── tasks.md              # Later /speckit-tasks output
```

### Source Code (dbt-spark package root)

```text
src/dbt/include/spark/macros/materializations/streaming.sql
src/dbt/include/spark/macros/adapters.sql
src/dbt/include/spark/macros/materializations/{table,view,snapshot}.sql
src/dbt/include/spark/macros/materializations/incremental/incremental.sql
src/dbt/adapters/spark/{impl.py,sql_rewrite.py}
tests/unit/{test_streaming_materialization.py,test_streaming_materialization_live.py,test_macros.py}
tests/functional/adapter/test_streaming_session.py  # planned end-to-end test
README.md
specs/spec-design-spark-streaming-models.md
```

**Structure Decision**: Keep the existing Spark materialization and its shared helpers. No new framework, service, or generic lifecycle abstraction is needed; extend existing test files and documentation where applicable.

## Phase 0: Research Decisions

See [research.md](research.md) for evidence, alternatives, and the implementation gaps. Existing code already renders streaming SQL/Python, validates allowlisted options, rewrites input relations, creates targets, and reuses queries; the plan treats these as a baseline to verify, not greenfield work.

## Phase 1: Design and Implementation Approach

1. **Configuration and side-effect ordering (FR-002, FR-017–022)**: Use the existing option validators, extracting validation from generated writer/reader text if necessary, so both model languages reject invalid read/write/legacy options and incompatible formats before pre-hooks or existing-target metadata changes. Preserve existing behavior for unset options, including empty mappings for non-Iceberg sinks. Audit every non-streaming model entry point that can receive the settings; use the existing shared guard or a common validation point as appropriate, with focused tests rather than assumptions about inherited materializations.
2. **Execution and metadata (FR-001–011, FR-023–025)**: Retain the current target-derived identity, target-specific checkpoint, trigger and wait precedence, streaming DataFrame guard, new-target writer and existing-target sync. Test actual invocation order for new and existing targets, wait overrides, active-query reuse, and failure paths. Reuse reporting must state that model code and read/write settings require an external restart. Do not change the ordering of grants, docs, constraints, or hooks except as needed to enforce early validation.
3. **Input handling (FR-012–016)**: Retain SQLGlot relation-level rewriting and Python's table-valued streaming reader. Test parser failure, unmatched inputs, aliases/CTEs/comments/literals, ref/source reads, and direct Python reader isolation. Preserve accepted quoted identifiers and values when emitting generated Python; add regression tests before changing escaping or rewrite behavior.
4. **Verification and documentation (FR-026–027)**: Extend existing tests to cover observable gaps, including exact configuration precedence and invalid-input side effects. Keep unit tests in the normal workflow; add local end-to-end dbt runs for SQL and Python models and run them alongside opt-in local Spark macro tests when prerequisites are available. Update the README and source design only for directly affected behavior and correct the README's stale local Spark version. Add a changelog entry if behavior changes.
5. **Compatibility boundary**: Existing session-local active-query lookup is not a distributed lock. Do not introduce concurrency, restart, full-refresh, schema-evolution, or checkpoint-lifecycle guarantees. SC-001 covers an invocation with no active target query; SC-002 governs the active-query case.

## Phase 1 Outputs

- [Data model](data-model.md): entities, state transitions and validation.
- [Streaming model contract](contracts/streaming-model.md): configuration, execution, errors and boundaries.
- [Quickstart](quickstart.md): focused checks and opt-in live validation.

## Complexity Tracking

No constitution violations or additional architectural layers are proposed.

# Implementation Plan: Spark Session Python Model Execution

**Branch**: `feature/dbt-spark-tblproperties` (Git branch); `005-spark-session-python-execution` (feature identifier) | **Date**: 2026-11-27 | **Spec**: [spec.md](spec.md)

**Input**: [Feature specification](spec.md) and [current-behavior design](../spec-design-spark-session-python-model-execution.md)

## Summary

Treat the clarified specification as the target contract. The traced code already implements the main dispatch, in-process execution, output conversion, incremental session-view staging, and separate write-order path. Plan a focused contract audit, add missing tests for unsupported outputs and model exceptions, and correct only deviations demonstrated by those tests. Preserve the existing default submission method, the environment precondition for sharing a session, provider-specific table behavior, and the separate streaming contract; do not turn documented limitations into new guarantees.

## Technical Context

**Language/Version**: Python >=3.10; Jinja macros generate Python and Spark SQL. Package supports Python 3.10–3.13.

**Primary Dependencies**: Existing dbt-core/dbt-adapters stack; optional `pyspark>=4.0,<5.0` session extra; `tzlocal` and optional pandas-family conversion dependencies where required by the existing helper/result path. No new technology is proposed.

**Storage**: Spark catalog and provider-managed table storage; physical model locations follow existing model configuration. Existing-target session incremental runs use a session-scoped view rather than a physical staging table.

**Testing**: Existing pytest/Hatch unit tests, rendered macro tests, functional tests, and opt-in local Spark/Iceberg tests. The planning baseline is code/spec inspection; no test suite or live Spark environment was run during planning.

**Target Platform**: dbt-spark on supported Python versions with a compatible Spark driver/runtime and catalog. The local Spark/Iceberg Hatch environment uses PySpark 4.1.4.

**Project Type**: Python dbt adapter package with Jinja materialization macros.

**Performance Goals**: No new latency, throughput, or availability target. Preserve the session incremental path's lack of a physical staging write and do not add redundant Spark actions.

**Constraints**: Connection mode and model submission selection remain independent; session submission stays opt-in. A shared live session and compatible catalog are deployment preconditions, not universally validated guarantees. Preserve existing write-order and streaming behavior. No remote job submission, per-model isolation, automatic package installation, retry/timeout, transaction, or rollback guarantees.

**Scale/Scope**: Python table and incremental models, including supported bounded microbatches, plus the shared helper's compatibility boundary with streaming. No cross-invocation isolation or new concurrency guarantee.

## Constitution Check

**Before research**: PASS with note. `.specify/memory/constitution.md` contains only unfilled template placeholders, so there are no ratified, actionable project-specific gates. Apply repository guidance: make focused changes in dbt-spark, reuse current adapter/macro/test patterns, cover behavior with existing runners, preserve explicit failure behavior, and add a changelog entry only if an actual user-facing behavior change is made.

## Project Structure

### Documentation (this feature)

```text
specs/005-spark-session-python-execution/
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── contracts/
│   └── session-python-model-execution.md
└── tasks.md              # Later /speckit-tasks output
```

### Source Code (dbt-spark package root)

```text
src/dbt/adapters/spark/
├── connections.py
├── impl.py
└── python_submissions.py

src/dbt/include/spark/macros/materializations/
├── table.sql
├── incremental/incremental.sql
└── streaming.sql

tests/unit/
├── test_adapter.py
├── test_macros.py
├── test_microbatch_macros.py
├── test_python_submissions.py  # New focused helper coverage
├── test_session_correctness.py
└── test_streaming_materialization.py

tests/functional/adapter/
├── test_python_model.py
├── test_python_incremental_staging_location.py
└── incremental_strategies/test_microbatch_session.py
```

**Structure Decision**: Keep behavior in the existing adapter dispatch, Python submission helper, and materialization macros. Add focused tests in the existing unit/functional suites; introduce no new runtime layer or generic execution abstraction.

## Phase 0: Research Decisions

See [research.md](research.md) for the code-path audit, confirmed coverage, test gaps, integration boundaries, and alternatives. The target contract is not greenfield: the session helper and most publication behavior already exist. Implementation work is limited to verified deviations; initially confirmed test gaps are the helper's unsupported-result and exception behavior.

## Phase 1: Design and Implementation Approach

1. **Dispatch and session context (FR-001–004)**: Preserve separate SQL connection and model submission choices, the existing default, configured session parameters, and compiled model context. Treat session sharing and catalog compatibility as deployment preconditions; do not add universal identity validation.
2. **Results and failures (FR-005, FR-008)**: Add focused tests for supported and unsupported return values, exceptions, failure visibility, and cause preservation. Correct the helper or generated materialization only if those tests demonstrate a deviation.
3. **Publication paths (FR-006–007)**: Verify the existing-target session view path, microbatch naming/behavior, provider-specific physical writes, and the distinct managed write-order route. Preserve the documented temporary-view lifetime and ordinary-create replacement limitations.
4. **Boundaries and regression checks (FR-009–011)**: Keep trusted-code assumptions, process/session sharing, no transaction/retry/timeout guarantees, and streaming's separate contract explicit. Run the existing focused streaming and write-order tests when shared code paths are affected.
5. **Compatibility and release**: Preserve optional dependency behavior and add no runtime abstraction. Run focused unit and configured local Spark/Iceberg checks; add a changelog only if implementation changes user-visible behavior.

See the [data model](data-model.md), [session Python model contract](contracts/session-python-model-execution.md), and [quickstart](quickstart.md).

**After design**: PASS with note. The design reuses existing adapter, macro, and test structures and adds no new dependency or service. The constitution remains an unfilled template with no additional enforceable gates. Any runtime correction must be covered by focused tests and remain within the clarified contract.

## Complexity Tracking

None. The constitution defines no operative project-specific gates, and no new architectural layer or dependency is proposed.

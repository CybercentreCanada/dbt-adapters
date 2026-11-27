---
description: "Tasks for verifying and aligning Spark streaming models with the specified contract"
---

# Tasks: Spark Streaming Models

**Input**: [spec.md](spec.md), [plan.md](plan.md), [research.md](research.md), [data-model.md](data-model.md), [streaming-model.md](contracts/streaming-model.md), [quickstart.md](quickstart.md)

**Organization**: Tasks are grouped by user story. Paths in task descriptions are relative to the `dbt-spark` package root. The implementation already exists: preserve passing behavior and fix demonstrated gaps rather than rebuilding it. Tests for existing behavior may already pass; tests for newly discovered defects should fail before their fix.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: Independent task in a different file, with no dependency on another unfinished parallel task.
- **[Story]**: User-story label. Field citations point to canonical constraints in `specs/003-spark-streaming-models/data-model.md`.

## Phase 1: Setup

**Purpose**: Establish the baseline without changing dependencies or test infrastructure.

- [X] T001 Verify the active feature, existing source paths, and configuration contracts in `specs/003-spark-streaming-models/plan.md` and `specs/003-spark-streaming-models/contracts/streaming-model.md`.
- [X] T002 Run the focused baseline in `tests/unit/test_streaming_materialization.py` and `tests/unit/test_macros.py` using `specs/003-spark-streaming-models/quickstart.md`; record failures or missing prerequisites without treating skips as passes.

## Phase 2: Foundational

**Purpose**: Establish shared test and validation boundaries used across stories.

- [X] T003 Inspect `src/dbt/include/spark/macros/materializations/streaming.sql`, `src/dbt/include/spark/macros/adapters.sql`, and `tests/unit/test_streaming_materialization.py` to identify existing validators and behavioral fixtures; preserve shared helpers rather than duplicating option allowlists.
- [X] T004 Prepare any necessary reusable mock execution or materialization fixtures in `tests/unit/test_streaming_materialization.py` so tests can observe hooks, target mutation, reader/writer calls, and query reuse without a database; do not change production behavior in this task.

**Checkpoint**: Existing behavior and test approach are understood before story work begins.

## Phase 3: User Story 1 - Start a Persistent Streaming Model (P1, MVP)

**Goal**: Start a valid SQL or Python stream and initialize missing targets safely.

**Independent Test**: Run both model languages through dbt on a local Spark session and exercise missing and existing targets, invalid submission methods, and output types; verify schema, target settings, and startup order.

### Tests

- [X] T005 [P] [US1] Add focused behavioral tests in `tests/unit/test_streaming_materialization.py` for SQL and Python output validation, unsupported or missing submission methods, new-target schema/settings, and creation-before-start ordering (FR-001–004, SC-003–004).
- [X] T006 [P] [US1] Extend `tests/unit/test_streaming_materialization_live.py` with a SQL streaming path and add opt-in `tests/functional/adapter/test_streaming_session.py` using the local Spark Iceberg profile to run actual SQL and Python models through dbt; verify each missing target is created with the expected schema, exactly one target-named query starts, and isolated queries and checkpoints are cleaned up (FR-001, FR-004, SC-001, SC-004).

### Implementation

- [X] T007 [US1] Correct only demonstrated gaps in `src/dbt/include/spark/macros/materializations/streaming.sql` for `Streaming Model.Language`, `Streaming Model.Materialization`, `Streaming Model.Submission`, and `Streaming Model.Output` as defined in `specs/003-spark-streaming-models/data-model.md`; preserve explicit failures and the supported submission boundary.
- [X] T008 [US1] Correct only demonstrated target-creation gaps in `src/dbt/include/spark/macros/materializations/streaming.sql` for `Target Relation.Format`, `Target Relation.Schema`, and `Target Relation.Configuration` as defined in `specs/003-spark-streaming-models/data-model.md`; keep existing partition, location, option, and property mechanisms.

## Phase 4: User Story 2 - Control Query Startup and Waiting (P1)

**Goal**: Respect target-specific checkpoint, trigger, and wait configuration precedence.

**Independent Test**: Exercise model, environment, and default checkpoint/trigger settings, plus both wait values and model-level overrides for new and reused queries.

### Tests

- [X] T009 [US2] Add executable SQL and Python cases in `tests/unit/test_streaming_materialization.py` for checkpoint and trigger precedence, target-specific location, processing-time trigger, and model-over-behavior wait precedence including explicit false (FR-005–009, SC-001, SC-006).

### Implementation

- [X] T010 [US2] Correct only demonstrated precedence or startup gaps in `src/dbt/include/spark/macros/materializations/streaming.sql` for `Target Relation.Identity`, `Streaming Query.Name`, `Streaming Query.Trigger`, `Checkpoint.Parent`, and `Checkpoint.Location` as defined in `specs/003-spark-streaming-models/data-model.md`.
- [X] T011 [US2] Correct only demonstrated wait-precedence or termination-call gaps in `src/dbt/include/spark/macros/materializations/streaming.sql` for `Streaming Query.Wait` as defined in `specs/003-spark-streaming-models/data-model.md`; preserve return and metadata ordering.

## Phase 5: User Story 3 - Read Streaming Inputs Safely (P1)

**Goal**: Resolve SQL and Python dbt-managed inputs as streams without altering unrelated query semantics or direct user reads.

**Independent Test**: Exercise SQL ref/source rewrites and Python managed/direct reads, including parser errors, unmatched relations, aliases, CTEs, comments, and literals.

### Tests

- [X] T012 [US3] Add behavioral coverage in `tests/unit/test_streaming_materialization.py` for SQL ref/source input reads, parser failure, unmatched input, aliases, CTEs, comments, literals, and quoted relations (FR-012–014, SC-007).
- [X] T013 [US3] Add executable Python cases in `tests/unit/test_streaming_materialization.py` proving configured options apply to table-valued dbt ref/source reads but not direct user-authored streaming reads (FR-015–016).

### Implementation

- [X] T014 [US3] Fix demonstrated SQL rewrite defects in `src/dbt/adapters/spark/sql_rewrite.py` and, only if needed, `src/dbt/include/spark/macros/materializations/streaming.sql`, preserving the `Streaming Model.Inputs` contract in `specs/003-spark-streaming-models/data-model.md` and explicit errors.
- [X] T015 [US3] Fix demonstrated Python input or generated-value escaping defects in `src/dbt/include/spark/macros/materializations/streaming.sql` according to `Streaming Model.Inputs` in `specs/003-spark-streaming-models/data-model.md`; preserve arbitrary valid string values and direct-reader isolation.

## Phase 6: User Story 4 - Validate Streaming and Sink Configuration (P1)

**Goal**: Reject malformed or unsupported streaming settings before target mutation.

**Independent Test**: Check valid and invalid mappings on both languages, active and inactive queries, existing and missing targets, and non-streaming materializations; assert no hook or target mutation on invalid settings.

### Tests

- [X] T016 [P] [US4] Add cases in `tests/unit/test_streaming_materialization.py` for invalid read/write/legacy options and incompatible formats before pre-hooks or target synchronization, including malformed containers, keys, values, booleans, valid aliases, rejection of nonempty write options on non-Iceberg sinks, and acceptance of empty mappings (FR-017–021, SC-003).
- [X] T017 [P] [US4] Add behavioral cases in `tests/unit/test_macros.py` for rejection of read/write settings on non-streaming materializations, covering existing shared guards and any uncovered entry points (FR-022, SC-003).

### Implementation

- [X] T018 [US4] Reuse or extract existing validators in `src/dbt/include/spark/macros/materializations/streaming.sql` to validate before hooks or target changes, without duplicating allowlists; preserve `Streaming Query.Write options` and `Target Relation.Format` in `specs/003-spark-streaming-models/data-model.md` and the read/write mapping rules in `specs/003-spark-streaming-models/contracts/streaming-model.md`.
- [X] T019 [US4] Audit and, where needed, apply the shared guard from `src/dbt/include/spark/macros/adapters.sql` to non-streaming entry points under `src/dbt/include/spark/macros/materializations/`; ensure configured options fail explicitly without changing models that omit them (FR-022).

## Phase 7: User Story 5 - Reuse an Active Query and Preserve Target Metadata (P1)

**Goal**: Reuse an active session-local target query and preserve existing-target metadata.

**Independent Test**: Execute twice with an active target query, verify no model evaluation or second writer, inspect restart guidance, and observe metadata operations for both startup and reuse.

### Tests

- [X] T020 [US5] Add executable SQL and Python reuse tests in `tests/unit/test_streaming_materialization.py` for no re-evaluation or duplicate start and for warning about changed code and options (FR-010–011, SC-002).
- [X] T021 [US5] Add existing-target tests in `tests/unit/test_streaming_materialization.py` for partition compatibility, property synchronization, grants, documentation, and constraints on startup and reuse; verify failures propagate (FR-023–024, SC-005).

### Implementation

- [X] T022 [US5] Update reuse behavior or messaging in `src/dbt/include/spark/macros/materializations/streaming.sql` for `Streaming Query.State` as defined in `specs/003-spark-streaming-models/data-model.md`; do not introduce concurrency or automatic restart guarantees.
- [X] T023 [US5] Correct demonstrated metadata gaps in `src/dbt/include/spark/macros/materializations/streaming.sql` for `Target Relation.Metadata` and `Target Relation.Configuration` as defined in `specs/003-spark-streaming-models/data-model.md`; retain existing adapter mechanisms.

## Phase 8: User Story 6 - Understand Stream Lifecycle Boundaries (P2)

**Goal**: Make session-local reuse and operator-managed lifecycle boundaries explicit.

**Independent Test**: Change code and options while active, externally stop the query, and rerun; check that dbt does not automatically stop, restart, supervise, or manage checkpoints.

### Tests

- [X] T024 [US6] Add targeted cases in `tests/unit/test_streaming_materialization.py` proving a repeat run reuses the same active query without stopping or restarting it or deleting or migrating its checkpoint; after an external stop, verify a new query starts with the configured checkpoint location and no lifecycle supervision is introduced (FR-025, SC-008).

### Implementation and documentation

- [X] T025 [US6] Correct only demonstrated lifecycle-boundary violations in `src/dbt/include/spark/macros/materializations/streaming.sql` for `Checkpoint.Ownership` and `Streaming Query.State` as defined in `specs/003-spark-streaming-models/data-model.md`; avoid adding lifecycle operations (FR-025).
- [X] T026 [US6] Update `README.md` and `specs/spec-design-spark-streaming-models.md` for any changed behavior, documenting external restart, checkpoint responsibilities, absent supervision, unsupported full refresh, mixed inputs, additional trigger modes, and schema evolution; keep bounded microbatch distinct (FR-026–027, SC-008).

## Phase 9: Polish & Cross-Cutting Concerns

- [X] T027 Correct the local streaming test runtime description in `README.md` to match `hatch.toml` and `tests/unit/test_streaming_materialization_live.py`.
- [X] T028 If user-facing behavior changed, generate a changelog entry under `.changes/unreleased/` using `changie new`; otherwise record that no entry was needed.
  - The user approved a manually written fragment in the existing format because `changie new` requires an issue number that was not provided.
- [X] T029 Run focused unit tests and `hatch run code-quality` from `specs/003-spark-streaming-models/quickstart.md`; resolve regressions caused by the change and report any pre-existing blockers.
- [X] T030 Run the opt-in local Spark suite in `tests/unit/test_streaming_materialization_live.py` and the end-to-end dbt suite in `tests/functional/adapter/test_streaming_session.py` when their prerequisites are available; report pass, failure, skip, or unavailable prerequisites accurately and confirm query/session cleanup.

## Dependencies & Execution Order

### Phase Dependencies

- Phase 1 → Phase 2 → story phases. All stories build on existing streaming infrastructure; no new feature infrastructure is assumed.
- US1 establishes the baseline start path for US2, US3, US5, and US6; they can be independently validated against existing behavior once the foundation is ready.
- US4 changes shared validation ordering. Complete its tests and implementation before final combined execution and before asserting that invalid inputs cannot mutate a target. US5 metadata-order tests depend on the resulting validation behavior.
- US6 depends on US5 for reuse guidance; polish and final validation depend on all selected stories.
- Because most stories touch the same streaming macro or unit test file, serialize those edits even where story goals are independent. Do not treat query reuse as a cross-invocation lock.

### Within Each User Story

- Add focused behavioral tests first; a test for already implemented behavior may pass at baseline. For a demonstrated regression, verify the new test fails before applying its fix.
- Apply only changes needed to meet that story's contract; rerun its independent tests before proceeding.

### Parallel Opportunities

- **US1**: T005 and T006 can be developed concurrently in separate unit, live, and functional test files; integrate before T007–T008.
- **US2**: T009–T011 touch the same macro/test path and are sequential; independent review of checkpoint and wait cases can occur after T009 without editing those files.
- **US3**: T012–T015 share tests and may share the streaming macro; run sequentially, with SQL rewrite review independent of Python reader review once edits are integrated.
- **US4**: T016 and T017 can be developed concurrently in separate test files; integrate before T018–T019.
- **US5**: T020–T023 share the unit test and materialization files; serialize edits and test execution.
- **US6**: T024–T026 are sequential because documentation must reflect the verified behavior; documentation review can run independently after T026.

## Implementation Strategy

### MVP First

Complete setup, foundation, and US1, then run its unit, local Spark, and end-to-end dbt checks when prerequisites are available. This demonstrates basic SQL/Python startup but is not full-feature completion: P1 stories US2–US5 remain required.

### Incremental Delivery

Complete the remaining P1 stories, including shared validation before final metadata verification, then US6 and cross-cutting validation. Preserve the existing active-query and checkpoint lifecycle limits throughout. Use a separate feature specification before adding any currently unsupported lifecycle capability.

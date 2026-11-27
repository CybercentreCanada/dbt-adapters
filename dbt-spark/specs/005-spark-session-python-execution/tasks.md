---
description: "Task list for Spark Session Python Model Execution"
---

# Tasks: Spark Session Python Model Execution

**Input**: Design documents from `dbt-spark/specs/005-spark-session-python-execution/`

**Prerequisites**: [spec.md](spec.md), [plan.md](plan.md), [research.md](research.md), [data-model.md](data-model.md), and [session-python-model-execution.md](contracts/session-python-model-execution.md)

**Tests**: Focused tests are included because the feature specification defines independent test scenarios and the plan identifies missing error-path coverage.

**Organization**: Tasks are grouped by the three prioritized user stories. Existing behavior is the baseline; runtime edits are limited to deviations exposed by the listed tests.

## Format: `[ID] [P?] [Story?] Description`

- **[P]**: Tasks touch different files and can proceed in parallel after dependencies complete.
- **[Story]**: User-story label for story-specific tasks.
- All tasks include concrete file paths.

## Phase 1: Setup

**Purpose**: Establish a focused baseline before adding regression coverage.

- [X] T001 Run the focused baseline command from `dbt-spark/specs/005-spark-session-python-execution/quickstart.md` against `dbt-spark/tests/unit/test_adapter.py`, `dbt-spark/tests/unit/test_session_correctness.py`, `dbt-spark/tests/unit/test_macros.py`, `dbt-spark/tests/unit/test_microbatch_macros.py`, and `dbt-spark/tests/unit/test_streaming_materialization.py`; record any pre-existing failures before making changes.

---

## Phase 2: Foundational

**Purpose**: Shared infrastructure required before story work.

No new package, dependency, schema, or test infrastructure is required. User-story work begins after T001.

---

## Phase 3: User Story 1 - Run a Python model in a Spark session (Priority: P1)

**Goal**: Preserve explicit opt-in dispatch and execute a table model with the configured session context.

**Independent Test**: Select the session SQL connection and session Python submission independently, run a Python table model in a compatible local environment, and verify expected published data while the default submission remains unchanged when no model override is set.

### Tests for User Story 1

- [X] T002 [P] [US1] Add or extend dispatch tests in `dbt-spark/tests/unit/test_adapter.py` to verify the independent `Profile Connection Selection.Connection method`, `Profile Connection Selection.Relationship`, `Python Model Submission Selection.Submission method`, and `Python Model Submission Selection.Default` contracts in `dbt-spark/specs/005-spark-session-python-execution/data-model.md`.
- [X] T003 [P] [US1] Add focused helper tests in the new `dbt-spark/tests/unit/test_python_submissions.py` to verify configured session parameters and compiled model configuration access, citing `Profile Connection Selection.Session parameters`, `Python Model Submission Selection.Model configuration`, and `Execution Session.Builder settings` in `dbt-spark/specs/005-spark-session-python-execution/data-model.md`.
- [X] T004 [P] [US1] Add or extend session table-model functional coverage in `dbt-spark/tests/functional/adapter/test_python_model.py` to verify a compiled model reference and Spark tabular result publish expected data with configured table settings, as defined in `dbt-spark/specs/005-spark-session-python-execution/data-model.md`.

### Implementation for User Story 1

- [X] T005 [US1] Correct only dispatch or helper deviations demonstrated by T002–T004 in `dbt-spark/src/dbt/adapters/spark/connections.py`, `dbt-spark/src/dbt/adapters/spark/impl.py`, `dbt-spark/src/dbt/adapters/spark/python_submissions.py`, or `dbt-spark/src/dbt/include/spark/macros/materializations/table.sql`; preserve independent selection and the existing default. No runtime deviation was demonstrated, so no runtime change was needed.

**Checkpoint**: Dispatch, configured session behavior, and a table-model outcome are independently verified.

---

## Phase 4: User Story 2 - Update an incremental model in the same session (Priority: P2)

**Goal**: Verify the existing-target session-view path, supported microbatch behavior, and separate managed write-order path.

**Independent Test**: Run an incremental model against an existing target and verify expected updates, no physical staging table for session submission, and the documented view lifetime.

### Tests for User Story 2

- [X] T006 [P] [US2] Audit existing assertions in `dbt-spark/tests/functional/adapter/test_python_incremental_staging_location.py` against two-run updates, same-session strategy visibility, absence of physical staging, and the `Target Relation and Staging.Path` lifecycle in `dbt-spark/specs/005-spark-session-python-execution/data-model.md`; add only missing assertions, especially for view lifetime after success. Existing assertions cover these cases.
- [X] T007 [P] [US2] Run and audit bounded session microbatch coverage in `dbt-spark/tests/functional/adapter/incremental_strategies/test_microbatch_session.py` for expected per-batch target results and the applicable `Target Relation and Staging.Path` in `dbt-spark/specs/005-spark-session-python-execution/data-model.md`; add only assertions not already covered. Existing assertions cover repeated per-batch results.
- [X] T008 [P] [US2] Run and audit managed write-order coverage in `dbt-spark/tests/unit/test_write_order.py` and `dbt-spark/tests/unit/test_write_order_live.py` against the distinct managed `Target Relation and Staging.Path` in `dbt-spark/specs/005-spark-session-python-execution/data-model.md`; add assertions only if existing coverage does not prove that separation. Existing unit and live coverage passed.

### Implementation for User Story 2

- [X] T009 [US2] Correct only publication deviations demonstrated by T006–T008 in `dbt-spark/src/dbt/include/spark/macros/materializations/incremental/incremental.sql`, `dbt-spark/src/dbt/include/spark/macros/materializations/table.sql`, or `dbt-spark/src/dbt/adapters/spark/impl.py`; preserve the temporary-view lifetime, ordinary-create limitation, and write-order manager boundary. No publication deviation was demonstrated, so no runtime change was needed.

**Checkpoint**: Existing-target incremental behavior, bounded microbatch behavior, and managed write-order behavior are independently verified.

---

## Phase 5: User Story 3 - Understand supported outputs and failures (Priority: P3)

**Goal**: Ensure supported model results publish and unsupported results or execution exceptions fail visibly with the originating error available.

**Independent Test**: Exercise supported and unsupported return types plus a model exception; verify publication or failed execution and error-cause preservation.

### Tests for User Story 3

- [X] T010 [P] [US3] Add or extend generated table-materialization tests in `dbt-spark/tests/unit/test_macros.py` for `Model Result.Spark tabular result`, `Model Result.Supported pandas-family result`, `Model Result.Other values`, and `Model Result.Empty result` as defined in `dbt-spark/specs/005-spark-session-python-execution/data-model.md`.
- [X] T011 [P] [US3] Add or extend helper failure tests in `dbt-spark/tests/unit/test_python_submissions.py` to verify model exceptions produce a failed execution and preserve the original cause for diagnosis, consistent with the execution outcome transitions in `dbt-spark/specs/005-spark-session-python-execution/data-model.md`.

### Implementation for User Story 3

- [X] T012 [US3] Correct only output-validation or failure-propagation deviations demonstrated by T010–T011 in `dbt-spark/src/dbt/include/spark/macros/materializations/table.sql` or `dbt-spark/src/dbt/adapters/spark/python_submissions.py`; do not add retries, timeouts, rollback, or isolation. Existing failure behavior meets the tested contract.

**Checkpoint**: Supported result families and explicit failure behavior meet their independent acceptance scenarios.

---

## Phase 6: Polish & Cross-Cutting Concerns

**Purpose**: Keep related documentation and regression validation aligned with any verified runtime corrections.

- [X] T013 Verify and align the trusted-code/no-sandbox and session-sharing boundaries across `dbt-spark/specs/005-spark-session-python-execution/spec.md`, `dbt-spark/specs/005-spark-session-python-execution/contracts/session-python-model-execution.md`, and `dbt-spark/specs/spec-design-spark-session-python-model-execution.md`; preserve `Execution Session.Sharing precondition`, `Execution Session.Identity guarantee`, and `Execution Session.State` in `dbt-spark/specs/005-spark-session-python-execution/data-model.md`.
- [X] T014 Run the complete focused validation in `dbt-spark/specs/005-spark-session-python-execution/quickstart.md`, including the unit and configured local Spark checks; run `hatch run code-quality` for source changes and report unavailable or skipped live prerequisites explicitly.

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: T001 establishes the baseline and blocks later changes.
- **Foundational (Phase 2)**: No separate foundational work is needed.
- **User Story 1 (Phase 3)**: T002–T004 follow T001; T005 follows those tests.
- **User Story 2 (Phase 4)**: Follows T005; T006–T008 can run in parallel, and T009 follows all three.
- **User Story 3 (Phase 5)**: Follows T009; T010 and T011 can run in parallel, and T012 follows both.
- **Polish (Phase 6)**: T013–T014 follow the story work; T014 is the final validation gate.

### User Story Dependencies

- **US1 (P1)**: Starts after T001; no dependency on another user story.
- **US2 (P2)**: Depends on US1's session dispatch/helper contract through T005.
- **US3 (P3)**: Depends on US1's helper setup and US2's shared publication-path changes being complete before any corrective edits to shared files.

### Parallel Opportunities

- T002, T003, and T004 work in separate test files and can run in parallel after T001.
- T006, T007, and T008 use separate functional/unit test files and can run in parallel after T005.
- T010 and T011 use separate test files and can run in parallel after T009.
- Corrective implementation tasks follow their tests to avoid source-file conflicts.

## Parallel Example: User Story 1

```text
Task: T002 dispatch coverage in dbt-spark/tests/unit/test_adapter.py
Task: T003 helper context coverage in dbt-spark/tests/unit/test_python_submissions.py
Task: T004 table-model coverage in dbt-spark/tests/functional/adapter/test_python_model.py
```

## Implementation Strategy

### MVP First (User Story 1)

1. Run T001 to establish the existing baseline.
2. Complete T002–T004 and ensure the tests fail when the corresponding contract is intentionally violated.
3. Perform T005 only if the new tests demonstrate a deviation; otherwise retain the current runtime path.
4. Validate the table-model story independently before starting the incremental story.

### Incremental Delivery

1. Complete US1 dispatch, session, and table-model checks.
2. Complete US2 existing-target staging, microbatch, and write-order checks.
3. Complete US3 output and failure-path checks.
4. Update related behavior documentation only for verified runtime changes, then run T014.

## Notes

- `[P]` tasks operate on different files and have no dependency on one another.
- Every user-story task maps to its corresponding spec story; task citations identify constrained selections and lifecycle behavior from `data-model.md`.
- Runtime edits are conditional on test evidence; do not broaden guarantees beyond the spec.
- If all implementation checks pass unchanged, complete the tasks as verification and test-coverage work without making unnecessary runtime edits.
- The configured local Spark functional checks were attempted but could not reach assertions because the local Iceberg REST catalog at `http://127.0.0.1:8181` refused connections; T004 coverage is added but remains unverified live.
- The dedicated write-order live suite passed 53 tests on Spark 4.1.4 with `SPARK_LOCAL_IP=127.0.0.1`.

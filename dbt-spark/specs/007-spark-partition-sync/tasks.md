# Tasks: Spark Partition Sync Check

**Input**: Design documents from `dbt-spark/specs/007-spark-partition-sync/`

**Prerequisites**: plan.md, spec.md, research.md, data-model.md, contracts/

**Organization**: Tasks are grouped by user story to enable independent
implementation and test validation of each story.

## Phase 1: Setup

**Purpose**: Confirm the existing feature surface and baseline test environment

- [X] T001 Verify the active feature artifacts and existing implementation references in `dbt-spark/specs/007-spark-partition-sync/`
- [X] T002 Confirm the dbt-spark hatch unit-test environment is available from `dbt-spark/`
- [X] T003 [P] Review existing partition and behavior-flags tests in `dbt-spark/tests/unit/test_partition_sync.py`, `dbt-spark/tests/unit/test_session_correctness.py`, and `dbt-spark/tests/unit/test_streaming_materialization.py`

---

## Phase 2: Foundational

**Purpose**: Establish shared contract coverage that every user story depends on

**CRITICAL**: Complete this phase before story-specific implementation changes

- [X] T004 [P] Add baseline flag-registration tests for `check_partition_sync` and `check_partition_sync_raises` defaults in `dbt-spark/tests/unit/test_session_correctness.py`
- [X] T005 [P] Add baseline metadata-shape tests for exact-one-row and exact-one-DDL-column results in `dbt-spark/tests/unit/test_partition_sync.py`
- [X] T006 [P] Add baseline invalid-configuration and malformed-DDL tests for warning mode in `dbt-spark/tests/unit/test_partition_sync.py`

**Checkpoint**: Shared flag, metadata, and error contracts are defined

---

## Phase 3: User Story 1 - Detect Existing Iceberg Partition Drift (Priority: P1) MVP

**Goal**: Verify enabled Iceberg checks compare ordered normalized specifications
and expose drift or equivalence without changing the target.

**Independent Test**: Run equivalent, drifted, unpartitioned, malformed, and
case-sensitivity partition-sync unit cases through `test_partition_sync.py` and
`test_session_correctness.py`.

### Tests for User Story 1

- [X] T007 [P] [US1] Add equivalent quoting and whitespace cases for `Partition Sync Check.file_format`, `Partition Sync Check.partition_by`, and `Partition Specification.partition_columns` in `dbt-spark/tests/unit/test_partition_sync.py`, citing `data-model.md` entities
- [X] T008 [P] [US1] Add drift cases for ordered expressions, transform widths, and quoted identifiers in `dbt-spark/tests/unit/test_partition_sync.py`
- [X] T009 [P] [US1] Add unpartitioned-table and empty-config equivalence cases in `dbt-spark/tests/unit/test_partition_sync.py`
- [X] T010 [P] [US1] Add live session case-sensitivity parity tests in `dbt-spark/tests/unit/test_session_correctness.py`

### Implementation for User Story 1

- [X] T011 [US1] Update the Iceberg partition parser or adapter method if tests expose contract gaps in `dbt-spark/src/dbt/adapters/spark/relation_configs/partitions.py` and `dbt-spark/src/dbt/adapters/spark/impl.py`
- [X] T012 [US1] Ensure `Partition Sync Check.relation`, `Partition Sync Check.file_format`, and `Partition Sync Check.partition_by` are validated before metadata comparison per `dbt-spark/specs/007-spark-partition-sync/data-model.md`
- [X] T013 [US1] Ensure enabled checks validate `Partition Specification.partition_columns` order and preserve valid unpartitioned empty lists per `dbt-spark/specs/007-spark-partition-sync/data-model.md`
- [X] T014 [US1] Ensure metadata and configuration failures remain explicit runtime errors and do not mutate partition state in `dbt-spark/src/dbt/adapters/spark/impl.py`

**Checkpoint**: User Story 1 independently detects equivalent and drifted
partition specifications

---

## Phase 4: User Story 2 - Choose Advisory or Blocking Drift Handling (Priority: P2)

**Goal**: Separate opt-in detection from warning or blocking drift handling.

**Independent Test**: Invoke the same drift case with the raising flag false and
true and verify warning continuation versus explicit runtime failure with both
specifications.

### Tests for User Story 2

- [X] T015 [P] [US2] Add warning-mode drift tests that assert `Drift Diagnostic.relation`, `Drift Diagnostic.desired partition specification`, and `Drift Diagnostic.existing partition specification` are included in `dbt-spark/tests/unit/test_session_correctness.py`, citing `data-model.md`
- [X] T016 [P] [US2] Add raising-mode drift tests that assert `DbtRuntimeError` includes all three drift-diagnostic fields in `dbt-spark/tests/unit/test_session_correctness.py`
- [X] T017 [P] [US2] Add disabled-detection tests proving no metadata call or normalization occurs even when raising is true in `dbt-spark/tests/unit/test_session_correctness.py`

### Implementation for User Story 2

- [X] T018 [US2] Preserve the default-false behavior flags and raising behavior in `dbt-spark/src/dbt/adapters/spark/impl.py`
- [X] T019 [US2] Ensure `Partition Sync Check.detection_enabled` gates metadata and normalization before reading `Partition Sync Check.raise_on_drift` per `dbt-spark/specs/007-spark-partition-sync/data-model.md`
- [X] T020 [US2] Update drift diagnostic rendering to include `Drift Diagnostic.relation`, desired partitions, and existing partitions in `dbt-spark/src/dbt/adapters/spark/impl.py`

**Checkpoint**: User Stories 1 and 2 independently support equivalent, advisory,
and blocking outcomes

---

## Phase 5: User Story 3 - Preserve Incremental and Streaming Call-Site Behavior (Priority: P3)

**Goal**: Restrict checks to existing Iceberg targets and preserve microbatch and
streaming execution guards.

**Independent Test**: Run macro source tests and materialization fixtures for
new, existing, non-Iceberg, null-format, incremental, microbatch, and streaming
targets.

### Tests for User Story 3

- [X] T021 [P] [US3] Add or update incremental existing-target guard tests in `dbt-spark/tests/unit/test_microbatch_macros.py`
- [X] T022 [P] [US3] Add or update streaming existing-target and no-active-query-stop tests in `dbt-spark/tests/unit/test_streaming_materialization.py`
- [X] T023 [P] [US3] Add raw-format tests proving null and non-Iceberg values bypass metadata in `dbt-spark/tests/unit/test_session_correctness.py`

### Implementation for User Story 3

- [X] T024 [US3] Preserve existing-target-only incremental checks and once-per-target microbatch claiming in `dbt-spark/src/dbt/include/spark/macros/materializations/incremental/incremental.sql`
- [X] T025 [US3] Change streaming format resolution to pass `config.get('file_format')` instead of replacing null values with the Iceberg default in `dbt-spark/src/dbt/include/spark/macros/materializations/streaming.sql`
- [X] T026 [US3] Preserve existing-target streaming checks and ensure drift never stops an active query in `dbt-spark/src/dbt/include/spark/macros/materializations/streaming.sql`
- [X] T027 [US3] Ensure no caller changes partition specifications or newly created or replaced targets in `dbt-spark/src/dbt/include/spark/macros/materializations/incremental/incremental.sql` and `dbt-spark/src/dbt/include/spark/macros/materializations/streaming.sql`

**Checkpoint**: All three stories are independently testable and existing-target
guards remain intact

---

## Phase 6: Polish and Cross-Cutting Concerns

**Purpose**: Complete repository-facing validation and documentation

- [X] T028 [P] Update or confirm changelog coverage for the user-facing behavior flag in the dbt-spark changelog workflow
- [X] T029 [P] Re-run focused unit validation using `dbt-spark/specs/007-spark-partition-sync/quickstart.md`
- [X] T030 Run dbt-spark code quality checks and fix only issues caused by this feature
- [X] T031 [P] Run local Spark/Iceberg functional metadata validation from `dbt-spark/tests/functional/adapter/test_metadata_session.py` if a configured test profile is available
- [X] T032 Review all changed files against the contract in `dbt-spark/specs/007-spark-partition-sync/contracts/check-partition-sync.md`

---

## Dependencies & Execution Order

### Phase Dependencies

- **Phase 1 Setup**: No dependencies.
- **Phase 2 Foundational**: Depends on Phase 1; blocks all user stories.
- **Phase 3 User Story 1**: Depends on Phase 2; MVP scope.
- **Phase 4 User Story 2**: Depends on Phase 2; shares the adapter check but is
  independently testable.
- **Phase 5 User Story 3**: Depends on Phase 2; integrates existing macro call
  paths.
- **Phase 6 Polish**: Depends on all implementation phases.

### User Story Dependencies

- **US1**: Independent after foundational work.
- **US2**: Independent from US1, but uses the shared drift result.
- **US3**: Independent call-site work; it should not alter US1 or US2 behavior.

### Parallel Opportunities

- T003, T004, T005, and T006 can run in parallel across test files.
- US1 test tasks T007-T010 can run in parallel.
- US2 test tasks T015-T017 can run in parallel.
- US3 test tasks T021-T023 can run in parallel.
- Polish tasks T028, T029, and T031 can run in parallel where environments allow.

---

## Parallel Example: User Story 1

```bash
hatch run unit-tests -- tests/unit/test_partition_sync.py
hatch run unit-tests -- tests/unit/test_session_correctness.py
```

---

## Implementation Strategy

### MVP First

1. Complete Phases 1 and 2.
2. Complete Phase 3, User Story 1.
3. Validate equivalent, drifted, unpartitioned, malformed, and case-sensitive cases.
4. Stop as an MVP when US1 passes independently.

### Incremental Delivery

1. Add User Story 2 warning and raising behavior.
2. Add User Story 3 incremental and streaming guard coverage.
3. Complete cross-cutting validation and changelog updates.

---

## Notes

- [P] tasks affect different files or are independent test additions.
- [USx] labels appear only in user-story phases.
- The existing implementation is largely present; tasks focus on regression
  coverage and any contract gaps exposed by tests.

# Tasks: Spark Partition Sync Check

**Input**: Design documents from
`dbt-spark/specs/007-spark-partition-sync/`

**Prerequisites**: plan.md, spec.md, research.md, data-model.md, contracts/,
quickstart.md

**Organization**: Tasks are grouped by user story so each story can be
validated and corrected independently.

## Phase 1: Setup

**Purpose**: Confirm the baseline and task-local validation environment.

- [X] T001 Confirm the active feature contract and scope in
  `dbt-spark/specs/007-spark-partition-sync/spec.md`
- [X] T002 Confirm the existing implementation surfaces match
  `dbt-spark/specs/007-spark-partition-sync/plan.md` in
  `dbt-spark/src/dbt/adapters/spark/impl.py` and
  `dbt-spark/src/dbt/include/spark/macros/materializations/`
- [X] T003 Verify the focused Hatch validation command from
  `dbt-spark/specs/007-spark-partition-sync/quickstart.md` is available in
  `dbt-spark/hatch.toml`

---

## Phase 2: Foundational

**Purpose**: Establish shared regression coverage required by every user story.

**CRITICAL**: Complete this phase before story-specific corrective work.

- [X] T004 [P] Verify registration and defaults for
  `Partition Sync Check.detection_enabled` and
  `Partition Sync Check.raise_on_drift` from
  `dbt-spark/specs/007-spark-partition-sync/data-model.md` in
  `dbt-spark/src/dbt/adapters/spark/impl.py`
- [X] T005 [P] Verify the metadata result enforces exactly one row, one column,
  and one non-empty DDL string in
  `dbt-spark/src/dbt/adapters/spark/relation_configs/partitions.py`
- [X] T006 [P] Verify invalid configuration and malformed DDL remain explicit
  runtime errors in warning mode in
  `dbt-spark/tests/unit/test_session_correctness.py`

**Checkpoint**: Shared flag, metadata, and error contracts are established.

---

## Phase 3: User Story 1 - Detect Existing Iceberg Partition Drift (Priority: P1)

**Goal**: Compare ordered normalized desired and existing partition
specifications for eligible existing Iceberg targets.

**Independent Test**: Run
`dbt-spark/tests/unit/test_partition_sync.py` and
`dbt-spark/tests/unit/test_session_correctness.py` for equivalent, drifted,
unpartitioned, malformed, and case-sensitive cases.

### Tests for User Story 1

- [X] T007 [P] [US1] Add or update equivalent whitespace and quoting coverage
  for `Partition Sync Check.partition_by` and
  `Partition Specification.partition_columns` from
  `dbt-spark/specs/007-spark-partition-sync/data-model.md` in
  `dbt-spark/tests/unit/test_partition_sync.py`
- [X] T008 [US1] Add or update drift coverage for expression order,
  transform widths, and quoted identifier boundaries in
  `dbt-spark/tests/unit/test_partition_sync.py`
- [X] T009 [US1] Add or update unpartitioned-table and null or empty
  `Partition Sync Check.partition_by` equivalence coverage in
  `dbt-spark/tests/unit/test_partition_sync.py`
- [X] T010 [P] [US1] Add or update live session case-sensitivity coverage for
  `Partition Specification.partition_columns` in
  `dbt-spark/tests/unit/test_session_correctness.py`
- [X] T011 [US1] Add or update explicit malformed-DDL, unsupported-expression,
  and invalid metadata-shape coverage in
  `dbt-spark/tests/unit/test_partition_sync.py`

### Implementation for User Story 1

- [X] T012 [US1] Implement any gaps in shared normalization for
  `Partition Sync Check.partition_by` and
  `Partition Specification.partition_columns` from
  `dbt-spark/specs/007-spark-partition-sync/data-model.md` in
  `dbt-spark/src/dbt/adapters/spark/relation_configs/partitions.py`
- [X] T013 [US1] Ensure `Partition Sync Check.relation`,
  `Partition Sync Check.file_format`, and `Partition Sync Check.partition_by`
  follow their canonical constraints from
  `dbt-spark/specs/007-spark-partition-sync/data-model.md` in
  `dbt-spark/src/dbt/adapters/spark/impl.py`
- [X] T014 [US1] Ensure enabled checks normalize then compare ordered
  specifications without mutating the target in
  `dbt-spark/src/dbt/adapters/spark/impl.py`
- [X] T015 [US1] Run the User Story 1 focused tests and correct only exposed
  contract gaps in `dbt-spark/tests/unit/test_partition_sync.py` and
  `dbt-spark/tests/unit/test_session_correctness.py`

**Checkpoint**: Equivalent and drifted partition specifications are independently
detectable without target mutation.

---

## Phase 4: User Story 2 - Choose Advisory or Blocking Drift Handling (Priority: P2)

**Goal**: Keep detection opt-in and independently select warning or blocking
behavior after drift is found.

**Independent Test**: Exercise the same drift in warning and raising modes and
verify continuation versus explicit failure with complete diagnostics.

### Tests for User Story 2

- [X] T016 [P] [US2] Add or update warning-mode assertions for the required
  Drift Diagnostic fields from
  `dbt-spark/specs/007-spark-partition-sync/data-model.md` in
  `dbt-spark/tests/unit/test_session_correctness.py`
- [X] T017 [US2] Add or update raising-mode assertions that the diagnostic
  names the relation and both specifications in
  `dbt-spark/tests/unit/test_session_correctness.py`
- [X] T018 [US2] Add or update disabled-detection coverage proving no
  metadata read or normalization occurs even when
  `Partition Sync Check.raise_on_drift` is true in
  `dbt-spark/tests/unit/test_session_correctness.py`

### Implementation for User Story 2

- [X] T019 [US2] Ensure `Partition Sync Check.detection_enabled` gates all
  metadata and normalization work according to
  `dbt-spark/specs/007-spark-partition-sync/data-model.md` in
  `dbt-spark/src/dbt/adapters/spark/impl.py`
- [X] T020 [US2] Implement warning continuation and raising failure according to
  `Partition Sync Check.raise_on_drift` in
  `dbt-spark/src/dbt/adapters/spark/impl.py`
- [X] T021 [US2] Ensure the drift diagnostic implements
  `Drift Diagnostic.Relation`,
  `Drift Diagnostic.Desired partition specification`, and
  `Drift Diagnostic.Existing partition specification` from
  `dbt-spark/specs/007-spark-partition-sync/data-model.md` in
  `dbt-spark/src/dbt/adapters/spark/impl.py`
- [X] T022 [US2] Run the User Story 2 focused tests and correct only exposed
  behavior gaps in `dbt-spark/tests/unit/test_session_correctness.py`

**Checkpoint**: Advisory and blocking modes are independently testable without
changing detection eligibility.

---

## Phase 5: User Story 3 - Preserve Incremental and Streaming Behavior (Priority: P3)

**Goal**: Evaluate only eligible existing targets while preserving microbatch
and active streaming-query boundaries.

**Independent Test**: Exercise new, existing, Iceberg, non-Iceberg, null-format,
microbatch, and active-streaming call paths in the macro fixtures.

### Tests for User Story 3

- [X] T023 [P] [US3] Add or update incremental existing-target and once-per-target
  microbatch guard coverage in
  `dbt-spark/tests/unit/test_microbatch_macros.py`
- [X] T024 [P] [US3] Add or update streaming existing-target timing and
  active-query preservation coverage in
  `dbt-spark/tests/unit/test_streaming_materialization.py`
- [X] T025 [P] [US3] Add or update null and non-Iceberg
  `Partition Sync Check.file_format` bypass coverage in
  `dbt-spark/tests/unit/test_session_correctness.py`

### Implementation for User Story 3

- [X] T026 [US3] Preserve existing-target-only incremental calls and the
  microbatch metadata claim guard in
  `dbt-spark/src/dbt/include/spark/macros/materializations/incremental/incremental.sql`
- [X] T027 [US3] Pass the raw configured format to the adapter and do not infer
  Iceberg from a missing value in
  `dbt-spark/src/dbt/include/spark/macros/materializations/streaming.sql`
- [X] T028 [US3] Ensure the streaming check runs before query reuse or start and
  never stops an active query on drift in
  `dbt-spark/src/dbt/include/spark/macros/materializations/streaming.sql`
- [X] T029 [US3] Ensure neither incremental nor streaming callers evolve, repair,
  recreate, or replace partition specifications in
  `dbt-spark/src/dbt/include/spark/macros/materializations/incremental/incremental.sql`
  and `dbt-spark/src/dbt/include/spark/macros/materializations/streaming.sql`
- [X] T030 [US3] Run the User Story 3 focused tests and correct only exposed
  call-site gaps in `dbt-spark/tests/unit/test_microbatch_macros.py` and
  `dbt-spark/tests/unit/test_streaming_materialization.py`

**Checkpoint**: All call-site guards and exclusions are independently
verifiable.

---

## Phase 6: Polish and Cross-Cutting Concerns

**Purpose**: Complete repository-facing validation and final consistency review.

- [X] T031 [P] Run the complete focused unit command in
  `dbt-spark/specs/007-spark-partition-sync/quickstart.md` from `dbt-spark/`
- [X] T032 Run local Spark/Iceberg metadata validation with the
  `local-spark-iceberg` environment described in
  `dbt-spark/specs/007-spark-partition-sync/quickstart.md`, or record it as not
  run with the missing prerequisite
- [X] T033 Run `hatch run code-quality` in `dbt-spark/` and fix only issues caused
  by this feature
- [X] T034 [P] Review implementation and tests against
  `dbt-spark/specs/007-spark-partition-sync/contracts/check-partition-sync.md`
- [X] T035 [P] Confirm user-facing change documentation uses the dbt-spark
  Changie workflow configured by `dbt-spark/.changie.yaml`, including
  `changie new` when an entry is required

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: No dependencies; starts immediately.
- **Foundational (Phase 2)**: Depends on Setup and blocks all user stories.
- **User Story 1 (Phase 3)**: Depends on Phase 2 and is the MVP.
- **User Story 2 (Phase 4)**: Depends on Phase 2 and may validate shared drift
  output after US1.
- **User Story 3 (Phase 5)**: Depends on Phase 2 and can proceed independently of
  US2 after shared checks are stable.
- **Polish (Phase 6)**: Depends on every desired story being complete.

### User Story Dependencies

- **US1**: No dependency on US2 or US3 after Phase 2.
- **US2**: Uses the US1 comparison result but remains independently testable.
- **US3**: Uses the adapter check contract while remaining independently
  testable through call-site fixtures.

### Parallel Opportunities

- T004-T006 can run across separate implementation and test files.
- US1 test T007 and T010 can run in parallel before implementation corrections.
- US2 test tasks T016-T018 run sequentially because they edit the same file.
- US3 tests T023-T025 can run in parallel.
- T031, T034, and T035 can run in parallel when they do not contend for files.

---

## Parallel Example: User Story 1

```bash
hatch run unit-tests -- tests/unit/test_partition_sync.py
hatch run unit-tests -- tests/unit/test_session_correctness.py
```

## Implementation Strategy

### MVP First

1. Complete Setup and Foundational phases.
2. Complete User Story 1.
3. Validate equivalent, drifted, unpartitioned, malformed, and case-sensitive
   cases independently.
4. Stop at the US1 checkpoint if only the core detection MVP is required.

### Incremental Delivery

1. Deliver US1 drift detection.
2. Add US2 advisory and blocking handling.
3. Add US3 incremental and streaming call-site preservation.
4. Complete focused, functional, and code-quality validation.

## Notes

- Every constrained field is implemented from
  `dbt-spark/specs/007-spark-partition-sync/data-model.md`.
- `[P]` means different files or non-conflicting work.
- `[US1]`, `[US2]`, and `[US3]` appear only in their user-story phases.
- If functional prerequisites are unavailable, record validation as not run;
  unit tests do not substitute for the functional result.
- T032 was attempted on 2026-11-30 but could not start because the local Iceberg
  REST service at `127.0.0.1:8181` was unavailable. The functional result is
  recorded as not run; focused unit validation and code quality passed.

---

description: "Task list for the Iceberg write-order feature"
---

# Tasks: Iceberg Write Order

**Input**: Design documents from `/specs/001-iceberg-write-order/`

**Prerequisites**: plan.md, spec.md, research.md, data-model.md, contracts/write-order.md, quickstart.md

**Organization**: Tasks are grouped by user story so each priority slice can be implemented and validated independently.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: Can run in parallel with other tasks in the same phase
- **[Story]**: Which user story this task belongs to
- Every task includes an exact repository-relative file path

## Phase 1: Setup (Shared Infrastructure)

- [x] T001 [P] Review the confirmed design and active implementation seams in dbt-spark/specs/spec-design-iceberg-write-order.md
- [x] T002 [P] Install or verify the dbt-spark write-order Hatch environment in dbt-spark/hatch.toml
- [x] T003 [P] Install the editable adapter for the detached write-order environment using `hatch run write-order-tests:pip install -e .`
- [x] T004 [P] Verify existing write-order unit and live test entry points in dbt-spark/tests/unit/test_write_order.py, dbt-spark/tests/unit/test_write_order_parse.py, and dbt-spark/tests/unit/test_write_order_live.py

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Shared contracts and metadata behavior that every user story depends on.

- [x] T005 Implement and verify the canonical Desired Write Order terms and omission/empty semantics in dbt-spark/src/dbt/adapters/spark/relation_configs/write_order.py; follow data-model.md `Desired Write Order.terms`
- [x] T006 Implement and verify normalized Sort Term fields and rules in dbt-spark/src/dbt/adapters/spark/relation_configs/write_order.py; follow data-model.md `Sort Term.column`, `Sort Term.direction`, `Sort Term.null placement`, and `Sort Term.transform`
- [x] T007 Implement and verify Current Write Order states and metadata sources in dbt-spark/src/dbt/adapters/spark/relation_configs/write_order.py; follow data-model.md `Current Write Order.state`, `Current Write Order.terms`, and `Current Write Order.source`
- [x] T008 Add or verify structured write-order state on Spark relations in dbt-spark/src/dbt/adapters/spark/relation.py; follow data-model.md `Target Relation.current_write_order`
- [x] T009 Add or verify `@available` adapter validation and synchronization entry points in dbt-spark/src/dbt/adapters/spark/impl.py
- [x] T010 Add or verify macro dispatch for write-order SQL materialization in dbt-spark/src/dbt/include/spark/macros/relations/write_order.sql
- [x] T011 Run the focused write-order unit suite before story work with `hatch run write-order-tests:unit-tests`

**Checkpoint**: Shared parser, metadata, adapter, and macro contracts are ready for independent user-story implementation.

---

## Phase 3: User Story 1 - Configure a New Ordered Table (Priority: P1) MVP

**Goal**: Create supported SQL and Python tables with ordered or unordered policy established before initial data insertion.

**Independent Test**: Run a SQL or Python table creation with ordered, omitted, and `[]` configurations, then verify authoritative metadata and data-write sequencing.

### Tests for User Story 1

- [x] T012 [P] [US1] Add creation normalization and policy-before-insertion assertions in dbt-spark/tests/unit/test_write_order.py
- [x] T013 [P] [US1] Add SQL/Python creation configuration retention checks in dbt-spark/tests/unit/test_write_order_parse.py
- [x] T014 [P] [US1] Add live format-v2/v3 SQL and Python creation checks in dbt-spark/tests/unit/test_write_order_live.py

### Implementation for User Story 1

- [x] T015 [US1] Verify config omission and explicit empty-list handling for data-model.md `Desired Write Order.terms` in dbt-spark/src/dbt/adapters/spark/impl.py
- [x] T016 [US1] Wire owned empty-target creation and policy synchronization before insert in dbt-spark/src/dbt/adapters/spark/relation_configs/write_order.py
- [x] T017 [US1] Wire new SQL target policy establishment into dbt-spark/src/dbt/include/spark/macros/relations/write_order.sql
- [x] T018 [US1] Wire new Python target policy establishment into dbt-spark/src/dbt/include/spark/macros/materializations/table.sql
- [x] T019 [US1] Keep internal staging relations from inheriting target policy in dbt-spark/src/dbt/include/spark/macros/materializations/table.sql
- [x] T020 [US1] Run the User Story 1 live and unit test subset from dbt-spark/tests/unit/test_write_order.py and dbt-spark/tests/unit/test_write_order_live.py

**Checkpoint**: New SQL and Python ordered/unordered table creation is independently testable.

---

## Phase 4: User Story 2 - Synchronize an Existing Incremental Table (Priority: P1)

**Goal**: Refresh, compare, and synchronize existing incremental target policy once before target DML.

**Independent Test**: Run repeat, changed, and cleared policies on an existing incremental target and verify no DDL for equivalent policy and ordered/unordered DDL only when required.

### Tests for User Story 2

- [x] T021 [P] [US2] Add synchronization outcome matrix tests for data-model.md `Synchronization Outcome` in dbt-spark/tests/unit/test_write_order.py
- [x] T022 [P] [US2] Add repeat-run, change, clearing, and microbatch live checks in dbt-spark/tests/unit/test_write_order_live.py
- [x] T023 [P] [US2] Add incremental macro guard and once-per-target checks in dbt-spark/tests/unit/test_microbatch_macros.py

### Implementation for User Story 2

- [x] T024 [US2] Implement fresh existing-target metadata comparison before DML in dbt-spark/src/dbt/adapters/spark/relation_configs/write_order.py
- [x] T025 [US2] Use normalized Desired/Current comparison rules for data-model.md `Synchronization Outcome` in dbt-spark/src/dbt/adapters/spark/relation_configs/write_order.py
- [x] T026 [US2] Wire existing-target synchronization before incremental DML in dbt-spark/src/dbt/include/spark/macros/materializations/incremental/incremental.sql
- [x] T027 [US2] Reuse the microbatch metadata guard and avoid repeated synchronization in dbt-spark/src/dbt/include/spark/macros/materializations/incremental/incremental.sql
- [x] T028 [US2] Run the User Story 2 unit, macro, and live test subset in dbt-spark/tests/unit/test_write_order.py, dbt-spark/tests/unit/test_microbatch_macros.py, and dbt-spark/tests/unit/test_write_order_live.py

**Checkpoint**: Existing incremental targets synchronize once and equivalent policies avoid redundant DDL.

---

## Phase 5: User Story 3 - Preserve Atomic Replacement Behavior (Priority: P1)

**Goal**: Preserve the old target on replacement failure and synchronize the final policy after successful replacement.

**Independent Test**: Inject replacement success and failure plus post-replacement ALTER failure and verify target, metadata, and error outcomes.

### Tests for User Story 3

- [x] T029 [P] [US3] Add atomic replacement success/failure and ownership tests in dbt-spark/tests/unit/test_write_order.py
- [x] T030 [US3] Add live full-refresh and table replacement checks in dbt-spark/tests/unit/test_write_order_live.py
- [x] T031 [US3] Add post-replacement synchronization failure assertions in dbt-spark/tests/unit/test_write_order_live.py

### Implementation for User Story 3

- [x] T032 [US3] Require and verify the atomic Iceberg Spark catalog for replacement targets in dbt-spark/src/dbt/adapters/spark/relation_configs/write_order.py
- [x] T033 [US3] Keep CREATE OR REPLACE and DataFrame V2 replacement atomic in dbt-spark/src/dbt/include/spark/macros/materializations/table.sql and dbt-spark/src/dbt/include/spark/macros/materializations/incremental/incremental.sql
- [x] T034 [US3] Synchronize desired policy only after successful replacement and refresh replacement metadata in dbt-spark/src/dbt/adapters/spark/relation_configs/write_order.py
- [x] T035 [US3] Report replacement-success-plus-sync-failure explicitly and leave the replacement present in dbt-spark/src/dbt/adapters/spark/relation_configs/write_order.py
- [x] T036 [US3] Run the User Story 3 replacement and cleanup test subset in dbt-spark/tests/unit/test_write_order.py and dbt-spark/tests/unit/test_write_order_live.py

**Checkpoint**: Replacement and full-refresh behavior preserves atomicity and reports post-replacement failures safely.

---

## Phase 6: User Story 4 - Reject Invalid or Unsupported Configuration (Priority: P2)

**Goal**: Reject invalid or incompatible configuration before target mutation while preserving unsupported-surface behavior when omitted.

**Independent Test**: Submit invalid values and unsupported surfaces and verify model-specific pre-mutation failures and unchanged omission behavior.

### Tests for User Story 4

- [x] T037 [P] [US4] Expand invalid-shape, malformed-term, expression, and duplicate tests in dbt-spark/tests/unit/test_write_order.py
- [x] T038 [P] [US4] Expand unsupported materialization and explicit-presence parse tests in dbt-spark/tests/unit/test_write_order_parse.py
- [x] T039 [P] [US4] Add unsupported runtime/format/extension live or simulated failures in dbt-spark/tests/unit/test_write_order_live.py

### Implementation for User Story 4

- [x] T040 [US4] Enforce list-of-terms shape, scalar/null, blank, malformed, transform, expression, and duplicate rules for data-model.md `Sort Term.column` and `Sort Term.transform` in dbt-spark/src/dbt/adapters/spark/relation_configs/write_order.py
- [x] T041 [US4] Distinguish omission from explicit empty configuration in dbt-spark/src/dbt/adapters/spark/impl.py
- [x] T042 [US4] Reject explicit configuration for unsupported runtime, format, views, ephemeral, streaming, snapshot, and non-Iceberg surfaces in dbt-spark/src/dbt/adapters/spark/impl.py
- [x] T043 [US4] Preflight identifiers and eligibility on an owned empty probe before target mutation in dbt-spark/src/dbt/adapters/spark/relation_configs/write_order.py
- [x] T044 [US4] Run the User Story 4 unit and parse test subset in dbt-spark/tests/unit/test_write_order.py and dbt-spark/tests/unit/test_write_order_parse.py

**Checkpoint**: Invalid and unsupported explicit configurations fail before target mutation.

---

## Phase 7: User Story 5 - Diagnose Metadata and Operation Failures (Priority: P2)

**Goal**: Keep unknown metadata distinct from unordered and surface metadata, ALTER, and cleanup failures actionably.

**Independent Test**: Feed ordered, unordered, incomplete, redacted, malformed, and unresolved metadata and inject ALTER/cleanup failures.

### Tests for User Story 5

- [x] T045 [US5] Add DESCRIBE ordered/unordered/unknown/redacted/malformed tests in dbt-spark/tests/unit/test_write_order.py
- [x] T046 [US5] Add authoritative raw-metadata field-ID and format-v2/v3 tests in dbt-spark/tests/unit/test_write_order.py
- [x] T047 [P] [US5] Add ALTER failure, cleanup failure, and ownership-changed live checks in dbt-spark/tests/unit/test_write_order_live.py

### Implementation for User Story 5

- [x] T048 [US5] Capture fresh DESCRIBE data into data-model.md `Current Write Order.state` and `Current Write Order.source` in dbt-spark/src/dbt/adapters/spark/relation_configs/write_order.py
- [x] T049 [US5] Read and parse authoritative Iceberg metadata without Spark JSON schema inference in dbt-spark/src/dbt/adapters/spark/relation_configs/write_order.py
- [x] T050 [US5] Never default data-model.md `Current Write Order.state=unknown` to unordered in dbt-spark/src/dbt/adapters/spark/relation_configs/write_order.py
- [x] T051 [US5] Verify operation ownership markers before cleanup and surface original plus cleanup failures in dbt-spark/src/dbt/adapters/spark/relation_configs/write_order.py
- [x] T052 [US5] Run the User Story 5 metadata and failure test subset in dbt-spark/tests/unit/test_write_order.py and dbt-spark/tests/unit/test_write_order_live.py

**Checkpoint**: Metadata and cleanup failures are explicit, ownership-safe, and never silently succeed.

---

## Phase 8: Polish & Cross-Cutting Concerns

- [x] T053 [P] Document the public `write_order` contract and lifecycle exception in dbt-spark/README.md
- [x] T054 [P] Verify or update the feature and Spark 4.1 compatibility changelog entries in dbt-spark/.changes/unreleased/Features-20261103-102012.yaml and dbt-spark/.changes/unreleased/Breaking Changes-20261126-write-order-spark-4.1.yaml
- [x] T055 [P] Verify all acceptance criteria are represented in dbt-spark/tests/unit/test_write_order.py and dbt-spark/tests/unit/test_write_order_live.py
- [x] T056 [P] Audit SQL identifier rendering and public contract examples against dbt-spark/specs/001-iceberg-write-order/contracts/write-order.md
- [x] T057 Confirm staging, grants, hooks, partitioning, properties, constraints, and incremental strategies remain unchanged in dbt-spark/src/dbt/include/spark/macros/materializations/table.sql, dbt-spark/src/dbt/include/spark/macros/materializations/incremental/incremental.sql, and dbt-spark/tests/unit/test_write_order_live.py
- [x] T058 Run `hatch run code-quality` from dbt-spark/
- [x] T059 Run `hatch run write-order-tests:test` from dbt-spark/
- [x] T060 Run the documented validation matrix in dbt-spark/specs/001-iceberg-write-order/quickstart.md and record exact Spark/Iceberg/catalog evidence
- [x] T061 Audit runtime-extension handling and credential-safe test configuration in dbt-spark/src/dbt/adapters/spark/relation_configs/write_order.py, dbt-spark/tests/unit/test_write_order_live.py, and dbt-spark/test.env.example
- [x] T062 Verify a policy-only synchronization leaves existing Iceberg data-file paths and the table format version unchanged in dbt-spark/tests/unit/test_write_order_live.py

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: Starts immediately and supplies the local write-order environment.
- **Foundational (Phase 2)**: Depends on Setup; blocks all user stories.
- **User Stories (Phases 3-7)**: Depend on Foundational completion. They may overlap only where tasks modify disjoint files; edits to shared implementation and test files must be integrated sequentially.
- **Polish (Phase 8)**: Depends on all required story phases.

### User Story Dependencies

- **User Story 1 (P1)**: Independent after Foundation; MVP.
- **User Story 2 (P1)**: Uses shared metadata and parser from Foundation; independent of US1.
- **User Story 3 (P1)**: Uses shared lifecycle manager and parser; independent of US1/US2 implementation.
- **User Story 4 (P2)**: Uses the shared parser and runtime compatibility foundation.
- **User Story 5 (P2)**: Uses shared structured metadata and relation state; independent of US1/US2/US3 implementation.

### Within Each User Story

- Add or expand tests before implementation changes.
- Shared data-model entities and adapter contracts precede macro and materialization integration.
- Core lifecycle behavior precedes story-specific edge-case validation.
- Run the focused story tests before moving to the next priority.

### Parallel Opportunities

- Phase 1 setup tasks can run concurrently.
- Foundational parser, relation metadata, adapter, and macro tasks can run in parallel after reviewing the design.
- Within each user-story phase, test tasks marked `[P]` can run concurrently only when they modify different files.
- US1, US2, US3, US4, and US5 can overlap after Phase 2 only for disjoint-file tasks; shared modules and test files require serialized edits.
- Documentation, changelog, audit, and test-matrix tasks in Phase 8 can run concurrently.

---

## Parallel Example: User Story 1

```text
T012 - Add creation normalization and policy-before-insertion assertions in tests/unit/test_write_order.py
T013 - Add SQL/Python creation configuration retention checks in tests/unit/test_write_order_parse.py
T014 - Add format-v2/v3 live creation checks in tests/unit/test_write_order_live.py
```

## Parallel Example: User Story 2

```text
T021 - Add synchronization outcome matrix tests in tests/unit/test_write_order.py
T022 - Add repeat/change/clear/microbatch live checks in tests/unit/test_write_order_live.py
T023 - Add incremental macro guard checks in tests/unit/test_microbatch_macros.py
```

---

## Implementation Strategy

### MVP First (User Story 1 Only)

1. Complete Phase 1 and Phase 2.
2. Complete Phase 3 for new-table creation.
3. Stop and validate SQL/Python creation, omission, `[]`, policy-before-insertion, and format-v2/v3 behavior.
4. Demonstrate the MVP before implementation of incremental synchronization or replacement failure coverage.

### Incremental Delivery

1. Foundation → shared parser, metadata, adapter, and macro dispatch.
2. Add US1 → independently testable new-target behavior.
3. Add US2 → independently testable existing-target synchronization.
4. Add US3 → independently testable replacement safety.
5. Add US4/US5 → independently testable validation and failure diagnostics.
6. Complete Phase 8 → documentation and certification evidence.

---

## Notes

- `[P]` tasks use different files or independent work and have no dependency on unfinished story tasks.
- All user-story implementation tasks include `[US1]` through `[US5]` labels.
- Constrained data-model fields are cited in their implementing tasks by exact `data-model.md` entity and field names.
- Live success is environment-dependent; missing prerequisites or skipped live tests must remain explicit blockers rather than certification evidence.

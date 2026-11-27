# Tasks: Spark Python Incremental Staging Location

**Input**: Design documents from `dbt-spark/specs/006-spark-python-staging-location/`

**Prerequisites**: [plan.md](./plan.md), [spec.md](./spec.md), [research.md](./research.md), [data-model.md](./data-model.md), [quickstart.md](./quickstart.md)

**Tests**: Included because the specification requires focused unit and functional validation.

**Organization**: Tasks are grouped by user story so each behavior can be implemented and validated independently.

## Phase 1: Setup

**Purpose**: Prepare the existing dbt-spark development and test environment; no new project scaffolding is required.

- [x] T001 Run `hatch run setup` from `dbt-spark/` and confirm the unit-test and local Spark Iceberg environments declared in `dbt-spark/hatch.toml` are available.

## Phase 2: Foundational

No new foundational code is required. Existing macros, Python writer, unit tests, and local Spark Iceberg test profile provide the shared infrastructure.

---

## Phase 3: User Story 1 - Run Incremental Python Models Without Storage Path Collisions (Priority: P1) 🎯 MVP

**Goal**: Ensure an existing Python incremental target can use physical staging at a distinct location and clean up staging after a successful run.

**Independent Test**: Run the macro unit test and the local Spark Iceberg functional test. A second incremental run must succeed, use different permanent and staging locations, preserve target data, and remove the physical staging relation.

### Tests for User Story 1

- [x] T002 [P] [US1] Add a macro regression case for alias-based permanent and default physical staging locations in `dbt-spark/tests/unit/test_macros.py`, asserting the permanent and staging location invariants in `data-model.md` (`Permanent Target Relation.location` and `Staging Relation.location`).
- [x] T003 [P] [US1] Extend `dbt-spark/tests/functional/adapter/test_python_incremental_staging_location.py` to run an existing target twice with physical Python staging and assert distinct catalog locations, correct incremental results, permanent target retention, and staging cleanup.

### Implementation for User Story 1

- [x] T004 [US1] Verify the physical Python staging write path in `dbt-spark/src/dbt/include/spark/macros/materializations/incremental/incremental.sql` and `dbt-spark/src/dbt/include/spark/macros/materializations/table.sql`; derive `Staging Relation.location` from the final relation as defined in `data-model.md`, preserve `Permanent Target Relation.identifier` as the model alias and `Permanent Target Relation.location` as `<location_root>/<model_alias>` per their `data-model.md` definitions, retain existing Iceberg and non-Iceberg clauses, and add no Spark queries or writes. The existing writer already passes the final relation; location selection is corrected in T008.

**Checkpoint**: The targeted macro and local Spark Iceberg tests pass for a default existing-target physical staging run.

---

## Phase 4: User Story 2 - Preserve Permanent, SQL, View, and Lifecycle Behavior (Priority: P2)

**Goal**: Keep behavior unchanged for permanent Python writes, SQL models, temporary-view staging, new targets, and full refreshes.

**Independent Test**: Run the compatibility assertions and existing dbt-spark SQL integration suite. Permanent Python paths remain alias-based; Python view staging and SQL incremental behavior remain unchanged; new-target and full-refresh paths do not use staging-specific paths.

### Compatibility Tests for User Story 2

- [ ] T005 [P] [US2] Add or strengthen compatibility assertions in `dbt-spark/tests/functional/adapter/test_python_incremental_staging_location.py` for alias-based permanent locations, temporary-view staging, no-root validation, and new-target/full-refresh behavior; run the configured SQL integration suite using `hatch run integration-tests` from `dbt-spark/` as defined in `dbt-spark/hatch.toml`.

  Compatibility assertions and the local SQL microbatch test pass. The configured integration suite remains unrun: its runner removes a stopped `dagger-engine-custom` container, which already exists in the shared environment.

**Checkpoint**: Compatibility coverage passes without changing the SQL writer or temporary-view lifecycle.

---

## Phase 5: User Story 3 - Follow Final and Batch-Specific Staging Names (Priority: P3)

**Goal**: Use the complete final physical staging identifier, including microbatch suffixes and supported custom identifiers.

**Independent Test**: Macro tests confirm default, microbatch-suffixed, and customized staging identifiers resolve to locations based on their complete final identifiers, while permanent paths remain alias-based.

### Tests for User Story 3

- [x] T006 [P] [US3] Add macro regression cases for microbatch-suffixed and customized final staging identifiers in `dbt-spark/tests/unit/test_macros.py`, asserting `Staging Relation.identifier` and `Staging Relation.location` follow the canonical definitions in `data-model.md`.

### Hook and Collision Tests for User Story 3

- [x] T007 [US3] Extend `dbt-spark/tests/functional/adapter/test_python_incremental_staging_location.py` with a test-only override of `spark_resolve_incremental_tmp_relation` that changes the staging schema and identifier; assert creation, location, strategy use, and cleanup follow the returned relation, and that returning the target identifier fails before staging creation without changing the target.

### Implementation for User Story 3

- [x] T008 [US3] Update `dbt-spark/src/dbt/include/spark/macros/adapters.sql` to derive `Staging Relation.location` from the complete supplied `Staging Relation.identifier` per their definitions in `data-model.md`; update `dbt-spark/src/dbt/include/spark/macros/materializations/incremental/incremental.sql` to reject a resolved `Staging Relation.identifier` equal to `Permanent Target Relation.identifier` before staging creation, as required by those canonical fields in `data-model.md`.

**Checkpoint**: All tested staging identifier forms resolve to distinct locations without changing the permanent target location.

---

## Phase 6: Polish & Cross-Cutting Validation

**Purpose**: Verify the full focused workflow and keep its instructions accurate.

- [x] T009 Run the unit and local Spark Iceberg functional commands in `dbt-spark/specs/006-spark-python-staging-location/quickstart.md` and update that guide with any corrected command or test-environment limitation.

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: No prerequisites; T001 prepares the existing test environments.
- **Foundational (Phase 2)**: No tasks; the repository already provides the required shared infrastructure.
- **User Story 1 (Phase 3)**: Starts after T001; T002 and T003 can run in parallel, then T004 implements the behavior they cover.
- **User Story 2 (Phase 4)**: Starts after User Story 1 so the compatibility tests exercise the completed location change.
- **User Story 3 (Phase 5)**: Starts after User Story 1; T006 and T007 establish unit and resolver-flow expectations before T008 changes location selection and validates collisions.
- **Polish (Phase 6)**: Starts after the desired user stories are complete.

### User Story Dependencies

- **User Story 1 (P1)**: Depends only on Setup. Delivers the distinct physical staging location as the MVP.
- **User Story 2 (P2)**: Depends on User Story 1 because its compatibility assertions verify that the P1 location change remains scoped.
- **User Story 3 (P3)**: Depends on User Story 1 because its naming cases extend the P1 staging-location behavior. It can proceed in parallel with User Story 2 after User Story 1.

### Parallel Opportunities

- T002 and T003 use different test files and can be implemented in parallel after T001.
- After T004, User Story 2's T005 and User Story 3's T006 can be implemented in parallel because they use different test files.
- After T005, User Story 3's T006 and T007 can run in parallel because they use different test files; both must precede T008.

## Parallel Example: User Story 1

```text
Task T002: Add macro regression coverage in dbt-spark/tests/unit/test_macros.py
Task T003: Add physical staging integration coverage in dbt-spark/tests/functional/adapter/test_python_incremental_staging_location.py
```

## Parallel Example: User Story 2

User Story 2 has one compatibility task. After T004 is complete, T005 can run in parallel with User Story 3's T006 because they modify different test files.

## Parallel Example: User Story 3

After T004, T006 can run in parallel with User Story 2's T005. Once T005 is complete, T006 and T007 can run in parallel; T008 must wait for both tests.

## Implementation Strategy

### MVP First (User Story 1)

1. Complete T001 to prepare the existing test environment.
2. Implement the US1 regression tests T002 and T003 in parallel.
3. Implement T004 after the expected behavior is captured.
4. Run both focused tests and verify the independent test criteria for US1.

### Incremental Delivery

1. Deliver US1 to prevent existing-target staging path collisions.
2. Add US2 compatibility coverage to ensure permanent, SQL, view, new-target, and full-refresh behavior remains unchanged.
3. Add US3 microbatch, custom-resolver, and collision coverage, then update location selection and fail safely for an identifier collision.
4. Complete T009 to verify and maintain the documented validation workflow.

## Notes

- Every task uses the required checkbox, sequential task ID, story label when applicable, and an exact repository path.
- `[P]` appears only on tasks that can work independently on different files.
- No constrained schema fields are introduced; tasks that implement location invariants cite their canonical `Entity.field` definitions in `data-model.md`.

# Tasks: Spark V2 Relation Listing

**Input**: Design documents from `/specs/010-spark-v2-relation-listing/`

**Prerequisites**: plan.md, spec.md, research.md, data-model.md, contracts/relation-listing-contract.md, quickstart.md

**Tests**: The specification requires unit and live validation for dispatch, fallback, missing-object handling, metadata, and rendering.

**Organization**: Tasks are grouped by user story so each behavior can be implemented and validated independently.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: Can run in parallel (different files, no dependencies)
- **[Story]**: Which user story this task belongs to (`US1`, `US2`, `US3`)
- Include exact file paths in descriptions

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Establish the implementation and validation baseline

- [X] T001 Inspect the behavior flag and dispatch implementation in dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T002 Inspect existing relation-listing unit coverage in dbt-spark/tests/unit/test_adapter.py
- [X] T003 Inspect existing session-correctness unit coverage in dbt-spark/tests/unit/test_session_correctness.py
- [X] T004 Inspect opt-in live Iceberg listing coverage in dbt-spark/tests/functional/adapter/test_iceberg_listing.py

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Establish the shared contract that every user story depends on

**CRITICAL**: No user story work should begin until these contract checks are complete

- [X] T005 Verify the flag defaults and fast-listing gate in dbt-spark/src/dbt/adapters/spark/impl.py against `ListingConfiguration.use_v2_relation_listing` and `ListingConfiguration.iceberg_listing_fast` in dbt-spark/specs/010-spark-v2-relation-listing/data-model.md
- [X] T006 Verify the `ListingSelection` dispatch matrix in dbt-spark/specs/010-spark-v2-relation-listing/data-model.md and dbt-spark/specs/010-spark-v2-relation-listing/contracts/relation-listing-contract.md against dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T007 Verify shared missing-object message sets and runtime error propagation in dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T008 Verify relation identity and rendering rules from the Relation section in dbt-spark/specs/010-spark-v2-relation-listing/data-model.md against dbt-spark/src/dbt/adapters/spark/impl.py and dbt-spark/src/dbt/adapters/spark/relation.py

**Checkpoint**: Shared listing contract and existing implementation baseline are established

---

## Phase 3: User Story 1 - Select Reliable Relation Discovery (Priority: P1) MVP

**Goal**: The adapter selects fast, regular V2, or V1 listing from the behavior settings and table-only mode exactly as specified.

**Independent Test**: Run the dispatch matrix tests with all setting/eligibility combinations and table-only mode, and confirm exactly one documented path is called.

### Tests for User Story 1

- [X] T009 [P] [US1] Add or verify dispatch matrix coverage and verify that changing listing preferences does not change table-format version selection in dbt-spark/tests/unit/test_adapter.py
- [X] T010 [US1] Add or verify table-only dispatch coverage in dbt-spark/tests/unit/test_adapter.py according to `ListingConfiguration.table_only_mode` in dbt-spark/specs/010-spark-v2-relation-listing/data-model.md
- [X] T011 [P] [US1] Add or verify live regular/fast identity comparison plus absent-catalog and quoted-name scenarios, including quote and include policies, in dbt-spark/tests/functional/adapter/test_iceberg_listing.py; report unsupported environments as unverified, not passed (tests collected; local Iceberg REST catalog unavailable, so live behavior remains unverified)

### Implementation for User Story 1

- [X] T012 [US1] Verify and, only if needed, correct dispatch in dbt-spark/src/dbt/adapters/spark/impl.py according to `ListingConfiguration.use_v2_relation_listing`, `ListingConfiguration.iceberg_listing_fast`, and `ListingConfiguration.catalog_eligibility` in dbt-spark/specs/010-spark-v2-relation-listing/data-model.md
- [X] T013 [US1] Preserve table-only dispatch in dbt-spark/src/dbt/adapters/spark/impl.py according to `ListingConfiguration.table_only_mode` in dbt-spark/specs/010-spark-v2-relation-listing/data-model.md
- [X] T014 [US1] Run the US1 dispatch and table-only unit tests from dbt-spark/specs/010-spark-v2-relation-listing/quickstart.md

**Checkpoint**: User Story 1 independently confirms every preferred discovery-path selection

---

## Phase 4: User Story 2 - Recover Safely from Unsupported Discovery Methods (Priority: P1)

**Goal**: Unsupported discovery methods fall back only for established compatibility messages and all unrelated failures propagate.

**Independent Test**: Mock recognized V2/V1 fallback messages and unrelated permission, identifier, and runtime failures; verify exact fallback counts and propagation.

### Tests for User Story 2

- [X] T015 [P] [US2] Add or verify regular V2 fallback tests for case-insensitive `"not supported"` and case-sensitive `"UNSUPPORTED_"` in dbt-spark/tests/unit/test_session_correctness.py
- [X] T016 [US2] Add or verify debug-fallback and exactly-one-attempt coverage for regular V2 fallback in dbt-spark/tests/unit/test_session_correctness.py
- [X] T017 [US2] Add or verify V1 fallback coverage for the unsupported-v2-tables message in dbt-spark/tests/unit/test_session_correctness.py
- [X] T018 [US2] Add or verify propagation tests for permission, invalid identifier, and unrelated runtime failures in dbt-spark/tests/unit/test_session_correctness.py

### Implementation for User Story 2

- [X] T019 [US2] Narrow regular V2 fallback to the established compatibility conditions and debug logging in dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T020 [US2] Preserve the exact V1-to-regular-V2 fallback condition and propagate unexpected fallback failures in dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T021 [US2] Ensure each accepted fallback is attempted once and is not repeated for unrelated errors in dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T022 [US2] Run the fallback and propagation cases in dbt-spark/tests/unit/test_adapter.py and dbt-spark/tests/unit/test_session_correctness.py; confirm zero unrelated fallback attempts

**Checkpoint**: User Story 2 independently confirms narrow fallback and error propagation

---

## Phase 5: User Story 3 - Preserve Namespace and Relation Identity (Priority: P1)

**Goal**: Missing objects become predictable empty results or explicit errors while surviving relations and identifier identities remain intact.

**Independent Test**: Exercise missing schemas, missing relations, disappeared relations, empty DESCRIBE metadata, absent catalogs, and quoted identifiers.

### Tests for User Story 3

- [X] T023 [US3] Add or verify missing-schema and missing-table/view tests at regular, fast, V1-to-V2 fallback, and table-only describe boundaries in dbt-spark/tests/unit/test_adapter.py and dbt-spark/tests/unit/test_session_correctness.py against dbt-spark/specs/010-spark-v2-relation-listing/contracts/relation-listing-contract.md
- [X] T024 [US3] Add or verify disappeared-relation tests that preserve sibling relations in dbt-spark/tests/unit/test_session_correctness.py
- [X] T025 [US3] Add or verify empty-DESCRIBE and permission-failure tests that remain explicit failures in dbt-spark/tests/unit/test_session_correctness.py
- [X] T026 [US3] Add or verify absent-catalog and quoted/punctuation identifier rendering tests in dbt-spark/tests/unit/test_session_correctness.py

### Implementation for User Story 3

- [X] T027 [US3] Verify and, only if needed, correct relation construction in dbt-spark/src/dbt/adapters/spark/impl.py according to `Relation.database`, `Relation.quote_policy`, `Relation.include_policy`, and `Relation.type` in dbt-spark/specs/010-spark-v2-relation-listing/data-model.md
- [X] T028 [US3] Preserve path-specific missing-object outcomes in dbt-spark/src/dbt/adapters/spark/impl.py according to dbt-spark/specs/010-spark-v2-relation-listing/contracts/relation-listing-contract.md
- [X] T029 [US3] Omit only disappeared relations and raise explicitly for empty metadata in dbt-spark/src/dbt/adapters/spark/impl.py according to the ListingOutcome table in dbt-spark/specs/010-spark-v2-relation-listing/data-model.md
- [X] T030 [US3] Run US3 unit tests and, if enabled, the live relation identity scenarios in dbt-spark/tests/functional/adapter/test_iceberg_listing.py (live catalog unavailable; live behavior remains unverified)

**Checkpoint**: User Story 3 independently confirms accurate identities and predictable failures

---

## Phase 6: Polish & Cross-Cutting Concerns

**Purpose**: Final verification across all stories

- [X] T031 [P] Update behavior flag documentation or descriptions if implementation verification reveals drift in dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T032 [P] Add a changelog fragment for user-facing description changes in dbt-spark/.changes/unreleased/ (no runtime behavior change)
- [X] T033 Run the focused unit suite `cd dbt-spark && hatch run unit-tests -- tests/unit/test_adapter.py tests/unit/test_session_correctness.py -n 0` (142 passed)
- [X] T034 Run dbt-spark code quality `cd dbt-spark && hatch run code-quality`
- [ ] T035 Run opt-in live validation only when its environment is available using dbt-spark/specs/010-spark-v2-relation-listing/quickstart.md (blocked: local Iceberg REST catalog unavailable)
- [X] T036 Review the final diff in dbt-spark/src/dbt/adapters/spark/impl.py and dbt-spark/tests/ for accidental broad fallbacks, provider inference, identity loss, or credential exposure

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: No dependencies; can start immediately
- **Foundational (Phase 2)**: Depends on Setup; blocks all user stories
- **User Stories (Phases 3-5)**: Depend on Foundational and are independently testable; serialize edits to shared files across stories
- **Polish (Phase 6)**: Depends on all desired user stories

### User Story Dependencies

- **US1 (P1)**: No dependency on US2 or US3 after the foundation is complete
- **US2 (P1)**: Uses the shared dispatch and relation listing boundary but remains independently testable
- **US3 (P1)**: Reuses listing output and error boundaries but remains independently testable

### Within Each User Story

- Add or update tests first; confirm new tests fail if they expose missing behavior, or pass if the behavior already exists
- Implement or correct shared adapter behavior
- Run the story-focused unit tests
- Complete each story checkpoint before considering that story finished

---

## Parallel Execution Examples

### User Story 1

- T009 dispatch matrix and table-format tests can run alongside T011 live identity validation; T010 shares T009's file and must follow it

### User Story 2

- T015–T018 share a unit test file and must be serialized

### User Story 3

- T023–T026 share unit test files and must be serialized; no parallel edit opportunity is identified within this story

---

## Implementation Strategy

### MVP First (User Story 1 Only)

1. Complete Phase 1 setup
2. Complete Phase 2 foundational contract checks
3. Complete Phase 3 user story 1
4. Stop and validate dispatch, table-only behavior, and live identity independently

### Incremental Delivery

1. Add or verify US1 dispatch
2. Add or verify US2 narrow fallbacks
3. Add or verify US3 identity and failure handling
4. Run final focused unit, code-quality, and opt-in live validation

## Notes

- `[P]` tasks within a phase operate on different files; serialize edits that overlap across phases
- `[US1]`, `[US2]`, and `[US3]` labels map tasks to the three specification user stories
- Constrained `ListingConfiguration` fields are cited in T012 and T013; constrained `Relation` fields are cited in T027
- Commit after each task or logical group
- Stop at each checkpoint to validate the story independently

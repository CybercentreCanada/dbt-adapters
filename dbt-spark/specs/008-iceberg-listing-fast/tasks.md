# Tasks: Iceberg Listing Fast Mode

**Input**: Design documents from `/specs/008-iceberg-listing-fast/`

**Prerequisites**: plan.md, spec.md, research.md, data-model.md, contracts/listing-contract.md, quickstart.md

**Tests**: The specification requires unit and live validation for dispatch, eligibility, cache behavior, listing output, metadata, and errors.

**Organization**: Tasks are grouped by user story so each behavior can be implemented and validated independently.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: Can run in parallel (different files, no dependencies)
- **[Story]**: User story this task belongs to (US1, US2, US3)
- Include exact file paths in descriptions

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Establish the existing feature's validation baseline

- [X] T001 Inspect current Iceberg fast-listing behavior and confirm baseline in dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T002 Review existing unit coverage in dbt-spark/tests/unit/test_adapter.py and dbt-spark/tests/unit/test_session_correctness.py
- [X] T003 Review existing live comparison coverage in dbt-spark/tests/functional/adapter/test_iceberg_listing.py

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Establish shared behavior contract data and test helpers before story work

**CRITICAL**: No user story implementation is valid until these prerequisites are complete

- [X] T004 [P] Verify the `iceberg_listing_fast` default and `use_v2_relation_listing` dispatch contract in dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T005 [P] Verify shared `Catalog Classification.cache key` is `(SparkSession, catalog)` and that negative/positive results are both cached according to data-model.md `Catalog Classification.session/catalog/result/cache key/state`
- [X] T006 Verify shared namespace row handling for `Namespace Listing Row.namespace/relation_name/is_temporary` in data-model.md
- [X] T007 Verify shared returned relation fields and identity rules in data-model.md `Returned Relation.database/schema/identifier/quote_policy/include_policy/type/is_iceberg/is_delta/is_hudi/information`

**Checkpoint**: Foundation is ready; user story phases can proceed independently

---

## Phase 3: User Story 1 - Discover Iceberg Relations Efficiently (Priority: P1) MVP

**Goal**: Eligible Spark session catalogs discover persistent tables and views with exactly two namespace queries and no per-relation describe calls.

**Independent Test**: Run fast-listing unit tests for 0, 1, and 1,000 rows and confirm exactly two namespace queries, correct view deduplication, and temporary-row exclusion.

### Tests for User Story 1

- [X] T008 [US1] Verify constant-query-count tests for 0, 1, and 1,000 rows in dbt-spark/tests/unit/test_adapter.py
- [X] T009 [US1] Verify temporary-row and persistent-view deduplication tests in dbt-spark/tests/unit/test_adapter.py
- [X] T010 [P] [US1] Verify live table/view/temporary-view identity coverage in dbt-spark/tests/functional/adapter/test_iceberg_listing.py

### Implementation for User Story 1

- [X] T011 [US1] Verify the fast namespace listing path in dbt-spark/src/dbt/adapters/spark/impl.py using `Namespace Listing Row.namespace/relation_name/is_temporary` from data-model.md
- [X] T012 [US1] Verify returned relation construction preserves `Returned Relation.database/schema/identifier/quote_policy/include_policy/type/is_iceberg/is_delta/is_hudi/information` from data-model.md
- [X] T013 [US1] Verify persistent views are returned once and colliding table rows are removed in dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T014 [US1] Run the US1-focused unit tests and quickstart validation command from dbt-spark/specs/008-iceberg-listing-fast/quickstart.md

**Checkpoint**: User Story 1 is independently functional and produces complete constant-query relation discovery

---

## Phase 4: User Story 2 - Preserve Regular Listing Outside Eligible Catalogs (Priority: P1)

**Goal**: Fast listing applies only to confirmed local Iceberg-only Spark catalogs and leaves regular listing available everywhere else.

**Independent Test**: Test the dispatch matrix and catalog-detection cache across session/remote, Iceberg/mixed/custom, and flag-enabled/disabled combinations.

### Tests for User Story 2

- [X] T015 [US2] Verify dispatch matrix tests for V2, fast flag, and catalog eligibility in dbt-spark/tests/unit/test_adapter.py
- [X] T016 [US2] Verify exact catalog class, JVM fallback, concurrency, cache isolation, and retry tests in dbt-spark/tests/unit/test_adapter.py
- [X] T017 [US2] Verify remote-connection and programming-error tests in dbt-spark/tests/unit/test_adapter.py
- [X] T018 [US2] Verify current-catalog resolution tests in dbt-spark/tests/unit/test_adapter.py

### Implementation for User Story 2

- [X] T019 [US2] Enforce both behavior flags for fast dispatch, including table-only mode, in dbt-spark/src/dbt/adapters/spark/impl.py according to contracts/listing-contract.md and `Iceberg Listing Fast Setting.name/default/relationship` in data-model.md
- [X] T020 [US2] Verify catalog detection and `Catalog Classification.cache key/state` handling in dbt-spark/src/dbt/adapters/spark/impl.py using data-model.md `Catalog Classification.session/catalog/result/cache key/state`
- [X] T021 [US2] Verify model/configuration inference is not used and remote/custom/mixed catalogs are ineligible in dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T022 [US2] Run the US2-focused unit tests and confirm regular-listing fallback behavior

**Checkpoint**: User Story 2 is independently functional and no ineligible catalog uses fast listing

---

## Phase 5: User Story 3 - Keep Metadata and Errors Predictable (Priority: P2)

**Goal**: Deferred metadata remains available on demand and all fast-listing failures remain visible with missing-schema handled explicitly.

**Independent Test**: Request columns for a fast-listed relation and verify missing-schema handling and propagation of permission or unsupported-view failures.

### Tests for User Story 3

- [X] T023 [US3] Verify on-demand column metadata tests for table and view relations in dbt-spark/tests/unit/test_adapter.py
- [X] T024 [US3] Verify missing-schema tests for both namespace queries in dbt-spark/tests/unit/test_adapter.py
- [X] T025 [US3] Verify permission and unsupported-view propagation tests in dbt-spark/tests/unit/test_adapter.py

### Implementation for User Story 3

- [X] T026 [US3] Verify empty fast-listing `Returned Relation.information` and on-demand column discovery paths according to data-model.md
- [X] T027 [US3] Verify missing-schema recognition for table and view namespace queries in dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T028 [US3] Verify permission, unsupported-view, and other execution failures propagate without regular-listing fallback in dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T029 [US3] Run US3-focused unit tests; live metadata validation was not enabled (`DBT_RUN_ICEBERG_LISTING_TESTS` is unset)

**Checkpoint**: User Story 3 is independently functional and metadata/error behavior matches the contract

---

## Phase 6: Polish & Cross-Cutting Concerns

**Purpose**: Final verification across all stories

- [X] T030 [P] Verify existing behavior flag documentation in dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T031 [P] Add bug-fix changelog fragment in dbt-spark/.changes/unreleased/Fixes-20261130-spark-table-only-listing.yaml
- [X] T032 Run targeted unit suite `cd dbt-spark && hatch run unit-tests -- tests/unit/test_adapter.py tests/unit/test_session_correctness.py`
- [X] T033 Run dbt-spark code quality `cd dbt-spark && hatch run code-quality`
- [X] T034 Skip live Iceberg listing because `DBT_RUN_ICEBERG_LISTING_TESTS` is disabled
- [X] T035 Review final diff for accidental provider inference, regular-listing fallback changes, or credential/data exposure

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: No dependencies; can start immediately
- **Foundational (Phase 2)**: Depends on Setup; blocks all user stories
- **User Stories (Phases 3-5)**: Depend on Foundational; US1, US2, and US3 are independently testable
- **Polish (Phase 6)**: Depends on all desired user stories

### User Story Dependencies

- **US1 (P1)**: No dependency on US2 or US3 after foundation
- **US2 (P1)**: May integrate with US1 dispatch but remains independently testable
- **US3 (P2)**: Reuses US1 relation output but can be tested independently for metadata and errors

### Within Each User Story

- Add or update tests first and confirm any missing behavior fails
- Implement shared adapter behavior next
- Run the story-focused tests
- Complete the story checkpoint before moving to the next story

---

## Parallel Execution Examples

### User Story 1

- T008 constant-query tests
- T009 temporary/view deduplication tests
- T010 live listing comparison test

### User Story 2

- T015 dispatch tests
- T016 catalog cache tests
- T017 remote/error tests
- T018 current-catalog tests

### User Story 3

- T023 on-demand metadata tests
- T024 missing-schema tests
- T025 error propagation tests

---

## Implementation Strategy

### MVP First (User Story 1)

1. Complete Setup and Foundational phases
2. Complete US1 tests and implementation
3. Run US1 quickstart validation
4. Stop and validate the constant-query relation discovery increment

### Incremental Delivery

1. Add US1 fast listing
2. Add US2 eligibility and regular fallback
3. Add US3 metadata and error guarantees
4. Run final unit, code-quality, and opt-in live validation

## Notes

- [P] tasks operate on different files or independent test areas
- Every user story phase includes independently testable criteria
- Tasks reference canonical constraints with exact `data-model.md` entity/field names
- Commit after each task or logical group

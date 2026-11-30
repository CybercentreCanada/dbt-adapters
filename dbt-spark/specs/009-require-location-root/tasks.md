---

description: "Task list for requiring explicit Spark storage locations"
---

# Tasks: Require Explicit Spark Storage Locations

**Input**: Design documents from `specs/009-require-location-root/`

**Prerequisites**: plan.md, spec.md, research.md, data-model.md, contracts/, quickstart.md

**Tests**: Requested by the specification's acceptance matrix and success criteria.

**Organization**: Tasks are grouped by user story so each priority can be implemented and validated independently.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: Parallelizable because the task uses different files and has no incomplete dependency.
- **[Story]**: Maps to User Story 1, 2, or 3.
- Every task includes an exact repository path or a command rooted in `dbt-spark/`.

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Establish the current baseline and reusable test fixtures.

- [X] T001 Run the focused baseline suite in `dbt-spark/tests/unit/test_macros.py` with `hatch run unit-tests -- tests/unit/test_macros.py -v` from `dbt-spark/` and record any pre-existing failures before editing.
- [X] T002 [P] Review the active flag registration in `dbt-spark/src/dbt/adapters/spark/impl.py` and the caller map in `dbt-spark/specs/009-require-location-root/research.md` to confirm the implementation remains limited to dbt-spark.
- [X] T003 [P] Review the validation contract in `dbt-spark/specs/009-require-location-root/contracts/location-contract.md` and the canonical constraints in `dbt-spark/specs/009-require-location-root/data-model.md` before modifying tests or macros.

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Add one shared test capability for the behavior matrix without changing materialization-specific policy.

- [X] T004 Add reusable SQL and Python location-helper invocation support to `dbt-spark/tests/unit/test_macros.py`, including explicit control of missing versus null `location_root`, the behavior-flag value, model alias, file format, and optional target relation.
- [X] T005 Refactor only the location-related test fixtures in `dbt-spark/tests/unit/test_macros.py` so SQL and Python assertions can use the shared matrix without duplicating Jinja environment setup.

**Checkpoint**: The shared helper matrix can exercise all specified inputs before any user story implementation.

---

## Phase 3: User Story 1 - Require an Explicit Location by Default (Priority: P1) 🎯 MVP

**Goal**: Make missing or null roots fail clearly at helper-render time by default, while a disabled flag permits provider-managed placement.

**Independent Test**: Run the location macro tests and verify enabled missing/null roots raise with the alias and both remedies, while disabled missing/null roots emit no explicit location.

### Tests for User Story 1

- [X] T006 [US1] Add parameterized SQL helper tests in `dbt-spark/tests/unit/test_macros.py` for `Location Requirement Flag.Type`, `Location Requirement Flag.Default`, `Location Requirement Flag.Scope`, and `Storage Location Root.Absence states` in `dbt-spark/specs/009-require-location-root/data-model.md`, proving missing and null roots fail by default.
- [X] T007 [US1] Add or refine parameterized Python helper tests in `dbt-spark/tests/unit/test_macros.py` for `Location Requirement Flag.Default` and `Model Alias.Name` in `dbt-spark/specs/009-require-location-root/data-model.md`, asserting that the error names the model alias and both corrective options.
- [X] T008 [US1] Add parameterized SQL and Python opt-out tests in `dbt-spark/tests/unit/test_macros.py` for `Storage Location Root.Accepted configured form` and `Storage Location Root.Absence states` in `dbt-spark/specs/009-require-location-root/data-model.md`, proving disabled missing/null roots emit no location assignment.

### Implementation for User Story 1

- [X] T009 [US1] Adjust the `require_location_root` registration in `dbt-spark/src/dbt/adapters/spark/impl.py` only if T006 disproves `Location Requirement Flag.Type`, `Location Requirement Flag.Default`, or `Location Requirement Flag.Scope` as defined in `dbt-spark/specs/009-require-location-root/data-model.md`.
- [X] T010 [US1] Adjust `spark__location_clause` in `dbt-spark/src/dbt/include/spark/macros/adapters.sql` only if tests fail the `Storage Location Root.Accepted configured form`, `Storage Location Root.Absence states`, `Storage Location Root.Scope`, or `Storage Location Root.Validation rules` constraints in `dbt-spark/specs/009-require-location-root/data-model.md`; preserve `Model Alias.Name`, `Permanent Target Location.Identifier basis`, and `Location Request.Outputs` from that data model.
- [X] T011 [US1] Adjust `python__location_clause` in `dbt-spark/src/dbt/include/spark/macros/adapters.sql` only if tests fail the `Storage Location Root.Accepted configured form`, `Storage Location Root.Absence states`, `Storage Location Root.Scope`, or `Storage Location Root.Validation rules` constraints in `dbt-spark/specs/009-require-location-root/data-model.md`; preserve `Model Alias.Name`, `Physical Staging Relation Location.Identifier basis`, and `Location Request.Outputs` from that data model.
- [X] T012 [US1] Run `hatch run unit-tests -- tests/unit/test_macros.py -v` from `dbt-spark/` and confirm every US1 acceptance scenario passes independently.

**Checkpoint**: Default enforcement and opt-out behavior are independently complete and testable.

---

## Phase 4: User Story 2 - Preserve Configured and Staging Locations (Priority: P2)

**Goal**: Preserve explicit permanent and physical-staging derivation across flag settings without adding path validation or normalization.

**Independent Test**: Render configured permanent and staging locations under both flag values and verify the permanent alias, final staging identifier, empty-string, trailing-slash, Iceberg, and non-Iceberg contracts.

### Tests for User Story 2

- [X] T013 [US2] Add parameterized configured-root tests in `dbt-spark/tests/unit/test_macros.py` for `Storage Location Root.Accepted configured form` and `Storage Location Root.Validation rules` in `dbt-spark/specs/009-require-location-root/data-model.md`, covering normal, empty, and trailing-slash strings under both flag values.
- [X] T014 [US2] Add permanent and staging identifier assertions in `dbt-spark/tests/unit/test_macros.py` for `Permanent Target Location.Identifier basis` and `Physical Staging Relation Location.Identifier basis` in `dbt-spark/specs/009-require-location-root/data-model.md`, including relation objects, qualified strings, temporary suffixes, microbatch suffixes, and custom identifiers.
- [X] T015 [US2] Add Iceberg and non-Iceberg output assertions in `dbt-spark/tests/unit/test_macros.py` for `Location Request.Outputs` in `dbt-spark/specs/009-require-location-root/data-model.md`, verifying table-property versus writer-option assignment and no change to SQL output.
- [ ] T016 [P] [US2] Extend `dbt-spark/tests/functional/adapter/test_python_incremental_staging_location.py` to verify that an inherited project model `location_root` is used by default and permanent and physical-staging locations remain distinct across repeated incremental runs and cleanup.
- [X] T017 [P] [US2] Extend `dbt-spark/tests/unit/test_write_order_parse.py` to parse a temporary dbt project with inherited `models:` and `seeds:` `+location_root` defaults plus resource-specific overrides, then assert the effective model and seed values in the manifest config.

### Implementation for User Story 2

- [X] T018 [US2] Adjust Python target-relation handling in `dbt-spark/src/dbt/include/spark/macros/adapters.sql` only where T014 fails, preserving `Physical Staging Relation Location.Identifier basis` and direct `<root>/<identifier>` concatenation as defined in `dbt-spark/specs/009-require-location-root/data-model.md`.
- [X] T019 [US2] Adjust Python writer location handling in `dbt-spark/src/dbt/include/spark/macros/materializations/table.sql` only where T015 fails, retaining `Location Request.Outputs` from `dbt-spark/specs/009-require-location-root/data-model.md` and the Iceberg table-property/non-Iceberg option distinction.
- [ ] T020 [US2] Run `hatch run unit-tests -- tests/unit/test_macros.py tests/unit/test_write_order_parse.py -v` and the targeted physical-staging cases in `dbt-spark/tests/functional/adapter/test_python_incremental_staging_location.py` from `dbt-spark/`, confirming configured-root and configuration-inheritance compatibility independently.

**Checkpoint**: Configured and staging location behavior is preserved for both flag values and all relation identifiers.

---

## Phase 5: User Story 3 - Apply Consistent Behavior Across Creation Paths (Priority: P3)

**Goal**: Verify table, seed, write-order, streaming, and staging callers consistently use the shared helper boundary.

**Independent Test**: Exercise each caller's configured, missing-root, and helper-bypass behavior through focused unit rendering and existing local integration coverage.

### Tests for User Story 3

- [X] T021 [US3] Add caller assertions in `dbt-spark/tests/unit/test_macros.py` proving permanent table and seed rendering consume the SQL location helper contract and temporary-view creation bypasses it.
- [X] T022 [P] [US3] Add location-caller assertions in `dbt-spark/tests/unit/test_streaming_materialization.py` proving new streaming targets request the Python helper and existing targets retain their prior non-creation path.
- [X] T023 [US3] Add a focused write-order location test in `dbt-spark/tests/unit/test_macros.py` that invokes `spark__materialize_write_order_sql`, asserts the configured location clause reaches the write-order adapter call, and verifies enabled-missing-root failure versus disabled-missing-root omission; also assert `python__location_clause` derives the Python write-order target location from its final relation identifier. Do not rely on parse-only coverage.
- [X] T024 [US3] Extend `dbt-spark/tests/unit/test_macros.py` to cover `Location Request.Inputs` and `Location Request.Outputs` in `dbt-spark/specs/009-require-location-root/data-model.md` at the table and Python writer boundaries, including compilation-time enforcement before later runtime branch selection.

### Implementation for User Story 3

- [X] T025 [US3] Adjust `dbt-spark/src/dbt/include/spark/macros/materializations/seed.sql` only if T021 shows the seed path does not use `location_clause()`.
- [X] T026 [US3] Adjust `dbt-spark/src/dbt/include/spark/macros/relations/write_order.sql` only if T023 shows the write-order path does not use the shared SQL location contract.
- [X] T027 [US3] Adjust `dbt-spark/src/dbt/include/spark/macros/materializations/streaming.sql` only if T022 shows new-target streaming initialization does not request the Python location helper.
- [X] T028 [US3] Adjust `dbt-spark/src/dbt/include/spark/macros/materializations/table.sql` only if T024 shows a caller bypasses or duplicates the shared Python location policy.
- [X] T029 [US3] Run `hatch run unit-tests -- tests/unit/test_macros.py tests/unit/test_streaming_materialization.py tests/unit/test_write_order_parse.py -v` from `dbt-spark/` and confirm all supported creation paths satisfy the same location matrix.

**Checkpoint**: All location-bearing creation paths are consistent and helper-bypass paths remain unchanged.

---

## Phase 6: Polish & Cross-Cutting Concerns

**Purpose**: Validate user-facing documentation, compatibility, and repository quality gates.

- [X] T030 [P] Update the flag documentation in `dbt-spark/README.md` if the implementation or tests establish wording differences around helper-render boundaries, empty strings, or provider-managed placement.
- [X] T031 [P] Update `dbt-spark/specs/009-require-location-root/quickstart.md` so every validation command exactly matches the completed focused and functional test coverage.
- [ ] T032 Run the local Spark Iceberg command from `dbt-spark/specs/009-require-location-root/quickstart.md` and confirm physical staging, cleanup, and managed-placement fixture behavior in `dbt-spark/tests/functional/adapter/test_python_incremental_staging_location.py`.
- [X] T033 Run `hatch run code-quality` from `dbt-spark/` and fix only errors caused by this feature.
- [X] T034 Review `git diff` for `dbt-spark/` to verify no path normalization, authorization checks, storage probes, relocation logic, credentials, or unrelated module changes were introduced.
- [X] T035 Create a user-facing changelog fragment with `changie new` in `dbt-spark/.changes/` if implementation changes runtime behavior or closes a user-visible bug.

---

## Dependencies & Execution Order

### Phase Dependencies

```text
Setup (Phase 1)
  → Foundational (Phase 2)
      → US1 (Phase 3, MVP)
          ├── US2 (Phase 4) ──┐
          └── US3 (Phase 5) ──┴──> Polish (Phase 6)
```

### User Story Dependencies

- **US1 (P1)**: Depends on the shared test fixture; establishes the enforcement contract required by later stories.
- **US2 (P2)**: Depends on US1 and validates preservation of explicitly configured behavior.
- **US3 (P3)**: Depends on the stable shared-helper contract from US1; it does not depend on US2 and can proceed in parallel with US2 after US1 completes.

### Within Each User Story

1. Add the specified focused tests.
2. Run the tests to observe failures.
3. Change only the shared flag/helper/caller identified by a failing test.
4. Rerun that story's independent validation.
5. Proceed to the next priority.

---

## Parallel Opportunities

- **Setup**: T002 and T003 can run in parallel after T001 starts.
- **US1**: T006–T008 share `dbt-spark/tests/unit/test_macros.py` and must be sequenced or coordinated; they are not marked parallel.
- **US2**: T013–T015 share `dbt-spark/tests/unit/test_macros.py` and must be sequenced. T016 and T017 target separate files and can proceed in parallel.
- **US3**: T021, T023, and T024 share `dbt-spark/tests/unit/test_macros.py` and must be sequenced; T022 targets a separate file and can proceed independently.
- **Polish**: T030 and T031 can run in parallel; T032–T035 remain gated by implementation completion.

## Parallel Example: User Story 3

```text
Task T021: Table/seed caller assertions in dbt-spark/tests/unit/test_macros.py
Task T022: Streaming caller assertions in dbt-spark/tests/unit/test_streaming_materialization.py
Task T023: Write-order location rendering in dbt-spark/tests/unit/test_macros.py
Task T024: Shared helper boundary assertions in dbt-spark/tests/unit/test_macros.py
```

T021, T023, and T024 touch the same file and must be coordinated; T022 targets a separate file and can proceed independently.

---

## Implementation Strategy

### MVP First (User Story 1)

1. Complete T001–T005.
2. Complete T006–T012.
3. Stop and validate the enabled/disabled missing-root matrix.
4. Deliver the default-enforcement behavior before extending preservation and caller coverage.

### Incremental Delivery

1. US1 establishes default enforcement and opt-out.
2. US2 proves configured permanent and staging behavior remains stable; US3 independently proves every caller shares the same policy boundary. Both depend on US1 and can proceed in parallel.
3. Polish completes documentation, functional validation, quality gates, and changelog handling after both desired stories are complete.

### Parallel Team Strategy

- Developer A: US1 shared matrix and flag/helper implementation.
- Developer B: US2 staging, format preservation, and config inheritance after US1's contract is stable.
- Developer C: US3 streaming and write-order caller coverage after US1's contract is stable.
- Integration owner: Consolidate shared test-file edits, run functional validation, and complete quality gates.

---

## Notes

- Preserve existing `is not none` semantics for configured roots.
- Do not add global parse-time validation or caller-specific duplicate checks.
- The plan already confirms the runtime design exists; tasks may legitimately make no production change when current behavior already satisfies a test.
- Keep credentials and production locations out of all fixtures and documentation.

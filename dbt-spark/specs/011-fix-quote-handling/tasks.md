---
description: "Dependency-ordered implementation and validation tasks for dbt-spark quoting"
---

# Tasks: Correct Quote and Backtick Handling

**Input**: Design documents from `specs/001-fix-quote-handling/`
**Prerequisites**: [plan.md](plan.md), [spec.md](spec.md), [research.md](research.md), [data-model.md](data-model.md), [contracts/quoting-and-partitions.md](contracts/quoting-and-partitions.md), [quickstart.md](quickstart.md)
**Tests**: Included because the specification requires live execution, regression preservation, and measurable acceptance outcomes. Write defect-reproducing checks before changing behavior. Already-fixed identifier and comment cases may pass immediately; do not undo working fixes to manufacture failures.
**Organization**: User-story phases are independently verifiable. Shared files are edited sequentially even when separate stories have no runtime dependency.

## Format: `[ID] [P?] [Story] Description`

Each task uses an unchecked box, sequential ID, optional parallel marker, story label in story phases, and exact repository-relative file paths. `[P]` means independent authoring in different files within the named phase after its prerequisites; it does not authorize concurrent live runs against the same catalog.

## Path Conventions

- Adapter source, macros, environments, and tests are under `dbt-spark/`.
- Feature documents and implementation evidence are under `specs/001-fix-quote-handling/`.
- New paths named below are implementation deliverables. Do not create another feature or modify other adapter packages.
- Run Hatch/changelog commands from `dbt-spark/`. Do not record credentials or full credential configuration in evidence.

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Establish the actual checkout, installed dependencies, and validation prerequisites.

- [X] T001 Record the revision, current quote/comment fixes, actual Python/Spark/base/core versions and import locations, and applicable AGENTS.md gates in `specs/001-fix-quote-handling/validation.md`; inspect `dbt-spark/src/dbt/adapters/spark/relation.py`, `dbt-spark/src/dbt/adapters/spark/impl.py`, and `dbt-spark/pyproject.toml` rather than assuming prior working-tree changes remain present.
- [X] T002 Prepare the existing Hatch and changelog tooling from `dbt-spark/`, inspect `dbt-spark/hatch.toml`, `dbt-spark/scripts/run_local_tests.sh`, and `dbt-spark/docker/compose.local-spark-iceberg.yml`, and record a baseline unit run plus Java 17, Docker, loopback, catalog-port, and pinned-artifact availability in `specs/001-fix-quote-handling/validation.md`; do not start or replace an unrelated catalog.

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Establish shared acceptance data and meaningful render/argument observations without changing adapter behavior.

- [X] T003 Create `dbt-spark/tests/unit/quote_cases.py` containing the contract's reusable original-value corpus and simple controls for identifiers, literal/actual control characters, odd/even backslashes before quotes, empty strings, BMP/astral Unicode, and quoted partition paths; derive expected values from original inputs, not from an escaping implementation.
- [X] T004 Create `dbt-spark/tests/unit/quote_rendering.py` with helpers that load actual Jinja utility macros, compile generated Python fragments with the required runtime globals, and record writer arguments; extend callers only as subsequent story tests need them and keep this utility independent of Spark/catalog startup (depends on T003).

**Checkpoint**: T001–T004 complete before story work. No new runtime dependency or persistent schema is introduced.

---

## Phase 3: User Story 1 — Refer to the Intended Identifier (Priority: P1) — MVP

**Goal**: Preserve raw identifier identity and explicit quote policies, including when the supported base-library version changes.

**Independent Test**: Quoting agreement and live object/column/function resolution retain original names; the published floor and current-base environments produce the same outcomes.

### Tests for User Story 1

- [X] T005 [P] [US1] Extend `dbt-spark/tests/unit/test_identifier_quoting.py` and `dbt-spark/tests/unit/test_session_correctness.py` with repeated/edge backticks, commas, quotes, spaces, quoted qualified components, nested-path distinctions, original-case/Unicode names, and explicitly disabled quote-policy controls using the shared corpus.
- [X] T006 [P] [US1] Implement live identifier round-trip and qualified-name metadata cases in `dbt-spark/tests/functional/adapter/test_quote_identifiers.py` and extend supported function-name checks in `dbt-spark/tests/unit/test_functions_live.py`; assert the resolved original name and rows rather than only a rendered string.

### Implementation for User Story 1

- [X] T007 [US1] Audit and preserve the raw-name contract across `dbt-spark/src/dbt/adapters/spark/relation.py`, `dbt-spark/src/dbt/adapters/spark/column.py`, `dbt-spark/src/dbt/adapters/spark/impl.py`, and `dbt-spark/src/dbt/adapters/spark/relation_configs/write_order.py`; address only uncovered violations, retain inherited base quoting, and record unchanged verified paths. Canonical definitions: [Identifier.raw_parts](data-model.md#identifier), [Identifier.quote_policy](data-model.md#identifier), [Identifier.execution_reference](data-model.md#identifier), and [Identifier.comparison_identity](data-model.md#identifier) (depends on T005–T006).
- [X] T008 [US1] Add isolated `quote-compat-floor` and `quote-compat-current` environments in `dbt-spark/hatch.toml` with published dbt-adapters 1.24.6 and 1.25.0, the local Spark project and necessary test dependencies, no editable base pre-install, and resolver-compatible dbt-core; add environment-definition assertions in `dbt-spark/tests/unit/test_local_spark_iceberg.py` and ensure actual import locations are observable (depends on T007).
- [X] T009 [US1] Execute T005–T006's focused unit/live cases and both compatibility environments from `dbt-spark/`, including opt-in function checks, and record versions, sources, outcomes, and runtime-specific limitations in `specs/001-fix-quote-handling/validation.md` following `specs/001-fix-quote-handling/quickstart.md` (depends on T007–T008).

**Checkpoint**: US1 is demonstrable independently; no SQL-literal, writer-string, or partition change is necessary to complete this MVP.

---

## Phase 4: User Story 2 — Preserve Descriptions and Property Text (Priority: P1)

**Goal**: Preserve accepted metadata/property text through creation, updates, retrieval, and removal.

**Independent Test**: Live stored values and exact property keys equal the effective input strings; literal escape-like text stays distinct from actual control characters.

### Tests for User Story 2

- [X] T010 [P] [US2] Add actual-macro escaped-fragment/full-literal contract checks in `dbt-spark/tests/unit/test_quote_literals.py`, covering the shared corpus and equality with the standalone `sql_string` semantics; distinguish a fragment from a complete quoted literal and reproduce the backslash-before-apostrophe failure.
- [X] T011 [P] [US2] Extend description/property/location/OPTIONS rendering cases in `dbt-spark/tests/unit/test_macros.py` and metadata-drift checks in `dbt-spark/tests/unit/test_column_comments.py`; replace identity escape substitutes only where these assertions need actual escaping and retain empty/omitted/default controls.
- [X] T012 [P] [US2] Implement real Spark literal round-trips and create/update/retrieve/remove description/property tests in `dbt-spark/tests/functional/adapter/test_quote_handling.py`, including punctuation-bearing keys and unchanged unrelated properties. Canonical observation: [Text Setting.retrieved_text](data-model.md#text-setting).

### Implementation for User Story 2

- [X] T013 [US2] Extend `dbt-spark/src/dbt/include/spark/macros/utils/escape_single_quotes.sql` according to the escaped-content contract while keeping `dbt-spark/src/dbt/adapters/spark/relation_configs/write_order.py`'s standalone full-literal behavior; preserve [Text Setting.effective_text](data-model.md#text-setting) and route according to [Text Setting.destination_context](data-model.md#text-setting), with setting categories defined by [Text Setting.kind](data-model.md#text-setting) (depends on T010–T012).
- [X] T014 [US2] Route initial property keys/values, SQL location text, option values, initial table/view descriptions, and relation/column comment updates through the correct context helper in `dbt-spark/src/dbt/include/spark/macros/adapters.sql`; quote OPTIONS identifier keys appropriately and preserve existing conversions/defaults per [Text Setting.original_value](data-model.md#text-setting) (depends on T013).
- [X] T015 [US2] Escape both SET property keys/values and UNSET keys in `dbt-spark/src/dbt/include/spark/macros/relations/tblproperties.sql`, retaining existing file-format gates and ignored/system-property filtering (depends on T013–T014).
- [X] T016 [US2] Run the T010–T011 cases and existing `dbt-spark/tests/unit/test_tblproperties.py` and `dbt-spark/tests/unit/test_write_order.py`, confirm scalar conversions and no double delimiters remain unchanged, and record results in `specs/001-fix-quote-handling/validation.md` (depends on T014–T015).
- [X] T017 [US2] Execute `dbt-spark/tests/functional/adapter/test_quote_handling.py` against the local Spark/Iceberg catalog and verify exact metadata, property removal, SQL location/option semantics, and simple controls; record observed strings and outcomes in `specs/001-fix-quote-handling/validation.md` (depends on T016).

**Checkpoint**: US2 can be accepted with US4/US5 still unimplemented; source metadata fixes and live literal evidence stand alone.

---

## Phase 5: User Story 3 — Run Models with Punctuation in Comments (Priority: P1)

**Goal**: Preserve comment and expression boundaries in all six required comment forms.

**Independent Test**: The six forms produce the same rows and column names across table, view, incremental, and ephemeral behavior on two runs: 48 combinations.

### Tests for User Story 3

- [X] T018 [P] [US3] Add schema-wrapper regression checks in `dbt-spark/tests/unit/test_write_order.py` for a final line comment without a newline and punctuation/parentheses inside comments; inspect the actual submitted query boundary without stripping authored SQL.
- [X] T019 [P] [US3] Review and extend `dbt-spark/tests/functional/adapter/test_sql_comments.py` to compare rows and column identities with simple/uncommented controls across its six separate classes and two runs, retaining the existing incremental row behavior. Canonical fields: [Model Text.compiled_sql](data-model.md#model-text), [Model Text.comment_forms](data-model.md#model-text), [Model Text.materialization](data-model.md#model-text), and [Model Text.expected_results](data-model.md#model-text).

### Implementation for User Story 3

- [X] T020 [US3] Audit model-text wrapper boundaries in `dbt-spark/src/dbt/adapters/spark/impl.py` and `dbt-spark/src/dbt/adapters/spark/sql_rewrite.py`, preserve or restore the verified newline before the schema-query closing parenthesis, and fix only uncovered boundary defects; do not strip comments or escape query source as literal data (depends on T018–T019).
- [X] T021 [US3] Run T018 and the six `dbt-spark/tests/functional/adapter/test_sql_comments.py` classes through the local session profile, verify all 48 combinations, and record exact rows/column checks and outcomes in `specs/001-fix-quote-handling/validation.md` (depends on T020).

**Checkpoint**: US3 remains green independently of new writer-string and partition fixes. Existing passing baseline fixes are retained.

---

## Phase 6: User Story 4 — Preserve Text in Writer Settings (Priority: P2)

**Goal**: Generated Python preserves accepted text, including astral Unicode, without turning it into executable syntax.

**Independent Test**: Actual generated jobs compile; recorded writer/ref/source/query/path arguments equal original effective strings; live supported writers start successfully.

### Tests for User Story 4

- [X] T022 [P] [US4] Add helper-level compile/evaluate regressions in `dbt-spark/tests/unit/test_quote_python_literals.py` for double quotes, literal/actual controls, repeated backslashes, emoji, and existing scalar conversions; include a regression proving direct JSON-to-Python literal interpretation is insufficient.
- [X] T023 [P] [US4] Extend generated table/streaming render-and-record tests in `dbt-spark/tests/unit/test_streaming_materialization.py` and `dbt-spark/tests/unit/test_macros.py` for property keys/values, target/temp names, refs/sources, compiled query text, creation options, locations, checkpoint/trigger strings, and unchanged defaults/option allowlists.
- [X] T024 [P] [US4] Extend actual SQL/Python stream-start and restart/control cases in `dbt-spark/tests/functional/adapter/test_streaming_session.py` and generated-writer live checks in `dbt-spark/tests/unit/test_streaming_materialization_live.py` with accepted punctuation-bearing text, exact property observations, and fixture-owned query cleanup.

### Implementation for User Story 4

- [X] T025 [US4] Implement the shared Unicode-safe scalar-string expression macro in `dbt-spark/src/dbt/include/spark/macros/utils/python_string_literal.sql` using the researched double-JSON/runtime-load contract, preserving [Text Setting.effective_text](data-model.md#text-setting) at the [Text Setting.destination_context](data-model.md#text-setting) boundary without introducing a worker dependency on dbt (depends on T022–T024).
- [X] T026 [US4] Update Python location emission in `dbt-spark/src/dbt/include/spark/macros/adapters.sql` to use the new helper while preserving target-specific paths, location enforcement, and Iceberg versus non-Iceberg writer selection (depends on T025; serialize after US2 edits to this file).
- [X] T027 [US4] Update `dbt-spark/src/dbt/include/spark/macros/materializations/table.sql` for safe target/temp/format/property text and structured write-order JSON round-trips, adding the required top-level standard-library import and retaining managed writer property conversions and ownership/lifecycle behavior (depends on T025–T026).
- [X] T028 [US4] Update `dbt-spark/src/dbt/include/spark/macros/materializations/streaming.sql` for target/ref/source map keys, compiled query strings, creation/read/write options, checkpoint paths, and triggers using the correct scalar/collection serialization; preserve existing validation and fallback expressions and all runtime imports (depends on T025–T027).
- [X] T029 [US4] Run T022–T023 plus existing streaming/write-order/default controls in `dbt-spark/tests/unit/`, verify exact code points and argument strings with actual utilities, and record outcomes in `specs/001-fix-quote-handling/validation.md` (depends on T026–T028).
- [X] T030 [US4] Execute T024's functional streams and local live writer paths, including managed and fallback Python creation, and record exact observed text and own-query/service cleanup in `specs/001-fix-quote-handling/validation.md` (depends on T029).

**Checkpoint**: US4 is verifiable with simple partition configurations; US5 adds punctuation-bearing partition identities separately.

---

## Phase 7: User Story 5 — Partition by the Intended Column (Priority: P2)

**Goal**: Shared structural parsing preserves quoted column/path identity and rejects invalid or unsupported configuration before mutation.

**Independent Test**: Authoritative partition metadata points to the intended source column; invalid inputs leave pre-existing schema/spec unchanged.

### Tests for User Story 5

- [X] T031 [P] [US5] Extend `dbt-spark/tests/unit/test_partition_sync.py` with quoted backticks, periods, commas, parentheses, separate nested components, original-case comparisons, malformed syntax, width/arity failures, sequence inputs, and SQL-only truncate cases derived from the canonical partition model.
- [X] T032 [P] [US5] Extend `dbt-spark/tests/unit/test_microbatch_macros.py` for quoted comma/parenthesis arguments, unchanged non-empty partition requirements, writer/file-format capability gates, contextual errors, and validation-before-hooks/mutation ordering.
- [X] T033 [P] [US5] Add descriptor-based actual-template Python rendering tests in `dbt-spark/tests/unit/test_quote_partition_rendering.py`, checking controlled writer expressions and original column references with the Unicode-safe string helper; do not delete quote characters from expected identities.
- [X] T034 [P] [US5] Implement quoted-name partition creation/metadata and invalid-existing-target cases in `dbt-spark/tests/functional/adapter/test_quote_partition_handling.py` and extend `dbt-spark/tests/unit/test_streaming_materialization_live.py` with managed/fallback/stream writer cases using Iceberg source-field identity instead of quote-stripped text.

### Implementation for User Story 5

- [X] T035 [US5] Extract shared validated partition parsing/descriptors and metadata normalization in `dbt-spark/src/dbt/adapters/spark/relation_configs/partitions.py`, preserving the canonical definitions of [Partition Expression.transform](data-model.md#partition-expression), [Partition Expression.column_parts](data-model.md#partition-expression), [Partition Expression.column_sql](data-model.md#partition-expression), and [Partition Expression.width](data-model.md#partition-expression), and derived [Partition Expression.writer_column_sql](data-model.md#partition-expression); separate execution case from comparison case (depends on T031–T034).
- [X] T036 [US5] Add pure `@available` `validate_partition_by(...)` and `python_partition_spec(...)` methods in `dbt-spark/src/dbt/adapters/spark/impl.py` backed by T035's parser/descriptors and the contracted writer gates; ensure they do not acquire sessions or execute SQL and add method-contract assertions to `dbt-spark/tests/unit/test_quote_partition_rendering.py` (depends on T035).
- [X] T037 [US5] Replace character-count/comma-split validation in `dbt-spark/src/dbt/include/spark/macros/materializations/incremental/validate.sql` with the adapter validation interface while retaining the macro signature, supported sequence normalization, caller context, and existing capability/non-empty gates (depends on T036).
- [X] T038 [US5] Replace backtick deletion/raw expression construction in `dbt-spark/src/dbt/include/spark/macros/materializations/table.sql`'s Python partition helper with descriptor-based allowlisted rendering and safe `column_sql` values; use existing writer namespaces without introducing unsupported truncate support (depends on T025, T036–T037; serialize after T027).
- [X] T039 [US5] Audit partition validation placement in `dbt-spark/src/dbt/include/spark/macros/materializations/table.sql`, `dbt-spark/src/dbt/include/spark/macros/materializations/streaming.sql`, and `dbt-spark/src/dbt/include/spark/macros/materializations/incremental/incremental.sql`; ensure all affected writer paths validate before pre-hooks, drops, schema/spec changes, or stream startup and preserve prior writer restrictions (depends on T037–T038; serialize after T028).
- [X] T040 [US5] Execute T031–T034's focused unit and real Spark partition checks, inspect authoritative field/transform metadata, verify no target mutation for invalid configurations, and record outcomes in `specs/001-fix-quote-handling/validation.md` (depends on T035–T039).

**Checkpoint**: All five stories are independently testable and their combined configuration boundaries retain the specified semantics.

---

## Phase 8: Polish & Cross-Cutting Concerns

**Purpose**: Make regression coverage discoverable and qualify the complete feature.

- [X] T041 Wire all new quote unit/functional files, `test_sql_comments.py`, and `test_streaming_session.py` into relevant local suites in `dbt-spark/hatch.toml`, retaining `dbt-spark/scripts/run_local_tests.sh`'s existing owned-catalog lifecycle; extend suite-discovery assertions in `dbt-spark/tests/unit/test_local_spark_iceberg.py` and `dbt-spark/tests/unit/test_local_test_runner.py` (depends on all story test files and T008).
- [X] T042 Generate a Fixes entry with `changie new` from `dbt-spark/`, retaining the generated entry at `dbt-spark/.changes/unreleased/Fixes-20261204-quote-backtick-handling.yaml` after a rename if needed; describe actual quote/string/partition fixes, retain any separate verified comment-fix entry, and do not invent issue or author metadata (depends on completed source changes).
- [X] T043 Run `hatch run code-quality` and `hatch run unit-tests` from `dbt-spark/`, including checks on new files, resolve relevant failures, and record final outcomes in `specs/001-fix-quote-handling/validation.md` (depends on T041–T042 and all story implementation/checkpoints).
- [X] T044 Run the complete `dbt-spark/scripts/run_local_tests.sh` plus required opt-in writer/function cases from `specs/001-fix-quote-handling/quickstart.md`; where the existing Apache Spark profile is available, run its changed SQL/comment cases using `dbt-spark/dagger/run_dbt_spark_tests.py`'s documented arguments, recording actual passes/skips/limitations and owned-resource cleanup in `specs/001-fix-quote-handling/validation.md` (depends on T043; local live acceptance is required).
- [X] T045 Re-run both `dbt-spark/hatch.toml` compatibility environments with the final identifier/partition/literal contract checks, verify installed sources and resolver-compatible core versions, and record supported-version parity in `specs/001-fix-quote-handling/validation.md`; do not substitute editable-base results for the published floor (depends on T044).
- [X] T046 Update `specs/001-fix-quote-handling/quickstart.md` and `specs/001-fix-quote-handling/validation.md` with implemented test/environment names and the FR-001–FR-013/SC-001–SC-006 acceptance evidence; document remaining environment limitations separately and leave reviewer-owned checklist markers unchanged (depends on T043–T045).

---

## Dependencies & Execution Order

### Phase Dependencies

- Setup T001–T002 precedes Foundational T003–T004; both phases block all story work.
- Default delivery follows spec priority: US1, US2, US3, US4, US5, then final qualification.
- US1, US2, and US3 have no required runtime dependency on one another after foundation. They can be verified separately. Their edits to `impl.py`, evidence, and shared test files are serialized.
- US4 has no semantic dependency on US2 but edits `adapters.sql` after US2's changes; its acceptance uses ordinary partition names.
- US5's Python rendering depends on US4's T025 serialization helper. Parser/tests T031–T037 can be authored earlier after foundation; T038/T039 wait for T025/T027/T028 and relevant parser work.
- T041–T046 depend on completed story checkpoints. Run live suites against the catalog sequentially, not concurrently.

### Dependency Graph

```mermaid
flowchart TD
    Setup[Setup T001-T002] --> Foundation[Foundation T003-T004]
    Foundation --> US1[US1 T005-T009]
    Foundation --> US2[US2 T010-T017]
    Foundation --> US3[US3 T018-T021]
    Foundation --> US4[US4 T022-T030]
    Foundation --> US5Parse[US5 parser and tests T031-T037]
    US4 --> US5Writer[US5 writer integration T038-T040]
    US5Parse --> US5Writer
    US1 --> Polish[Polish T041-T046]
    US2 --> Polish
    US3 --> Polish
    US4 --> Polish
    US5Writer --> Polish
```

The graph shows semantic prerequisites; shared-file serialization and numbered priority order still apply.

### Within Each Story

1. Author its tests, recording genuine defect reproductions where the behavior is not already fixed.
2. Implement the specified boundary contracts after test authoring.
3. Run its focused unit checks, then live acceptance where required.
4. Record outcomes before declaring the checkpoint complete.

Do not assume a prior successful test report qualifies a changed implementation. Conversely, do not revert passing baseline fixes merely to obtain a failing test.

### Parallel Opportunities

- US1: T005 and T006 touch distinct unit/functional/function files.
- US2: T010, T011, and T012 touch distinct literal/render/metadata files.
- US3: T018 and T019 touch unit and functional comment files separately.
- US4: T022, T023, and T024 touch helper/render/live files separately.
- US5: T031, T032, T033, and T034 touch parser/validator/render/live files separately.
- Cross-story concurrency is limited by shared `test_macros.py`, `test_streaming_materialization_live.py`, `adapters.sql`, `table.sql`, `streaming.sql`, `impl.py`, `hatch.toml`, and `validation.md`. Do not mark or schedule conflicting edits as parallel.

## Parallel Example: User Story 1

After T004: author T005 identifier/policy unit cases alongside T006 live identifier/function cases. Then perform T007–T009 sequentially.

## Parallel Example: User Story 2

After foundation: author T010 literal-contract tests, T011 macro/comment tests, and T012 functional metadata tests together. T013 precedes T014/T015 and the unit/live checkpoints.

## Parallel Example: User Story 3

After foundation: author T018 wrapper checks alongside T019 functional control comparisons. Preserve the boundary implementation before executing T021.

## Parallel Example: User Story 4

After foundation and no conflicting US2 test-file edits: author T022 helper checks, T023 render checks, and T024 live cases together. Serialize helper adoption across T025–T028 before acceptance.

## Parallel Example: User Story 5

After foundation: author T031 parser, T032 validator, T033 renderer, and T034 live metadata cases together. Parser/interface work precedes validation/rendering; T038 uses the completed Unicode-safe helper.

## Implementation Strategy

### MVP First — User Story 1

Complete T001–T009 and demonstrate exact identifier resolution and published-base compatibility. This preserves the original regression fix without depending on completion of literal or partition work. No automatic publish/deploy/merge step is implied.

### Incremental Delivery

Complete each later story's tests, implementation, and checkpoint in spec priority order. US2 adds metadata text preservation; US3 strengthens comment-boundary guarantees; US4 fixes generated Python values; US5 preserves partition identity with shared validation. Each story retains previous controls. Final tasks qualify the combined feature and record results.

### Scope and Completion

The corpus and helpers are test infrastructure; no new application schema, service, dependency family, partition transform, or base-framework modification is planned. Constrained values are cited directly to their canonical data-model definitions in implementing tasks. All task boxes start unchecked, including audits of existing fixes, because this generated list is not a record of executed implementation.

## Notes

- Task totals: 46 overall; US1 5, US2 8, US3 4, US4 9, US5 10; Setup 2, Foundational 2, Polish 6.
- Requirement coverage: US1 covers FR-001–003/FR-012; US2 covers FR-004–005; US3 covers FR-007–008; US4 covers FR-005–006/FR-011; US5 covers FR-002/FR-009–011; controls and final qualification cover FR-013 and all six success criteria.
- No adopted constitution principles exist beyond the unfilled template; the plan's AGENTS.md gates remain applicable.
- No extension configuration exists, so no before-tasks or after-tasks hooks apply.

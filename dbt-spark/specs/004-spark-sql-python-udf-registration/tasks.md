# Tasks: Spark SQL and Python UDF Registration

**Input**: Design documents from `/specs/004-spark-sql-python-udf-registration/`

**Prerequisites**: plan.md (required), spec.md (required for user stories), research.md, data-model.md, contracts/, quickstart.md

**Organization**: Tasks are grouped by user story to enable independent implementation and testing of each story.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: Can run in parallel (different files, no dependencies)
- **[Story]**: Which user story this task belongs to (US1-US6)
- Every task includes an exact repository-relative file path

## Phase 1: Setup (Shared Infrastructure)

- [X] T001 Review the existing function implementation and source design in dbt-spark/src/dbt/adapters/spark/functions.py and dbt-spark/specs/spec-design-spark-sql-python-udf-registration.md
- [X] T002 [P] Review the existing SQL/Python function materialization macros and dbt dispatch points in dbt-spark/src/dbt/include/spark/macros/materializations/functions.sql
- [X] T003 [P] Confirm the baseline unit, live-Spark, and functional test commands in dbt-spark/hatch.toml and dbt-spark/specs/004-spark-sql-python-udf-registration/quickstart.md

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Shared function metadata and registry behavior that every user story depends on

- [X] T004 Define the canonical Function Resource validation for data-model.md: Function Resource.unique_id, scope, language, identifier, arguments, return_type, compiled_body, entry_point, runtime_version, dependencies, and volatility in dbt-spark/src/dbt/adapters/spark/functions.py
- [X] T005 Implement shared Spark DDL type validation and SQL/Python scalar-kind guards in dbt-spark/src/dbt/adapters/spark/functions.py
- [X] T006 [P] Extend the Spark adapter configuration with only the function fields required by the project contract in dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T007 [P] Preserve identifier-only function relation rendering while leaving table and view rendering unchanged in dbt-spark/src/dbt/adapters/spark/relation.py
- [X] T008 Implement invocation registry state for data-model.md: Invocation Registry.definition, session registration, owned temporary name, and collision index in dbt-spark/src/dbt/adapters/spark/functions.py
- [X] T009 Wire configured Spark session acquisition into SQL registration and session-based consumer execution in dbt-spark/src/dbt/adapters/spark/session.py and dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T010 Add the shared adapter contract operations for validate, build value, and register in dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T011 [P] Add unit fixtures for valid SQL/Python resources and invalid shared function metadata in dbt-spark/tests/unit/test_functions.py

**Checkpoint**: Shared metadata, registry, session acquisition, and dispatch are ready.

---

## Phase 3: User Story 1 - Build a SQL Function for a Spark Model (Priority: P1) MVP

**Goal**: Build and invoke temporary SQL scalar functions before dependent SQL models execute.

**Independent Test**: Build `sql_double` with a SQL table consumer and verify the returned scalar, function rendering, and result artifact.

### Tests for User Story 1

- [X] T012 [P] [US1] Add unit tests for SQL temporary DDL, quoted arguments, deterministic/default/nondeterministic clauses, and identifier-only rendering in dbt-spark/tests/unit/test_functions.py
- [X] T013 [P] [US1] Add live Spark tests for scalar expressions and a scalar query body in dbt-spark/tests/unit/test_functions_live.py
- [X] T014 [P] [US1] Add native dbt functional coverage proving parse/compile do not register and build registers before the SQL consumer in dbt-spark/tests/functional/adapter/test_functions.py

### Implementation for User Story 1

- [X] T015 [US1] Implement SQL SparkFunction rendering for data-model.md: Temporary SQL Function.temporary name, ordered typed arguments, return_type, volatility clause, and compiled_body in dbt-spark/src/dbt/adapters/spark/functions.py
- [X] T016 [US1] Implement SQL build-value dispatch in dbt-spark/src/dbt/include/spark/macros/materializations/functions.sql and dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T017 [US1] Ensure native function materialization returns normal dbt function relations and stores an OK adapter response in dbt-spark/src/dbt/include/spark/macros/materializations/functions.sql
- [X] T018 [US1] Register SQL functions before the dependent model's session statement and reject parser/registration failures with function identity in dbt-spark/src/dbt/adapters/spark/impl.py

**Checkpoint**: User Story 1 delivers independently testable SQL function build and consumption.

---

## Phase 4: User Story 2 - Build a Python Function for SQL and Python Consumers (Priority: P1)

**Goal**: Register Python scalar functions with explicit types and row-at-a-time worker execution.

**Independent Test**: Build a multiple-argument Python function and consume it from SQL and session-Python table models across partitions and null inputs.

### Tests for User Story 2

- [X] T019 [P] [US2] Add unit tests for entry-point and runtime validation, ordered Python parameters, duplicate arguments, callable arity, explicit null handling, and compiled wrapper namespace isolation in dbt-spark/tests/unit/test_functions.py
- [X] T020 [P] [US2] Add live Spark tests for multiple arguments, null handling, nondeterminism, and distributed worker execution in dbt-spark/tests/unit/test_functions_live.py
- [X] T021 [P] [US2] Add functional tests for SQL and Spark-session Python consumers in dbt-spark/tests/functional/adapter/test_functions.py

### Implementation for User Story 2

- [X] T022 [US2] Implement Python callable construction for data-model.md: Temporary Python Function.temporary name, ordered argument names and types, entry_point, runtime_version, return_type, nondeterministic marker, and compiled callable body in dbt-spark/src/dbt/adapters/spark/functions.py
- [X] T023 [US2] Enforce Python runtime and entry-point metadata without provisioning an interpreter in dbt-spark/src/dbt/adapters/spark/functions.py
- [X] T024 [US2] Register Python functions with explicit return types and nondeterministic registration where applicable in dbt-spark/src/dbt/adapters/spark/functions.py
- [X] T025 [US2] Produce and validate a discriminated Python build value in dbt-spark/src/dbt/include/spark/macros/materializations/functions.sql and dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T026 [US2] Ensure session-Python consumers use the exact configured Spark session and submission method in dbt-spark/src/dbt/adapters/spark/impl.py and dbt-spark/src/dbt/adapters/spark/python_submissions.py

**Checkpoint**: User Story 2 delivers independently testable Python function execution.

---

## Phase 5: User Story 3 - Register Functions Across Dependency and Session Boundaries (Priority: P1)

**Goal**: Register successful definitions before consumers in every actual session and dbt thread.

**Independent Test**: Run a multi-threaded build and create a new Spark session, then verify replay and missing-selection failure behavior.

### Tests for User Story 3

- [X] T027 [P] [US3] Add unit tests for dependency replay, concurrent registration, new-session isolation, and missing current-invocation definitions in dbt-spark/tests/unit/test_functions.py
- [X] T028 [P] [US3] Add live Spark tests for session replay and dependency ordering in dbt-spark/tests/unit/test_functions_live.py
- [X] T029 [P] [US3] Add functional tests for four-thread build, model-only selection, and rebuilding function ancestors in dbt-spark/tests/functional/adapter/test_functions.py

### Implementation for User Story 3

- [X] T030 [US3] Track successful definitions by data-model.md: Function Resource.unique_id, Invocation Registry.definition, and source fingerprint; publish state only after successful registration in dbt-spark/src/dbt/adapters/spark/functions.py
- [X] T031 [US3] Track registration by data-model.md: Session Registration.session identity and session fingerprint and replay definitions once per unchanged source in dbt-spark/src/dbt/adapters/spark/functions.py
- [X] T032 [US3] Replay definitions in dependency order before SQL cursors and session-Python consumers execute in dbt-spark/src/dbt/adapters/spark/session.py and dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T033 [US3] Fail model execution when any data-model.md: Consumer.ordered function dependencies are absent from the invocation registry and include selection guidance in dbt-spark/src/dbt/adapters/spark/impl.py

**Checkpoint**: User Story 3 delivers session replay and dependency correctness.

---

## Phase 6: User Story 4 - Reject Ambiguous or Unsafe Function Configuration (Priority: P1)

**Goal**: Reject invalid or unsupported function configuration before mutation.

**Independent Test**: Submit invalid scope, names, types, volatility, grants, and function kinds and verify no registration or overwrite occurs.

### Tests for User Story 4

- [X] T034 [P] [US4] Add table-driven unit tests for all invalid Function Resource fields, unsupported kinds, duplicate arguments, and volatility values in dbt-spark/tests/unit/test_functions.py
- [X] T035 [P] [US4] Add live Spark tests for built-in collision, duplicate names, unsupported signature replacement, parser extension, and data-type rejection in dbt-spark/tests/unit/test_functions_live.py

### Implementation for User Story 4

- [X] T036 [US4] Reject missing or non-session Function Resource.scope and persistent grants/docs in dbt-spark/src/dbt/adapters/spark/functions.py
- [X] T037 [US4] Reject aggregate/table/vectorized/overload/default/streaming/remote function requests in dbt-spark/src/dbt/adapters/spark/functions.py and dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T038 [US4] Validate data-model.md: Invocation Registry.collision index under active Spark case sensitivity and reject duplicate physical names in dbt-spark/src/dbt/adapters/spark/functions.py
- [X] T039 [US4] Reject unowned pre-existing Spark functions without replacement and wrap Spark exceptions with function identity in dbt-spark/src/dbt/adapters/spark/functions.py
- [X] T040 [US4] Reject known incompatible SQL parser configuration and unsupported Spark 4.x mismatch before registration in dbt-spark/src/dbt/adapters/spark/functions.py

**Checkpoint**: User Story 4 delivers fail-fast validation and ownership protection.

---

## Phase 7: User Story 5 - Preserve an Invocation-Local Function Lifecycle (Priority: P2)

**Goal**: Clear definitions and remove only adapter-owned temporary functions at invocation end.

**Independent Test**: Run build and cleanup success/failure cases, verify caller sessions remain open, and verify a later model-only invocation cannot reuse stale functions.

### Tests for User Story 5

- [X] T041 [P] [US5] Add unit tests for successful cleanup, cleanup failure chaining, registry clearing, and caller-owned session non-stop behavior in dbt-spark/tests/unit/test_functions.py
- [X] T042 [P] [US5] Add live Spark tests for temporary function removal, session isolation, and later-invocation unavailability in dbt-spark/tests/unit/test_functions_live.py

### Implementation for User Story 5

- [X] T043 [US5] Implement owned-function cleanup and clear data-model.md: Invocation Registry.definition and session registration state in dbt-spark/src/dbt/adapters/spark/functions.py
- [X] T044 [US5] Integrate cleanup with adapter connection teardown without stopping caller-owned sessions in dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T045 [US5] Preserve earlier build or query failures while reporting cleanup errors separately in dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T046 [US5] Never publish stale successful state after registration or cleanup failure in dbt-spark/src/dbt/adapters/spark/functions.py

**Checkpoint**: User Story 5 delivers invocation-local lifecycle cleanup.

---

## Phase 8: User Story 6 - Preserve Databricks and Non-Function Behavior (Priority: P2)

**Goal**: Prevent session-only behavior from leaking into Databricks or existing non-function projects.

**Independent Test**: Run existing Databricks function suites and representative non-function Spark suites unchanged.

### Tests for User Story 6

- [X] T047 [P] [US6] Add dispatch tests proving non-Spark effective adapters use existing persistent function macros in dbt-spark/tests/unit/test_macros.py
- [X] T048 [P] [US6] Add tests proving remote, unsupported, and non-function Spark projects do not enter session-function registration in dbt-spark/tests/unit/test_functions.py

### Implementation for User Story 6

- [X] T049 [US6] Gate session function validation and registration by effective Spark adapter type in dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T050 [US6] Preserve default and Databricks function materialization dispatch in dbt-spark/src/dbt/include/spark/macros/materializations/functions.sql
- [X] T051 [US6] Reject method != session and incompatible Python submission methods only for session-function consumers in dbt-spark/src/dbt/adapters/spark/impl.py

**Checkpoint**: User Story 6 verifies backward-compatible dispatch and execution boundaries.

---

## Phase 9: Polish & Cross-Cutting Concerns

- [X] T052 [P] [US4] Add unit and functional tests for native-parser table-only catalog discovery and rejection of persistent view materializations in dbt-spark/tests/unit/test_functions.py and dbt-spark/tests/functional/adapter/test_functions.py
- [X] T053 [US4] Implement table-only relation discovery and persistent-view rejection for FR-029 in dbt-spark/src/dbt/adapters/spark/impl.py and dbt-spark/src/dbt/adapters/spark/session.py
- [X] T054 [P] [US4] Add unit and live tests proving registration namespaces and error messages never expose credentials, authorization headers, or profile/session configuration for FR-031 in dbt-spark/tests/unit/test_functions.py and dbt-spark/tests/unit/test_functions_live.py
- [X] T055 [US4] Sanitize Spark/Python function build values and exception handling so FR-031 credentials, authorization headers, profile objects, and full session configuration remain outside closures and messages in dbt-spark/src/dbt/adapters/spark/functions.py and dbt-spark/src/dbt/adapters/spark/impl.py
- [X] T056 [P] Add a changelog entry for session-scoped SQL/Python UDF support using the dbt-spark changie workflow in dbt-spark/.changes/
- [X] T057 [P] Document function scope, SQL/Python examples, session lifetime, and unsupported execution methods in dbt-spark/README.md
- [X] T058 [P] Add table-only catalog and parser-configuration guidance to dbt-spark/specs/004-spark-sql-python-udf-registration/quickstart.md
- [X] T059 Run the quickstart unit and live test selectors across the minimum feature-capable dbt-core runtime and the maintained current runtime, and record Spark 4.x and environment limitations in dbt-spark/specs/004-spark-sql-python-udf-registration/quickstart.md
- [X] T060 Run dbt-spark unit tests with hatch run unit-tests -- tests/unit/test_functions.py tests/unit/test_functions_live.py -n 0
- [X] T061 Run dbt-spark code-quality via hatch run code-quality
- [X] T062 Run available Databricks/non-function regression suites and document the minimum feature-runtime certification gap in dbt-spark/specs/004-spark-sql-python-udf-registration/quickstart.md

---

## Dependencies & Execution Order

### Phase Dependencies

- Setup (Phase 1) is completeable immediately.
- Foundational (Phase 2) blocks every user story.
- User Stories 1-6 may proceed in parallel after Foundational is complete.
- Polish begins after the required user stories are independently verified.

### User Story Dependencies

- US1 SQL function build: independent after Foundational.
- US2 Python function build: depends on shared Python metadata foundation; independent of US1 execution behavior.
- US3 Session replay: integrates with both US1 and US2 but independently testable through the registry.
- US4 Validation and ownership: independent and used by US1-US3.
- US5 Invocation cleanup: depends on the registry state created by US1-US3.
- US6 Dispatch compatibility: depends on the shared materialization contract but is independently testable.

### Within Each User Story

- Write or update tests before implementation changes.
- Shared data-model entities precede story-specific behavior.
- Registration precedes consumer integration.
- Cleanup and dispatch run only after core registration behavior is stable.

## Parallel Opportunities

- T002-T003 can run independently in Setup.
- T006-T007 and T011 can run independently in Foundational.
- Tests T012-T014 can run independently for US1.
- Tests T019-T021 can run independently for US2.
- Tests T027-T029 can run independently for US3.
- Tests T034-T035 can run independently for US4.
- Tests T041-T042 can run independently for US5.
- Tests T047-T048 can run independently for US6.
- Different developers can deliver US1-US6 in parallel after Phase 2.

## Parallel Example: User Story 1

```text
T012 Unit SQL DDL tests
T013 Live Spark SQL and query-body tests
T014 Native dbt functional SQL-consumer test
T015 SQL rendering implementation
T016 SQL build dispatch implementation
```

## Parallel Example: User Story 2

```text
T019 Python contract unit tests
T020 Live distributed Python tests
T021 SQL/Python consumer functional tests
T022 Python callable implementation
T023 Runtime validation implementation
```

---

## Implementation Strategy

### MVP First (User Story 1 Only)

1. Complete Phase 1 setup and Phase 2 foundational behavior.
2. Complete US1 SQL function tests and implementation.
3. Run unit, live, and native dbt SQL consumer tests.
4. Stop and validate SQL temporary function behavior before starting Python work.

### Incremental Delivery

1. Establish shared registry and relation/dispatch foundations.
2. Add SQL scalar functions as MVP.
3. Add Python scalar registration and distributed workers.
4. Add session replay and missing-selection enforcement.
5. Add validation, ownership, cleanup, and compatibility coverage.
6. Run Polaris, Databricks, and cross-platform quality validation.

### Parallel Team Strategy

1. One developer completes Foundational tasks.
2. Developer A owns US1 and SQL contract tests.
3. Developer B owns US2 and live Python worker tests.
4. Developer C owns US3/US5 registry, replay, and cleanup.
5. Developer D owns US4/US6 validation and compatibility.

---

## Notes

- [P] tasks are independent and may use separate files.
- [US] labels are used only for user-story phases.
- Tasks reference canonical constrained fields from data-model.md.
- Tests included in story phases match acceptance-scenario coverage in spec.md.

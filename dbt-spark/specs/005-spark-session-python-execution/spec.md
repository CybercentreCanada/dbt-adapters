# Feature Specification: Spark Session Python Model Execution

**Feature Branch**: `Not created`

**Created**: 2026-11-27

**Status**: Draft

**Input**: User description: Current behavior documented in [spec-design-spark-session-python-model-execution.md](../spec-design-spark-session-python-model-execution.md)

## Clarifications

### Session 2026-11-27

- Q: Should planning treat this specification as documentation of existing behavior, or as a target contract to implement or correct? → A: Treat the specification as a required target and plan implementation or corrections where current behavior differs.
- Q: Should the target require verified identity between the SQL and Python sessions for every run, or treat a shared session as a user environment precondition? → A: Treat shared session and compatible catalog as a user environment precondition; do not promise universal identity verification.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Run a Python model in a Spark session (Priority: P1)

An adapter user configures a Spark session connection and explicitly selects session-based Python execution for a model. The user can then run a Python table model and publish its result without submitting the model to a remote job service.

**Why this priority**: This is the primary capability and establishes the execution context required by the incremental scenario.

**Independent Test**: Configure the session connection and model submission option, run a table model returning a supported tabular result, and verify that the run succeeds and the expected data is published.

**Acceptance Scenarios**:

1. **Given** a compatible Spark environment and both session settings selected, **When** a user runs a supported Python table model, **Then** the model executes in the configured live session and its output is published.
2. **Given** a session connection but no explicit session-based Python selection, **When** a user runs a Python model, **Then** the adapter retains its existing default Python submission behavior.
3. **Given** session-based Python execution selected with a SQL connection that does not share its session, **When** a model depends on session-scoped SQL artifacts, **Then** shared-session behavior is unsupported and the adapter is not required to detect the mismatch.
4. **Given** configured session parameters and model references, **When** the model runs, **Then** it can use the configured session and its compiled references.

---

### User Story 2 - Update an incremental model in the same session (Priority: P2)

A user runs an incremental Python model against an existing target. The model's output is made available to the incremental update in the same session, so users can append, merge, or otherwise apply the configured incremental strategy without creating a separate physical staging table.

**Why this priority**: Session-visible incremental staging is a distinct benefit of local session execution, but requires the primary execution flow.

**Independent Test**: Run the same incremental model twice in a compatible local Spark environment and verify that the second run applies the expected changes to the existing target without leaving a physical staging table.

**Acceptance Scenarios**:

1. **Given** an existing incremental target and matching session settings, **When** the model runs, **Then** the configured incremental strategy can consume its staged result in that session.
2. **Given** a successful incremental run, **When** the session remains active, **Then** its session-scoped staging view may remain until replaced, explicitly removed, or the session ends.
3. **Given** two independent invocations using the same target identifier, **When** both stage results in a shared session, **Then** users are not promised invocation isolation.
4. **Given** a supported bounded microbatch configuration, **When** the incremental model runs, **Then** each batch is processed according to the configured incremental behavior.
5. **Given** a managed write-order model, **When** it publishes or updates its target, **Then** its existing ordering and synchronization behavior remains distinct from ordinary table creation.
6. **Given** physical table publication with supported provider settings, **When** the model completes, **Then** its configured format, location, partitioning, and table properties are respected.

---

### User Story 3 - Understand supported outputs and failures (Priority: P3)

A model author returns a supported tabular result or encounters a clear execution failure. The run must not report success when the model fails or returns an unsupported result, and users understand that execution shares process and session state.

**Why this priority**: Clear result and failure behavior prevents silent data loss and sets safe operational expectations.

**Independent Test**: Run models that return each supported result family, an unsupported value, and an exception; verify successful publication or a reported failure as appropriate.

**Acceptance Scenarios**:

1. **Given** a supported Spark or available pandas-family tabular result, **When** the model completes, **Then** its data is converted as needed and published.
2. **Given** an unsupported result or an exception during model execution, **When** the run completes, **Then** dbt reports failure rather than a successful model result.
3. **Given** a model failure after it has caused external or catalog side effects, **When** the failure is reported, **Then** those earlier side effects are not represented as automatically rolled back.
4. **Given** a streaming model, **When** a user evaluates its behavior, **Then** the separate streaming contract applies rather than batch output and incremental staging behavior.
5. **Given** a user considers running model code in session mode, **When** they assess its security boundary, **Then** the code is clearly treated as trusted, runs with dbt process permissions, and is not represented as sandboxed.

### Edge Cases

- The session Python option is selected while SQL uses a different connection context; session-local views may not be visible to SQL.
- The model returns `None`, a scalar, a mapping, or a list rather than a supported tabular result.
- The model replaces or stops the shared session, potentially invalidating later SQL operations and temporary views.
- A model fails after making an external change; execution does not provide a general transaction or rollback guarantee.
- Two model runs stage the same target in the same session; temporary-view names do not guarantee isolation.
- An ordinary physical target already exists on a path that only supports creation; replacement is not guaranteed by this feature.
- Streaming models use their separate execution contract and are not covered by the batch table and incremental behavior described here.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: Users MUST be able to select the SQL session connection mode and the Python model session submission mode independently. Selecting one MUST NOT implicitly select the other.
- **FR-002**: The default Python submission behavior MUST remain unchanged unless a model explicitly selects session-based execution.
- **FR-003**: When session-based execution is selected, the model MUST execute synchronously in the current Python process using Spark obtained with the configured session parameters. A shared live session and compatible catalog for SQL and Python operations MUST be an environment precondition; the adapter MUST NOT promise universal session identity verification.
- **FR-004**: Python table and incremental models MUST be able to use their compiled model references and configuration when producing results. Bounded microbatch execution is included where supported by the model's incremental configuration.
- **FR-005**: The model MUST be able to return a Spark tabular result directly. It MUST also accept supported pandas-family tabular results when their optional dependencies are available, and MUST reject unsupported result types explicitly.
- **FR-006**: For an existing incremental target, the session execution path MUST make model output available to the configured incremental strategy in the same session without requiring a separately persisted physical staging table.
- **FR-007**: Physical table publication MUST respect the configured table format, location, partitioning, and table properties, subject to provider capabilities. The managed write-order path MUST retain its distinct create, append/replace, and synchronization behavior.
- **FR-008**: A model exception or unsupported result MUST cause a failed run with the originating failure available for diagnosis. Successful execution MUST NOT imply that model rows were collected or that all external side effects are transactional.
- **FR-009**: The feature MUST NOT claim remote job submission, per-model process isolation, automatic dependency installation, retry or timeout guarantees, automatic rollback, or native Python schema-contract enforcement.
- **FR-010**: Python model code MUST be treated as trusted executable code with the permissions of the dbt process; this execution mode MUST NOT be presented as a security sandbox.
- **FR-011**: Streaming execution MUST remain governed by its separate streaming contract; batch output conversion and incremental staging requirements MUST NOT be presented as streaming guarantees.

### Key Entities *(include if feature involves data)*

- **Python model configuration**: The model's materialization, submission selection, incremental strategy, and output-related settings.
- **Execution session**: The live Spark context shared by Python execution and any SQL operations relying on session-scoped state.
- **Model result**: The supported tabular data returned by a model for publication or incremental processing.
- **Target relation**: The persisted table or view receiving model output, including any session-scoped intermediate view used by incremental processing.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: All defined supported table-model acceptance scenarios publish the expected data and complete with a successful run result.
- **SC-002**: All defined existing-target incremental scenarios apply the expected changes without creating a separately persisted physical staging table for the session execution path.
- **SC-003**: 100% of tested unsupported-result and model-exception scenarios are reported as failures, while successful scenarios are not reported as failed.
- **SC-004**: Users who do not select session-based Python execution retain the existing default submission behavior in all tested default-configuration scenarios.

## Assumptions

- The deployment provides a working Python/JVM Spark environment, compatible catalog and storage access, and any dependencies required by the selected result type.
- Although the source document records current behavior, the specified contract is the desired target; planning should identify and implement differences without adding unlisted capabilities.
- A compatible live Spark session and catalog shared by SQL and Python operations that rely on shared temporary views are environment preconditions. The adapter does not universally verify session identity.
- Model code is trusted. The session mode shares process-wide and Spark state with other work and offers no per-model isolation.
- Ordinary physical table creation, provider-specific replacement, and managed write-order publication retain their existing distinct behaviors.
- Streaming models, Python views, automatic dependency provisioning, transactional execution, and complete streaming lifecycle management are outside this feature's scope.

# Feature Specification: Spark SQL and Python UDF Registration

**Feature Branch**: `[004-spark-sql-python-udf-registration]`

**Created**: 2026-11-27

**Status**: Draft

**Input**: User description: "Create a specification from [dbt-spark/specs/spec-design-spark-sql-python-udf-registration.md](vscode-remote://wsl%2Bubuntu-24.04/home/jbisson/github/dbt-adapters/dbt-spark/specs/spec-design-spark-sql-python-udf-registration.md)"

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Build a SQL Function for a Spark Model (Priority: P1)

A dbt-spark project author wants to define a scalar SQL function and consume it from a dbt SQL model. The function should be available before the dependent model executes and should remain scoped to the current dbt invocation.

**Why this priority**: SQL scalar functions are the simplest supported function resource and establish the core build-and-consume behavior.

**Independent Test**: Build a SQL function together with a table model that invokes it, then verify the model receives the expected scalar result.

**Acceptance Scenarios**:

1. **Given** a selected SQL function and a dependent model, **When** dbt builds the selected resources, **Then** the function is registered before the model executes.
2. **Given** a SQL function reference that is unqualified and correctly quoted, **When** the dependent model renders, **Then** the invocation uses the function name only and not a database or schema-qualified name.
3. **Given** a SQL function body is compiled but not built, **When** parsing or compilation completes, **Then** no function is registered or executed.

---

### User Story 2 - Build a Python Function for SQL and Python Consumers (Priority: P1)

A dbt-spark project author wants to define a scalar Python function and use it in SQL table models or Python models running in the Spark session. The function must preserve argument order and return metadata while running only the evaluated rows in workers.

**Why this priority**: Python functions provide the second core implementation language and are required for distributed row evaluation.

**Independent Test**: Build a Python function with multiple arguments and a declared return type, consume it from a SQL model and a session-based Python model, and verify integer and null results across multiple partitions.

**Acceptance Scenarios**:

1. **Given** valid Python function metadata and a compatible row body, **When** dbt builds the function, **Then** dbt registers an explicit scalar function with the declared argument order and return type.
2. **Given** null or worker-dependent input rows, **When** the function is evaluated, **Then** the declared null behavior and scalar result are preserved.
3. **Given** a dependent session-based Python model, **When** the model executes, **Then** the required function is available in the model's actual Spark session.

---

### User Story 3 - Register Functions Across Dependency and Session Boundaries (Priority: P1)

A dbt-spark operator wants selected functions registered in every Spark session and dbt worker that consumes them, in dependency order. The operator does not want a function from a previous invocation or an unrelated session to be assumed available.

**Why this priority**: Correct session and dependency behavior prevents sporadic missing-function failures in concurrent builds.

**Independent Test**: Run a multi-threaded build with SQL and Python functions and different consumers, including creation of a distinct Spark session.

**Acceptance Scenarios**:

1. **Given** functions and models connected through the dbt graph, **When** dbt executes the build, **Then** functions register before their direct or transitive consumers execute.
2. **Given** a new Spark session is used during the invocation, **When** a dependent consumer executes in that session, **Then** dbt makes the successfully built function definitions available first.
3. **Given** a model-only selection whose function ancestor was not selected, **When** the model references the function, **Then** dbt fails before execution and directs the user to include the function in the selection.

---

### User Story 4 - Reject Ambiguous or Unsafe Function Configuration (Priority: P1)

A project author wants invalid function scope, names, types, volatility, grants, or function kinds rejected before mutation. The author wants errors that identify the function and are suitable for correcting project configuration.

**Why this priority**: Validation before mutation protects existing functions and prevents unsupported requests from appearing successful.

**Independent Test**: Submit valid and invalid SQL and Python function configurations and verify all rejected cases fail before registration or database mutation.

**Acceptance Scenarios**:

1. **Given** a function without an explicit supported session scope or with a persistent scope, **When** dbt builds it, **Then** dbt rejects the configuration with an actionable scope error.
2. **Given** duplicate physical function names, invalid identifiers, or invalid argument or return types, **When** dbt validates the resources, **Then** neither existing function nor definition is overwritten.
3. **Given** unsupported function kinds, argument defaults, overloads, volatility values, grants, or persistent documentation, **When** dbt validates the resource, **Then** dbt rejects the unsupported configuration before mutation.
4. **Given** a Python function whose runtime declaration differs from the Spark driver environment, **When** dbt validates it, **Then** dbt fails instead of claiming interpreter compatibility.

---

### User Story 5 - Preserve an Invocation-Local Function Lifecycle (Priority: P2)

A dbt-spark operator wants temporary functions to live only for the current invocation, with success and cleanup behavior that does not affect caller-owned sessions or unrelated functions.

**Why this priority**: Session-scoped functions must not be mistaken for deployed warehouse objects or leave state beyond their supported lifetime.

**Independent Test**: Run a build, verify cleanup and session isolation, then run a later invocation that omits rebuilding the function.

**Acceptance Scenarios**:

1. **Given** a successfully built function, **When** the invocation ends, **Then** dbt clears the invocation definitions and removes only temporary functions owned by that invocation.
2. **Given** a caller-owned Spark session, **When** dbt completes or fails, **Then** dbt leaves the session running.
3. **Given** a later invocation without the function in its selection, **When** it tries to use that function name, **Then** dbt reports that the function is unavailable instead of finding a stale or deployed definition.
4. **Given** cleanup fails after a successful build or after an earlier build or query failure, **When** the invocation completes, **Then** dbt reports cleanup without replacing the original failure.

---

### User Story 6 - Protect Existing Databricks and Non-Function Behavior (Priority: P2)

An adapter maintainer wants existing persistent function behavior on Databricks and existing Spark behavior without function resources to remain unchanged.

**Why this priority**: The new session-only behavior must be an opt-in Spark capability and must not alter established backend paths.

**Independent Test**: Run existing adapter function suites and representative non-function Spark suites against the changed implementation.

**Acceptance Scenarios**:

1. **Given** an existing Databricks project, **When** SQL or Python functions build, **Then** dbt preserves the existing persistent backend behavior.
2. **Given** an older supported dbt runtime running a project with no function resources, **When** existing Spark operations execute, **Then** the function feature does not require a dbt core upgrade or alter non-function behavior.
3. **Given** a remote Spark execution method, **When** Python function registration is requested, **Then** dbt rejects it as incompatible with driver-local session registration.

---

### Edge Cases

- A function is unchanged across repeated builds in the same invocation.
- A function body changes and Spark replacement behavior differs from the declared signature.
- SQL and Python resources use the same physical name.
- A temporary name duplicates a built-in or pre-existing function.
- A new session shares the underlying runtime with another session.
- Function registration succeeds in the driver but worker execution fails.
- A catalog configuration exposes function metadata but does not support project function deployment.
- Iceberg table discovery is unable to distinguish tables from views.
- A persistent view or parser extension incompatible with SQL function registration is enabled.
- Cleanup runs after another function or user-owned definition has changed the same name.
- A Python function body contains syntax, closure, or secret-dependent input that cannot be safely evaluated.
- The project uses aggregate, table, vectorized, streaming, overloaded, or remote functions outside the supported scope.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The system MUST support native dbt function resources and include selected functions in normal dbt dependency ordering.
- **FR-002**: The system MUST provide opt-in session-scoped scalar function support for SQL and Python implementations.
- **FR-003**: The system MUST reject function resources that omit or do not use the supported session scope.
- **FR-004**: The system MUST register SQL scalar functions with a temporary, unqualified, quoted function name and an explicit scalar return type.
- **FR-005**: The system MUST support scalar SQL expressions and supported scalar query bodies without accepting other SQL function kinds.
- **FR-006**: The system MUST register Python scalar functions with an explicit scalar return type and preserve the declared argument order.
- **FR-007**: The system MUST validate Python parameter names, uniqueness, callable arity, runtime declaration, entry-point name, and return metadata before registration.
- **FR-008**: The system MUST NOT infer or enforce warehouse-style Python input types from argument metadata.
- **FR-009**: The system MUST use the configured Spark session acquisition path for function registration and dependent SQL or Python session execution.
- **FR-010**: The system MUST register successfully built function definitions in each actual consuming session before dependent execution.
- **FR-011**: The system MUST track built definitions by dbt resource identity and source fingerprint and registration by actual session identity.
- **FR-012**: The system MUST publish registration state only after registration succeeds and MUST NOT replay arbitrary failed user work.
- **FR-013**: The system MUST make unchanged definitions idempotent within a session and replace changed definitions only where the engine supports replacement.
- **FR-014**: The system MUST explicitly reject SQL signature changes that the engine cannot replace.
- **FR-015**: The system MUST reject duplicate physical function names under active name rules and MUST NOT overwrite built-in or pre-existing functions.
- **FR-016**: The system MUST perform no function registration or Python source execution during parsing or compilation.
- **FR-017**: The system MUST report a successful function build with normal dbt function-result reporting and no dummy table or SQL result artifact.
- **FR-018**: The system MUST apply supported deterministic or nondeterministic semantics where the selected function language provides them.
- **FR-019**: The system MUST reject unsupported volatility values, grants, persistent documentation, and persistent-only function settings.
- **FR-020**: The system MUST defer function availability checks until execution, while compile-time function references establish dependency ordering.
- **FR-021**: The system MUST fail with actionable guidance when a consuming resource references a function absent from the current invocation selection.
- **FR-022**: The system MUST reject unsupported aggregate, table, vectorized, streaming, overloaded, argument-default, and remote execution function requests.
- **FR-023**: The system MUST preserve existing Databricks persistent function behavior and existing non-function Spark behavior.
- **FR-024**: The system MUST restrict initial support to local Spark session execution and reject remote session-only registration requests.
- **FR-025**: The system MUST clear invocation definitions at completion.
- **FR-026**: The system MUST remove only temporary functions owned by the invocation from sessions it used and MUST leave caller-owned sessions running.
- **FR-027**: The system MUST surface backend, parsing, registration, dependency, and worker execution failures with function identity and original error context.
- **FR-028**: The system MUST reject SQL function registration when enabled runtime configuration is known to prevent correct SQL routine parsing.
- **FR-029**: The system MUST provide table-only catalog discovery for native Spark parser configurations that cannot safely discover views and MUST reject persistent view materialization in that mode.
- **FR-030**: The system MUST keep session function lifecycle, temporary function names, and catalog table metadata separate.
- **FR-031**: The system MUST NOT expose credentials, authorization headers, profile objects, or full session configuration through function closures or error messages.
- **FR-032**: The system MUST treat function source as trusted executable project code and MUST NOT present syntax validation or registration as a security boundary.

### Key Entities

- **Function Resource**: A dbt resource containing implementation language, arguments, return metadata, and source body.
- **Scalar SQL Function**: A temporary function whose scalar body is evaluated by Spark SQL.
- **Scalar Python Function**: A temporary function whose row-at-a-time body is evaluated by compatible Python workers.
- **Invocation Registry**: The dbt-internal record of successfully built function definitions for one invocation.
- **Session Registration**: The mapping between an actual Spark session and the definitions successfully registered in it.
- **Dependent Consumer**: A SQL model or session-based Python model that invokes one or more registered functions.
- **Temporary Function Name**: The unqualified function identifier owned by the current invocation.
- **Table-Only Catalog Mode**: Catalog behavior that discovers and consumes tables without persistent view discovery or materialization.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: In 100 percent of covered builds with selected SQL or Python functions and dependent models, every consuming session receives the required functions before the first consumer execution.
- **SC-002**: SQL and Python function builds complete with normal dbt function results and no table artifact or dummy SQL statement in every covered successful test.
- **SC-003**: 100 percent of covered invalid scope, name, type, volatility, persistence, and unsupported-kind configurations fail before any function mutation.
- **SC-004**: Rebuilding an unchanged function registers it at most once per actual session and source fingerprint; rebuilding a changed supported function replaces or rejects it according to engine capability.
- **SC-005**: In all covered duplicate-name and pre-existing-name cases, neither the duplicate resource nor an unrelated existing function is overwritten.
- **SC-006**: In all covered model-only selections, dbt reports the missing selected function with the required-build guidance before consumer execution.
- **SC-007**: Invocation cleanup removes only current-invocation temporary functions and leaves caller-owned sessions running in 100 percent of covered completion and failure cases.
- **SC-008**: SQL and Python function consumers succeed across at least the tested Spark 4.x and dbt core feature-runtime matrix, including null, integer, decimal, string, and multi-partition worker cases.
- **SC-009**: In a Polaris-backed Iceberg test environment, table models consume SQL and Python functions without claiming that the functions were deployed as persistent catalog objects.
- **SC-010**: Existing Databricks function suites and representative non-function Spark suites pass unchanged, with no session-only behavior leakage.
- **SC-011**: 100 percent of covered parser, worker, registration, dependency, and cleanup failures surface actionable function-specific errors and never a false success.
- **SC-012**: User documentation distinguishes session registration from persistent deployment and identifies unsupported execution and function kinds before users attempt unsupported builds.

## Assumptions

- Project function source is trusted and operators provision compatible Spark driver and worker Python environments.
- The dbt runtime is feature-capable for native function resources and at least the minimum supported function runtime is certified separately.
- The implementation is opt-in and applies only to explicit session-scoped Spark functions.
- Temporary functions are not persistent catalog objects and do not survive process termination or become available in unrelated sessions.
- Existing dbt-spark session acquisition and dbt adapter result conventions remain the default integration mechanisms.
- Polaris supplies table-catalog services and does not provide an independently verified persistent project-function deployment lifecycle.
- Python argument metadata describes invocation shape and return behavior but does not establish a worker security boundary or warehouse-style input enforcement.
- Existing dbt-spark table, view, grant, documentation, and test conventions remain unchanged outside function registration.

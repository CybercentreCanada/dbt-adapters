# Feature Specification: Spark Streaming Models

**Feature Branch**: `[003-spark-streaming-models]`

**Created**: 2026-11-27

**Status**: Draft

**Input**: User description: "Create a specification from [dbt-spark/specs/spec-design-spark-streaming-models.md](vscode-remote://wsl%2Bubuntu-24.04/home/jbisson/github/dbt-adapters/dbt-spark/specs/spec-design-spark-streaming-models.md)"

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Start a Persistent Streaming Model (Priority: P1)

A dbt-spark user wants to run a SQL or Python model as a persistent streaming query that continuously writes results to a target table. The user expects dbt to validate that the model is eligible, initialize a missing target, and start the query without requiring manual Spark setup.

**Why this priority**: Starting a valid persistent query is the core capability and delivers the primary user value.

**Independent Test**: Run valid SQL and Python streaming models through dbt against a local Spark session and verify that each creates or uses the expected target and starts one query.

**Acceptance Scenarios**:

1. **Given** a SQL or Python model configured for streaming, **When** the model runs with the supported execution environment, **Then** dbt evaluates the model and starts a persistent query whose identity is the target table.
2. **Given** a valid streaming model and a missing target table, **When** the query starts, **Then** dbt creates an empty target with the model output schema and applies the requested table settings.
3. **Given** a streaming model configured with an unsupported execution method or one that omits the required method, **When** dbt compiles the model, **Then** dbt rejects it with an explicit compatibility error.

---

### User Story 2 - Control Query Startup and Waiting (Priority: P1)

A model author wants to control where streaming progress state is stored and whether a dbt invocation waits for the query to terminate. The author expects stable checkpoint and trigger defaults while retaining model-level overrides.

**Why this priority**: Recoverable progress and invocation behavior are essential operational contracts for persistent queries.

**Independent Test**: Run models with default, environment-defined, and model-defined checkpoint and trigger settings, with waiting disabled and enabled.

**Acceptance Scenarios**:

1. **Given** no model checkpoint setting, **When** the query starts, **Then** dbt resolves the checkpoint location from the environment or documented default and uses a target-specific location.
2. **Given** no model trigger setting, **When** the query starts, **Then** dbt uses the environment trigger or the documented default processing interval.
3. **Given** waiting is disabled, **When** dbt starts the query, **Then** dbt returns without waiting for termination.
4. **Given** the resolved waiting setting is true, **When** dbt starts or reuses the query, **Then** dbt waits for the query to terminate. An explicit model setting takes precedence over the behavior flag, including when the model sets it to false.

---

### User Story 3 - Read Streaming Inputs Safely (Priority: P1)

A dbt-spark user wants SQL and Python models to consume dbt-managed model and source tables as streaming inputs without duplicate or ambiguous relation resolution.

**Why this priority**: Correct input resolution is necessary for both supported model languages and prevents models from silently querying the wrong data.

**Independent Test**: Execute SQL models with referenced `ref()` and `source()` inputs and Python models with adapter-managed table reads, including valid and invalid option combinations.

**Acceptance Scenarios**:

1. **Given** a SQL streaming model declares model or source inputs, **When** the compiled model is evaluated, **Then** dbt reads each declared input as a streaming table and resolves it within the model without changing comments or string literals.
2. **Given** a declared SQL input is not referenced by the model, **When** dbt prepares the model, **Then** dbt fails with an explicit error identifying the unused input.
3. **Given** a SQL model cannot be safely analyzed for relation rewrites, **When** dbt prepares the model, **Then** dbt fails instead of producing an incorrect query.
4. **Given** a Python model requests a dbt-managed table input, **When** the model reads that input, **Then** dbt applies the configured streaming read settings.
5. **Given** a Python model uses its own direct streaming read call, **When** adapter-managed read settings are configured, **Then** those settings do not modify the user-authored read.

---

### User Story 4 - Validate Streaming and Sink Configuration (Priority: P1)

A model author wants malformed or unsupported streaming configuration rejected before a target is mutated. The author also expects supported options to be clearly identified and option values to be unambiguous.

**Why this priority**: Early validation protects targets and gives users actionable errors instead of silent misconfiguration.

**Independent Test**: Submit supported and unsupported read and write option mappings, invalid types, legacy names, and incompatible table formats.

**Acceptance Scenarios**:

1. **Given** a streaming read or write option mapping contains an unsupported name or value, **When** dbt validates the model, **Then** dbt rejects the configuration with the invalid option and expected value form.
2. **Given** a boolean-like streaming option is configured with a value other than the text `"true"` or `"false"`, **When** dbt validates the model, **Then** dbt rejects the value.
3. **Given** a nonempty write-option mapping is configured for a sink format other than the supported format, **When** dbt validates the model, **Then** dbt rejects the configuration. An empty mapping is accepted.
4. **Given** the legacy streaming option name is used, **When** dbt validates the model, **Then** dbt directs the user to the supported write option name.
5. **Given** streaming-only options are used on a non-streaming materialization, **When** dbt validates the model, **Then** dbt rejects the configuration.

---

### User Story 5 - Reuse an Active Query and Preserve Target Metadata (Priority: P1)

A dbt-spark user wants repeated invocations to avoid starting duplicate writers for the same target. The user also expects existing target configuration and adapter metadata to remain synchronized.

**Why this priority**: Active-query reuse prevents duplicate writers and repeated runs must not damage or drift existing target metadata.

**Independent Test**: Run a streaming model twice while the first query is active, then vary model code and options and verify reuse, reporting, and metadata synchronization.

**Acceptance Scenarios**:

1. **Given** an active query already uses the target name, **When** the model runs again, **Then** dbt skips model evaluation and query startup and reuses the active query.
2. **Given** an active query exists and read or write settings changed, **When** dbt reuses the query, **Then** dbt reports that the changed settings require an external query restart to take effect.
3. **Given** the target already exists, **When** dbt starts or reuses the query, **Then** dbt validates partition compatibility and synchronizes configured table properties.
4. **Given** grants, documentation, or constraints are configured, **When** dbt handles an existing target, **Then** the existing adapter mechanisms preserve them.

---

### User Story 6 - Understand Stream Lifecycle Boundaries (Priority: P2)

An operator wants clear, predictable behavior when a query is already running or is stopped outside dbt. The operator expects dbt to report known lifecycle limitations rather than implying that it supervises or reconciles the query.

**Why this priority**: Persistent queries have longer lifetimes than ordinary dbt invocations, so explicit lifecycle boundaries prevent unsafe assumptions.

**Independent Test**: Change model code or options after a query starts and verify reuse, lack of automatic restart or stop, and clear reporting.

**Acceptance Scenarios**:

1. **Given** model code or streaming options change while a target query is active, **When** dbt runs again, **Then** dbt does not apply the changes to the active query.
2. **Given** a user stops the active query outside dbt and reruns the model, **When** no active target query remains, **Then** dbt may evaluate the model and start a new query.
3. **Given** a query continues after dbt returns, **When** waiting is disabled, **Then** dbt does not claim to monitor or supervise ongoing query health.
4. **Given** checkpoint state is deleted or migrated, **When** that operational action occurs, **Then** dbt does not perform checkpoint cleanup or lifecycle migration automatically.

---

### Edge Cases

- The streaming model returns a non-tabular result or a batch table instead of a streaming table.
- A target table exists but is not compatible with the configured partitioning or sink format.
- SQL parsing cannot preserve a relation rewrite because of unsupported SQL syntax.
- A SQL model declares an input that it does not reference.
- Checkpoint or sink storage is unavailable or not persistent for the Spark driver lifetime.
- A read or write option mapping has incorrect container, key, or value types.
- An active query belongs to the target while another dbt invocation attempts to start or reuse it concurrently.
- The target is deleted or moved while a query is active.
- Full refresh or replacement is requested for a streaming target.
- The Spark session ends while dbt or the query is running.
- A direct Python streaming read uses a connector or trigger that differs from adapter-managed table reads.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The system MUST support the streaming materialization for both SQL and Python dbt models.
- **FR-002**: The system MUST require the supported Spark-session execution environment and reject missing or unsupported execution methods during compilation.
- **FR-003**: The system MUST evaluate SQL and Python model output as a streaming table and reject unsupported result types or batch tables with actionable errors.
- **FR-004**: The system MUST initialize a missing target before starting a new query, using the streaming output schema and the configured table settings.
- **FR-005**: The system MUST derive the persistent query identity from the target table name.
- **FR-006**: The system MUST resolve a target-specific checkpoint location from model configuration, environment configuration, and a documented default, in that precedence order.
- **FR-007**: The system MUST resolve the trigger from model configuration, environment configuration, and a documented default, in that precedence order.
- **FR-008**: The system MUST use a processing-time trigger for newly started queries.
- **FR-009**: The system MUST return without waiting by default and MUST wait for termination when the resolved setting is true. An explicit model setting overrides the behavior flag, including an explicit false.
- **FR-010**: The system MUST reuse an active query with the target identity and MUST NOT evaluate the model or start a duplicate query in that case.
- **FR-011**: The system MUST report that changed model code or streaming read and write settings do not affect an active query and require an external restart.
- **FR-012**: The system MUST read declared SQL model and source inputs as streaming table inputs and rewrite them to the model's internal execution context.
- **FR-013**: The system MUST preserve SQL comments, string literals, aliases, and non-input query semantics while rewriting declared relations.
- **FR-014**: The system MUST reject declared SQL inputs that are not referenced by the compiled model or that cannot be safely parsed and rewritten.
- **FR-015**: The system MUST use streaming table reads for adapter-managed Python model and source inputs and apply configured streaming read settings.
- **FR-016**: The system MUST NOT apply adapter-managed read settings to direct Python streaming read calls authored by the model.
- **FR-017**: The system MUST validate streaming read mappings as supported option names with string values and valid option-specific formats.
- **FR-018**: The system MUST validate streaming write mappings as supported options with string values and valid option-specific formats.
- **FR-019**: The system MUST reject boolean-like option values unless they are the strings `"true"` or `"false"`.
- **FR-020**: The system MUST reject nonempty write-option mappings when the sink format is not the supported streaming table format, while accepting an empty mapping.
- **FR-021**: The system MUST reject the legacy streaming option name and direct users to the supported write option name.
- **FR-022**: The system MUST reject streaming read and write options on materializations other than streaming.
- **FR-023**: For an existing target, the system MUST validate partition compatibility and synchronize configured table properties before starting or reusing a query.
- **FR-024**: The system MUST preserve grants, documentation, constraints, and existing target metadata behavior through established adapter mechanisms.
- **FR-025**: The system MUST not stop or restart active queries, migrate or delete checkpoints, or supervise ongoing query health.
- **FR-026**: The system MUST keep streaming models distinct from bounded incremental and microbatch execution.
- **FR-027**: The system MUST document unsupported lifecycle, mixed-input, trigger, observability, schema-evolution, and full-refresh capabilities so they are not mistaken for implemented behavior.

### Key Entities

- **Streaming Model**: A SQL or Python dbt model whose output is a persistent Spark streaming table.
- **Target Relation**: The persistent table receiving the streaming query output.
- **Streaming Query**: The active Spark query identified by the target relation name.
- **Checkpoint**: Durable Spark-managed progress and state stored at a target-specific stable location.
- **Streaming Input**: A dbt model or source relation converted into a streaming table read.
- **Read Options**: Validated settings applied only to adapter-managed streaming input reads.
- **Write Options**: Validated settings applied only when starting a compatible streaming sink query.
- **Existing Target**: A target table that already exists and requires compatibility and metadata handling.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: In 100 percent of valid SQL and Python streaming test cases with no active query for the target, dbt starts exactly one query with the target-derived identity and target-specific checkpoint location.
- **SC-002**: A second invocation while the target query is active reuses that query in 100 percent of tested cases and does not evaluate the model or start a duplicate query.
- **SC-003**: 100 percent of unsupported execution methods, non-streaming outputs, malformed read options, malformed write options, legacy option names, and incompatible materializations fail compilation or execution with actionable errors.
- **SC-004**: Missing targets receive the streaming output schema and configured table settings before query startup in 100 percent of successful test cases.
- **SC-005**: Existing targets receive partition compatibility checks and table-property synchronization before query startup or reuse in 100 percent of covered cases.
- **SC-006**: Both waiting and non-waiting modes produce the documented invocation outcome in every covered SQL and Python test case.
- **SC-007**: SQL input rewriting preserves comments and string literals and rejects all declared-but-unreferenced inputs in the covered edge-case suite.
- **SC-008**: In 100 percent of covered lifecycle cases, a repeat run reuses the active query without stopping or restarting it or deleting or migrating its checkpoint; after an external stop, a subsequent run can start a new query using the configured checkpoint location.

## Assumptions

- The certified execution environment is the supported Spark-session-based model execution path and remains available for the lifetime of the query.
- `tmp/dbt-streaming-checkpoints` is the default checkpoint parent, `60 seconds` is the default trigger, and waiting is disabled unless explicitly enabled.
- The Apache Iceberg table format is the default streaming sink and reader and writer option validation is Iceberg-aware.
- SQL streaming inputs are all treated as streaming inputs; batch-dimension joins are not supported by this contract.
- Stable checkpoint storage, query shutdown, checkpoint retention, and checkpoint cleanup are operator responsibilities.
- Existing dbt-spark adapter conventions govern grants, documentation, constraints, partition synchronization, test fixtures, and changelog practices.

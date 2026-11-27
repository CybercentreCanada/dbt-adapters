# Feature Specification: Iceberg Write Order

**Feature Branch**: `[001-iceberg-write-order]`

**Created**: 2026-11-27

**Status**: Draft

**Input**: User description: "Create a specification from [dbt-spark/specs/spec-design-iceberg-write-order.md](vscode-remote://wsl%2Bubuntu-24.04/home/jbisson/github/dbt-adapters/dbt-spark/specs/spec-design-iceberg-write-order.md)"

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Configure a New Ordered Table (Priority: P1)

A dbt-spark model author wants to declare that a newly created Iceberg table should use a chosen column sequence for subsequent batch writes. The author provides the desired columns, directions, and null placement in the model configuration.

**Why this priority**: This is the primary value of the feature and must establish the write policy before initial model data is written.

**Independent Test**: Create a SQL or Python Iceberg table model with an ordered configuration and verify that the resulting table policy and initial-write behavior match the configured order.

**Acceptance Scenarios**:

1. **Given** a new supported Iceberg table model with a nonempty write order, **When** the model runs, **Then** the table is created and policy is established before model data is inserted.
2. **Given** a new supported Iceberg table model with no write order or an empty list, **When** the model runs, **Then** the table is configured as unordered before model data is inserted.
3. **Given** the same normalized write order is configured in SQL and Python models, **When** both models run, **Then** both produce the same table policy.

---

### User Story 2 - Synchronize an Existing Incremental Table (Priority: P1)

A model author changes or removes a write-order setting for an existing incremental Iceberg table. The system refreshes authoritative table metadata, determines whether the policy differs, and applies the change before incremental data is written.

**Why this priority**: Keeping existing models synchronized prevents configuration drift and avoids unnecessary policy changes.

**Independent Test**: Run an existing incremental model with a changed policy, an equivalent policy, and a cleared policy, then verify policy state and whether an update occurred.

**Acceptance Scenarios**:

1. **Given** an existing table whose write order differs from the model configuration, **When** incremental data is prepared, **Then** the policy is updated before target data writes begin.
2. **Given** an existing table whose write order is equivalent to the model configuration despite differences in implied defaults or insignificant formatting, **When** the model runs, **Then** no policy update occurs.
3. **Given** an existing ordered table with the setting omitted or set to an empty list, **When** the model runs, **Then** the table policy becomes unordered.

---

### User Story 3 - Preserve Atomic Replacement Behavior (Priority: P1)

A model author uses table replacement or full refresh on an existing Iceberg target. A failed replacement must preserve the old target, while a successful replacement must receive the desired final policy after the initial replacement write.

**Why this priority**: Atomic replacement safety is a compatibility requirement that must not be weakened by write-order synchronization.

**Independent Test**: Inject replacement-write success and failure cases and verify target preservation, policy outcomes, and reported errors.

**Acceptance Scenarios**:

1. **Given** an existing target and a replacement write that fails, **When** dbt reports the result, **Then** the previous target data and policy remain accessible and unchanged.
2. **Given** a successful replacement and a successful policy synchronization, **When** the run completes, **Then** the replacement target has the configured final policy.
3. **Given** a successful replacement followed by a policy synchronization failure, **When** dbt reports the result, **Then** the run fails explicitly, the replacement remains in place, and no unsafe rollback is attempted.

---

### User Story 4 - Reject Invalid or Unsupported Configuration (Priority: P2)

A model author enters an invalid value or uses write-order configuration on an unsupported model or runtime. The system identifies the problem before any target table is mutated or data is written.

**Why this priority**: Early validation protects target data and provides actionable failures instead of silently skipping configuration.

**Independent Test**: Submit invalid values and unsupported surfaces and verify that validation occurs before target mutation and that omission retains existing behavior.

**Acceptance Scenarios**:

1. **Given** a scalar string, null value, empty term, malformed clause, unsupported expression, or duplicate column reference, **When** the model is validated, **Then** the run fails with a model-specific error before target mutation.
2. **Given** explicit write-order configuration on an unsupported runtime, table format, or non-table model, **When** the model runs, **Then** the run fails with actionable compatibility guidance.
3. **Given** no write-order configuration on an unsupported surface, **When** the model runs, **Then** existing materialization behavior remains unchanged.

---

### User Story 5 - Diagnose Metadata and Operation Failures (Priority: P2)

An operator needs clear, reliable outcomes when table metadata is incomplete or an operation fails. Unknown write order must never be interpreted as unordered.

**Why this priority**: Silent metadata fallback can make dbt appear successful while leaving policy drift or data at risk.

**Independent Test**: Return ordered, unordered, incomplete, redacted, and malformed metadata and inject synchronization and cleanup failures.

**Acceptance Scenarios**:

1. **Given** incomplete cached metadata, **When** the system needs the current policy, **Then** it obtains authoritative table metadata or fails before target data writes.
2. **Given** metadata that cannot establish ordered or unordered state, **When** the model runs, **Then** dbt reports an actionable error and never silently treats the state as unordered.
3. **Given** a policy update or cleanup operation fails, **When** dbt reports the result, **Then** the original and cleanup failures are surfaced clearly and only operation-owned targets are eligible for cleanup.

---

### Edge Cases

- `write_order` is omitted versus explicitly set to an empty list.
- A scalar string or explicit null is supplied instead of a list.
- A term contains whitespace, keyword casing differences, omitted direction, or omitted null placement.
- Identifiers contain spaces, commas, dots, escaped backticks, or qualifier text.
- A term contains duplicate column references, transforms, sort expressions, or arbitrary SQL.
- Existing metadata says nothing, is incomplete, redacted, malformed, or changes between reads.
- Multiple microbatches target the same relation within one invocation.
- Internal staging or temporary relations are used during a model run.
- A new target creation or initial insertion fails after schema is created.
- An ownership marker changes between target discovery and cleanup.
- A table uses an unsupported format version or the runtime lacks required SQL support.
- Policy synchronization occurs after successful replacement or full refresh.
- Existing data files and table-format properties must remain unchanged by policy updates.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The system MUST provide one model configuration named `write_order` for ordered column terms.
- **FR-002**: The system MUST distinguish an omitted `write_order` from an explicitly configured empty list.
- **FR-003**: Omitted or empty `write_order` MUST request an unordered policy on supported Iceberg targets.
- **FR-004**: The system MUST accept a list of column-sort terms, each restricted to a column reference with optional direction and null placement. No numeric maximum is imposed on the list; unsupported expression syntax is rejected.
- **FR-005**: The system MUST preserve term sequence and normalize omitted direction to ascending and omitted null placement according to ascending-first or descending-last defaults.
- **FR-006**: The system MUST ignore insignificant keyword and whitespace differences without changing identifier semantics.
- **FR-007**: The system MUST reject scalar strings, null values, non-string entries, blank terms, malformed clauses, transforms, arbitrary expressions, and duplicate column references before target mutation.
- **FR-008**: The system MUST apply equivalent parsing and normalization semantics to SQL and Python models and supported table format versions.
- **FR-009**: The system MUST reject explicit configuration on unsupported runtimes, formats, views, ephemeral models, streaming materializations, and non-Iceberg targets.
- **FR-010**: Models without explicit configuration MUST preserve existing behavior on unsupported surfaces.
- **FR-011**: For a new target, the system MUST establish the requested policy before inserting model data.
- **FR-012**: For an existing incremental target, the system MUST refresh metadata and synchronize the policy before target data modification.
- **FR-013**: The system MUST avoid a policy update when the existing and desired policies are semantically equivalent.
- **FR-014**: The system MUST synchronize each target at most once per invocation for batch microbatch execution.
- **FR-015**: The system MUST preserve atomic replacement behavior and apply the desired final policy after a successful replacement write.
- **FR-016**: The system MUST capture write-order state in structured relation metadata rather than relying only on cached listing text.
- **FR-017**: The system MUST use fresh authoritative metadata before an existing-target comparison and MUST fail clearly if the state remains unknown.
- **FR-018**: The system MUST render explicit ordered policy updates and clear-policy updates safely, with identifiers rendered without unintended SQL interpretation.
- **FR-019**: The system MUST validate syntax before target mutation and require a safe mechanism to verify column existence and eligibility before data mutation.
- **FR-020**: The system MUST not rewrite existing data files or change table format merely because write order changes.
- **FR-021**: The system MUST document configuration, compatibility boundaries, lifecycle exceptions, failures, and examples.
- **FR-022**: The system MUST preserve existing materialization behavior for schema changes, grants, hooks, partitioning, properties, incremental strategies, staging cleanup, and SQL/Python submission.
- **FR-023**: The system MUST leave a pre-existing target intact if a new-target or replacement operation fails outside its ownership boundary.
- **FR-024**: The system MUST surface the original operation failure together with any cleanup failure and must not make cleanup ownership dependent solely on an earlier absence check.
- **FR-025**: The system MUST not install or enable runtime extensions dynamically or expose credentials in source-controlled test configuration.

### Key Entities

- **Write-Order Term**: A sort term restricted to a column reference, direction, and null placement.
- **Desired Write Order**: Whether the author explicitly configured the feature and the normalized ordered or unordered policy.
- **Current Write Order**: Ordered, unordered, or unknown state, together with metadata source and normalized terms.
- **Target Relation**: The user-facing table being created or modified.
- **Staging Relation**: An internal relation used to prepare data and not a target for write-order policy inheritance.
- **Synchronization Outcome**: The result of comparing desired and current policy, including no update, ordered update, unordered update, or unresolved metadata.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: 100 percent of valid SQL and Python model configurations derive the same normalized policy for equivalent inputs across supported table format versions.
- **SC-002**: Invalid configuration and unsupported explicit configuration are rejected before target mutation in all covered test cases.
- **SC-003**: Existing targets receive at most one policy synchronization in an invocation with multiple microbatches.
- **SC-004**: Equivalent write-order configurations produce no policy update in 100 percent of tested repeat-run cases.
- **SC-005**: Both successful and failed replacement scenarios preserve the documented target and policy outcomes in every covered test case.
- **SC-006**: At least one live certification run demonstrates both supported table format versions and SQL and Python paths on the documented certified runtime.
- **SC-007**: 100 percent of unknown, incomplete, redacted, or malformed metadata cases either resolve authoritatively or fail before target data writes.
- **SC-008**: Policy changes leave historical data files, table formats, partitioning, grants, and existing hooks unchanged in tested scenarios.

## Assumptions

- The certified runtime baseline is the dbt-spark target's Spark 4.1.x line, verified on Spark 4.1.4 with a compatible Iceberg runtime and an Iceberg-capable catalog.
- Iceberg table format versions 2 and 3 are in scope; format version 1 and automatic format upgrades are out of scope.
- Spark runtimes outside the separately certified minor line retain existing behavior unless explicit write-order configuration requires validation and rejection.
- New-target policies are established before initial data insertion, but replacement or full-refresh writes retain the documented exception of applying the final policy after successful replacement.
- Existing data is not physically reorganized when policy changes.
- The feature is limited to batch table and incremental materializations; views, ephemeral models, streaming materializations, and non-Iceberg tables are out of scope.
- Existing repository conventions for credentials, testing fixtures, documentation, changelogs, code quality, and adapter behavior apply.

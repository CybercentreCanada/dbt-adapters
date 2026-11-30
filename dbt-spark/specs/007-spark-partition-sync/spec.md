# Feature Specification: Spark Partition Sync Check

**Feature Branch**: `007-spark-partition-sync`

**Created**: 2026-11-27

**Status**: Draft

**Input**: User description: "Specification design for the dbt-spark `check_partition_sync` behavior flag, based on [spec-design-spark-flag-check-partition-sync.md](../spec-design-spark-flag-check-partition-sync.md)."

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Detect Existing Iceberg Partition Drift (Priority: P1)

As a dbt-spark adapter maintainer or model author, I want an enabled partition
sync check to compare the configured partition expressions with an existing
Iceberg table's partition specification so that unintended layout differences
are visible before incremental or streaming execution continues.

**Why this priority**: Detecting drift addresses the primary correctness risk
and prevents silently assuming that a pre-existing target matches the model
configuration.

**Independent Test**: Enable the check for an existing Iceberg target with
equivalent, drifted, and unpartitioned specifications, then verify that no
diagnostic is emitted for equivalence, an appropriate diagnostic is emitted for
drift, and invalid metadata or configuration fails explicitly.

**Acceptance Scenarios**:

1. **Given** the partition sync check is enabled for an Iceberg model and the
   existing partition specification is equivalent to the configured
   specification, **When** the check runs, **Then** execution continues without
   a drift warning or error.
2. **Given** the partition sync check is enabled for an Iceberg model and the
   existing partition specification differs in order or transform arguments,
   **When** the check runs, **Then** the result identifies drift and includes
   the desired and existing specifications.
3. **Given** a valid unpartitioned Iceberg table and no partition configuration,
   **When** the check runs, **Then** the specifications are treated as equivalent.

---

### User Story 2 - Choose Advisory or Blocking Drift Handling (Priority: P2)

As an adapter user, I want drift handling to support advisory adoption or
blocking enforcement so that teams can observe mismatches before making them
fail execution.

**Why this priority**: Independent warning and raising controls allow gradual
rollout without conflating opt-in detection with enforcement.

**Independent Test**: Exercise both warning and raising modes with the same
drifted specification and verify that one warns while continuing and the other
fails with a diagnostic containing both specifications.

**Acceptance Scenarios**:

1. **Given** partition drift is found and warning-only handling is configured,
   **When** the check runs, **Then** a warning identifies the relation and both
   specifications and execution continues.
2. **Given** partition drift is found and blocking handling is configured,
   **When** the check runs, **Then** execution fails with a diagnostic containing
   the relation, desired partitions, and existing partitions.
3. **Given** blocking is configured but detection is not enabled, **When** a
   partition check is invoked, **Then** no metadata read or partition comparison
   occurs.

---

### User Story 3 - Preserve Existing Incremental and Streaming Behavior (Priority: P3)

As a dbt-spark user, I want partition sync detection to apply only at existing
targets that can actually be evaluated so that newly created targets, active
streaming queries, and non-Iceberg targets are not altered or incorrectly
checked.

**Why this priority**: Call-site boundaries prevent false warnings and ensure
the check remains observational rather than a partition reconciliation feature.

**Independent Test**: Exercise incremental and streaming call paths with
new, existing, non-Iceberg, and Iceberg targets, then verify metadata and
comparison behavior follows the target and format guards.

**Acceptance Scenarios**:

1. **Given** an incremental target does not already exist, **When** materialization
   runs, **Then** no partition sync check is performed.
2. **Given** an existing-target incremental or streaming execution supplies an
   explicit Iceberg format, **When** the check is reached, **Then** the existing
   target is evaluated once per applicable invocation guard.
3. **Given** a target is not explicitly identified as Iceberg, **When** the
   materialization reaches the check, **Then** no metadata is read and the target
   is not treated as a default-format Iceberg table.
4. **Given** streaming execution encounters partition drift, **When** the
   diagnostic is produced, **Then** an active query is not stopped or altered
   by the check.

---

### Edge Cases

- The detection flag is omitted or false, including when partition configuration
  is invalid or no partition configuration is supplied.
- The supplied format is null or differs from Iceberg.
- Partition configuration is null, an empty list, or a single expression string.
- A table is validly unpartitioned, with no partition clause.
- Table metadata is malformed, missing a DDL string, or returns an unexpected
  row or result shape.
- Configured expressions contain insignificant whitespace or equivalent quoting.
- Configured identifiers are quoted, contain punctuation or escaped backticks,
  or differ only by session case-sensitivity rules.
- Partition transform order or arguments differ.
- Existing metadata read access fails.
- A repeated microbatch invocation reaches the same target more than once.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The adapter MUST register partition sync detection as disabled by
  default.
- **FR-002**: The partition sync method MUST perform no metadata read or partition
  normalization when detection is disabled.
- **FR-003**: The partition sync method MUST perform no metadata read or partition
  normalization when the supplied table format is not exactly Iceberg.
- **FR-004**: For enabled Iceberg checks, the adapter MUST retrieve the existing
  partition specification from the target's table DDL.
- **FR-005**: The adapter MUST normalize configured and existing partition
  expressions with one shared grammar and compare them as ordered lists.
- **FR-006**: Normalization MUST ignore insignificant expression spacing and
  equivalent quoting while preserving column order, quoted identifier
  boundaries, transform arguments, and real partition differences.
- **FR-007**: For session connections, identifier comparison MUST follow the live
  Spark case-sensitivity setting. For other connections, identifier comparison
  MUST be case-insensitive.
- **FR-008**: Valid unpartitioned tables and null or empty partition configuration
  MUST normalize to an empty partition specification.
- **FR-009**: Invalid partition configuration, malformed table DDL, and unexpected
  metadata shapes MUST produce an explicit runtime failure even in warning-only
  mode.
- **FR-010**: A drift warning MUST identify the relation and include both desired
  and existing partition specifications.
- **FR-011**: Blocking drift handling MUST fail explicitly and include the
  relation and both partition specifications.
- **FR-012**: Incremental checks MUST run only for existing targets and MUST
  preserve the existing once-per-target microbatch invocation guard.
- **FR-013**: Streaming checks MUST evaluate an existing target before execution
  but MUST NOT stop or alter an active query because of drift.
- **FR-014**: The partition check MUST gate on the supplied format and MUST NOT
  infer an Iceberg format from a missing or null raw format value.
- **FR-015**: The partition check MUST NOT alter, evolve, or repair an existing
  table's partition specification.

### Key Entities

- **Partition Sync Check**: An opt-in validation operation that compares desired
  and existing partition specifications.
- **Partition Specification**: An ordered list of normalized partition
  expressions.
- **Desired Partition Configuration**: The model's null, string, or list
  partition-by value.
- **Existing Table Metadata**: The DDL used to derive an existing table's
  partition clause.
- **Drift Diagnostic**: Warning or error information naming the target and both
  normalized specifications.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: In automated unit coverage, disabled and non-Iceberg invocations
  produce zero metadata reads across both flag values and explicit,
  null, and non-Iceberg formats.
- **SC-002**: 100 percent of equivalent partition cases, including approved
  whitespace and quoting variants, produce no drift diagnostic.
- **SC-003**: 100 percent of order, transform, width, identifier, and malformed
  metadata cases covered by the acceptance suite produce the expected
  equal/drift/error result.
- **SC-004**: A drift warning or error always includes the target and both
  desired and existing partition specifications.
- **SC-005**: Existing-target incremental and streaming call paths are covered
  for format and metadata guards, while newly created or replaced targets remain
  outside the check.
- **SC-006**: Local executable validation demonstrates that malformed
  configuration and metadata fail explicitly even when warning-only handling is
  selected.

## Assumptions

- The existing behavior flag and its separate raising flag remain
  project-level boolean settings.
- Iceberg partition expressions use the established adapter partition
  normalization grammar.
- Metadata access is available when an eligible Iceberg existing target is
  checked.
- The existing table format defaults do not imply that a missing raw format
  value is Iceberg for this check.
- The scope is detection and diagnostics only; partition evolution and automatic
  repair are outside this feature.
- Existing shared partition correctness specifications remain the source of
  normalization semantics.

## Out of Scope and Limitations

- **OS-001**: Evolving, repairing, or recreating an existing table's partition
  specification is excluded. This feature detects drift and reports it only.
- **OS-002**: Inferring Iceberg when the raw configured format is missing or
  null is excluded. A missing raw format bypasses the partition sync check even
  when table creation otherwise defaults to Iceberg.
- **OS-003**: Stopping or altering an already active streaming query in response
  to partition drift is excluded. The check remains observational at the
  existing-target call boundary.

# Research: Iceberg Write Order

## Decision: Use One Shared Write-Order Module

- **Decision**: Implement parsing, normalization, metadata capture, comparisons, validation, and lifecycle operations in `relation_configs/write_order.py`.
- **Rationale**: SQL and generated Python jobs must produce identical semantics, and the standard-library-only module can be copied into generated Python.
- **Alternatives considered**:
  - Separate SQL and Python parsers: rejected because divergent handling of identifiers and defaults would create duplicate behavior.
  - Adapter-only SQL parsing: rejected because generated Python jobs cannot share dbt package state reliably.

## Decision: Certify Spark 4.1.x and Iceberg Formats v2/v3

- **Decision**: Require Spark 4.1.x for explicit configuration and preserve existing behavior when omitted. Certify Spark 4.1.4 with Iceberg 1.12.0 and exercise formats v2/v3.
- **Rationale**: This is the confirmed compatibility boundary and keeps the package-wide Spark minimum unchanged.
- **Alternatives considered**:
  - Package-wide Spark minimum increase: rejected by the confirmed design.
  - Supporting every Spark 4.x minor automatically: rejected until matching runtime artifacts receive separate certification.

## Decision: Distinguish Omission, Unordered, and Unknown

- **Decision**: Omission and an empty list represent the desired unordered policy on supported targets. DESCRIBE or authoritative Iceberg metadata must establish ordered or unordered current state; unknown is never unordered.
- **Rationale**: Clearing a policy and unresolved metadata have different safety implications.
- **Alternatives considered**:
  - Treating missing metadata as unordered: rejected because it can silently preserve policy drift.
  - Relying only on DESCRIBE text: rejected because listing text can be incomplete or presentation-only.

## Decision: Preserve Atomic Replacement

- **Decision**: Use CREATE OR REPLACE or DataFrame V2 replacement for existing targets. Apply write-order synchronization after a successful replacement.
- **Rationale**: The agreed contract preserves atomic publication and avoids custom catalog/JVM integration inside staged writes.
- **Alternatives considered**:
  - Dropping before replacement: rejected because it weakens atomic replacement safety.
  - Ordering inside the replacement write: rejected because no general adapter-wide hook is required or confirmed.

## Decision: Preflight Columns with an Owned Empty Probe

- **Decision**: Validate identifiers and ordering on an empty probe table before touching the user-facing target, and verify ownership before cleanup.
- **Rationale**: Spark's ALTER analysis can validate column existence and eligibility without mutating user data.
- **Alternatives considered**:
  - Validate only when executing against the target: rejected because mutation could occur before semantic validation.
  - Ignore column eligibility until INSERT: rejected because it can postpone validation until a destructive or partial operation.

## Decision: Synchronize Existing Targets Once per Invocation

- **Decision**: Reuse dbt's metadata guard and relation state so each target is refreshed and compared once before applicable DML.
- **Rationale**: Microbatches can share a target and must not cause repeated ALTER operations.
- **Alternatives considered**:
  - Synchronize before every batch: rejected because it can produce redundant work and ALTER failures.

## Decision: Read Authoritative Iceberg Metadata Through Raw Text

- **Decision**: Resolve the latest metadata-log entry and read it through a temporary text view with whole-text mode, then parse raw JSON.
- **Rationale**: Spark JSON schema inference can coerce mixed types and lose nested field IDs; raw text retains identifiers and sort field IDs.
- **Alternatives considered**:
  - Spark inferred JSON: rejected because nested metadata types may be altered.
  - Cached relation listing only: rejected because listing fields can be empty or incomplete.

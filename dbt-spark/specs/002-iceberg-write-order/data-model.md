# Data Model: Iceberg Write Order

## Desired Write Order

Represents model intent after parsing and normalization.

| Field | Type | Meaning |
|---|---|---|
| terms | ordered list | Sort terms in configuration sequence; empty means unordered |

The configuration reader must distinguish omission from an explicit empty list.

## Sort Term

Represents one validated column sort term.

| Field | Type | Meaning |
|---|---|---|
| column | ordered identifier parts | Spark identifier resolution preserving qualified and quoted components |
| direction | ASC or DESC | Normalized sort direction |
| null placement | FIRST or LAST | Normalized null placement |
| transform | identity for public configuration | Arbitrary transforms are rejected |

Normalization rules:

- Omitted direction is `ASC`.
- Ascending omitted null placement is `FIRST`.
- Descending omitted null placement is `LAST`.
- Insignificant keyword casing and whitespace do not change semantics.
- Term sequence is preserved.
- Duplicate columns are rejected using Spark identifier resolution.

## Current Write Order

Represents fresh relation metadata.

| Field | Type | Allowed values |
|---|---|---|
| state | ordered, unordered, unknown | Current policy established from metadata |
| terms | ordered list | Present only when state is ordered |
| source | DESCRIBE, authoritative Iceberg metadata, unavailable | How the state was established |

Unknown metadata cannot compare equal to unordered desired state.

## Synchronization Outcome

| Current | Desired | Result |
|---|---|---|
| Unordered | Unordered | No ALTER |
| Ordered A | Equivalent A | No ALTER |
| Ordered A | Different B | ALTER to B |
| Unordered | Ordered B | ALTER to B |
| Ordered A | Unordered | ALTER to WRITE UNORDERED |
| Unknown | Any | Resolve authoritatively or fail |

## Target Relation

The user-facing relation materialized by SQL or Python.

Feature-owned relation state:

| Field | Type | Constraint |
|---|---|---|
| current_write_order | Current Write Order | Stored as structured metadata; unknown remains distinct from unordered |

Database, schema, identifier, include policy, Iceberg classification, and format version are existing relation attributes used to identify and gate the target; this feature does not add or redefine them.

Staging relations are not targets and do not receive target write-order policy.

## State Transitions

### New Target

1. Validate configuration and runtime compatibility.
2. Preflight on an owned empty probe.
3. Create an owned empty target.
4. Synchronize desired policy.
5. Insert model data.
6. Remove the temporary ownership marker.

### Existing Incremental Target

1. Refresh current policy.
2. Compare desired and current normalized policies.
3. Preflight schema if schema evolution can expose new columns.
4. ALTER only when policies differ.
5. Perform target DML.

### Atomic Replacement Target

1. Require an atomic Iceberg Spark catalog.
2. Preflight on an owned probe.
3. Replace the target atomically.
4. Refresh and synchronize the desired policy.
5. Fail explicitly if post-replacement synchronization fails.

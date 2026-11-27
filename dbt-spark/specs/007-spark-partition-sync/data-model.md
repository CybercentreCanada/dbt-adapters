# Data Model

## Partition Sync Check

| Field | Meaning | Validation |
|---|---|---|
| relation | Existing target relation | Required |
| file_format | Supplied model format | Exact `"iceberg"` enables metadata access |
| partition_by | Desired partition configuration | Null, string, or list of non-empty expressions |
| detection_enabled | Project behavior flag | Boolean; default false |
| raise_on_drift | Project behavior flag | Boolean; default false |

## Partition Specification

Ordered normalized partition expressions.

| Field | Meaning | Validation |
|---|---|---|
| partition_columns | Ordered normalized expressions | Empty for valid unpartitioned tables |

Rules:

- Compare lists in order.
- Preserve transform names and positive integer widths.
- Preserve quoted identifier boundaries.
- Follow live session case sensitivity for session connections.
- Use case-insensitive identifier resolution for other connections.

## Drift Diagnostic

Required fields:

- Relation
- Desired partition specification
- Existing partition specification

Warning mode continues execution. Raising mode terminates with
`DbtRuntimeError`.

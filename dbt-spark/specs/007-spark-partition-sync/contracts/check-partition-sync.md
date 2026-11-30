# Contract: Partition Sync Check

## Adapter Method

```text
adapter.check_partition_sync(relation, file_format, partition_by) -> None
```

Inputs:

- `relation`: existing target relation.
- `file_format`: exact `"iceberg"` or a bypass value.
- `partition_by`: null, one expression string, or a list of expression strings.

Behavior:

| Detection flag | Supplied format | Result |
|---|---|---|
| false | Any | Return without metadata or normalization |
| true | Not exactly `"iceberg"` | Return without metadata or normalization |
| true | `"iceberg"` | Fetch DDL, normalize, compare, then continue, warn, or raise |

## Metadata Contract

The eligible check reads exactly one table DDL result:

- Exactly one row
- Exactly one column
- A non-empty string containing valid CREATE TABLE DDL

Other shapes raise an explicit partition-metadata runtime error.

## Drift Contract

On drift, warning mode logs the relation, desired partitions, and existing
partitions and continues. Raising mode raises `DbtRuntimeError` with the
relation, desired partitions, and existing partitions.

Invalid configuration or malformed DDL raises even in warning mode. No result
evolves or repairs partitions.

## Call-site Contract

- Incremental checks run only through the existing-target metadata-sync path
  and retain the once-per-target microbatch guard.
- Streaming checks run for an existing target before starting or reusing a
  query.
- Streaming and incremental callers pass the raw configured format; a missing
  or null value bypasses the check and is not replaced with `"iceberg"`.
- Drift handling does not stop, alter, or recreate an active streaming query.
- Parse-only adapter evaluation is a no-op.

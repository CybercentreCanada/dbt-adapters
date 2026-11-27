# Contract: Version Partition Assertion

This feature exposes no new public API. The only interface it introduces is the test assertion contract, which every setup must satisfy (FR-002, FR-003, FR-006, FR-007).

## Inputs

- `version`: `1` or `2`
- `relation`: the version table's relation
- `phase`: `"build 1"` or `"build 2"`

## Checks (in order, per version, per phase)

1. The dbt result for the version node has status `success`, with 2 successful batches and 0 failed batches.
2. The partition fields parsed from `SHOW CREATE TABLE` equal `['hours(event_time)']`.
3. The per-hour row counts equal `{0: 2, 1: 2}`.

## Failure message format

Each failed check reports:

- the setup (style + mode),
- the version,
- the phase,
- the actual partition fields (or the actual counts).

Example:

```text
[version_yaml/concurrent] v2 after build 2: expected partition fields ['hours(event_time)'], got ['event_time']
```

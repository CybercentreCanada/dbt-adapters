# Phase 1 Data Model: Versioned Microbatch Hourly Partition Test

This feature adds no persisted product data. The entities below are test-fixture concepts taken from the spec's Key Entities.

## Versioned Model

| Field | Value / Rule |
|-------|--------------|
| name | `microbatch_hourly_versioned` |
| versions | `v1`, `v2` (`latest_version: 2`) |
| materialized / strategy | `incremental` / `microbatch` |
| event_time / batch_size / begin | `event_time` / `hour` / `2020-01-01 00:00:00` |
| partition_by | `['hours(event_time)']` (FR-002; OS-003 excludes derived hour columns) |
| file_format | `iceberg` (required by `validate.sql`) |
| concurrent_batches | `false` or `true`, depending on the setup (FR-011) |
| declaration style | `model_yaml` \| `version_yaml` \| `sql_config` (FR-004/FR-005) |
| v2 override | adds column `extra_col` (`id * 10`), which is unrelated to partitioning |

**Validation**: Every version must resolve the same `partition_by`, `batch_size`, `event_time`, and `file_format`, whatever the declaration style.

## Version Table

| Field | Rule |
|-------|------|
| relation | `<test_schema>.microbatch_hourly_versioned_v<N>` in the `iceberg` catalog |
| partition fields | exactly `['hours(event_time)']`, parsed from `SHOW CREATE TABLE` (research R1) |
| per-hour counts | `{0: 2, 1: 2}` after build 1 and after build 2 (FR-006/FR-007, SC-003) |

**Relationship**: one Versioned Model has two Version Tables, one per version.

## Input Rows (`input_model`)

| id | event_time | In window? |
|----|-----------|------------|
| 1 | 2020-01-01 00:15 | yes (hour 0) |
| 2 | 2020-01-01 00:45 | yes (hour 0) |
| 3 | 2020-01-01 01:10 | yes (hour 1) |
| 4 | 2020-01-01 01:50 | yes (hour 1) |
| 5 | 2020-01-01 02:30 | no (outside `[00:00, 02:00)`) |

## Hourly Batch

Window `--event-time-start 2020-01-01T00:00:00 --event-time-end 2020-01-01T02:00:00` gives two batches per version, `[00:00, 01:00)` and `[01:00, 02:00)`.

## Test Setup (state transitions)

Setups: 3 styles × 2 modes = 6. Each setup is one pytest class with its own schema.

```text
empty schema
  → build #1  (both versions; batch 0 creates the table, then batch 1 runs)
  → assert    (status, partition spec, per-hour counts) for v1, v2
  → build #2  (same window; each batch insert-overwrites its own hour)
  → assert    (identical partition spec and per-hour counts) for v1, v2
  → schema dropped by fixture teardown
```

# Contract: Spark Streaming Models

## Model configuration

| Setting | Contract |
| --- | --- |
| `materialized` | `streaming`, for SQL or Python. |
| `submission_method` | Required: `spark_session_based_cluster`. |
| `file_format` | Sink format, default `iceberg`. |
| `checkpoint_basedir` | Model value, then `DBT_STREAMING_CHECKPOINT_BASEDIR`, then `tmp/dbt-streaming-checkpoints`; stable and writable by Spark. |
| `trigger` | Model value, then `DBT_STREAMING_TRIGGER`, then `60 seconds`; processing-time interval. |
| `await_termination` | Model boolean overrides behavior flag; default false. |
| `partition_by`, `options`, `location_root`, `tblproperties` | Existing target-creation and synchronization semantics apply; `location_root` remains subject to `require_location_root`. |
| `read_stream_options` | Optional mapping applied to dbt-managed streaming table reads only. |
| `write_stream_options` | Optional mapping applied at startup; a nonempty mapping requires `file_format: iceberg`. |
| `stream_options` | Rejected with guidance to use `write_stream_options`. |

Read and write options are rejected on other materializations. Unknown names, invalid container/key/value types, and invalid formats are compiler errors before hooks or target mutations.

## Supported read options

| Canonical key | Accepted alias | Value |
| --- | --- | --- |
| `stream-from-timestamp` | `streamFromTimestamp` | Numeric string |
| `start-snapshot-id` | `startSnapshotId` | Numeric string |
| `end-snapshot-id` | `endSnapshotId` | Numeric string |
| `startingVersion` | None | Numeric string or `latest` |
| `split-size` | `splitSize` | Numeric string |
| `streaming-skip-delete-snapshots` | `streamingSkipDeleteSnapshots` | String `true` or `false` |
| `streaming-skip-overwrite-snapshots` | `streamingSkipOverwriteSnapshots` | String `true` or `false` |
| `streaming-max-files-per-micro-batch` | `streamingMaxFilesPerMicroBatch` | Numeric string |
| `streaming-max-rows-per-micro-batch` | `streamingMaxRowsPerMicroBatch` | Numeric string |

## Supported write options

| Key | Value |
| --- | --- |
| `fanout-enabled`, `check-nullability`, `check-ordering` | String `true` or `false` |
| `snapshot-property.<key>` | Any string; suffix must be nonempty |

## Execution and errors

For an existing target, retain the established partition check and property synchronization. A target-named active query in the current session is reused without model evaluation or writer startup; report that code and read/write setting changes require an external restart. Otherwise evaluate the model, reject non-streaming output, create a missing target from the output schema, then start a named query with its target-specific checkpoint, options, and processing-time trigger. Return without waiting unless `await_termination` resolves true. Continue existing grants, docs, constraints and hook handling.

SQL `ref()` and `source()` inputs must all be streaming table reads; rewrite declared relation nodes to temporary views and report parsing or unmatched-input errors. Python dbt-managed table inputs use the streaming reader; direct user-authored reads are unchanged.

Do not silently recover from invalid settings, rewrite failures, output type errors or Spark failures. Do not promise atomic startup across concurrent invocations, automatic stop/restart, checkpoint deletion/migration, ongoing supervision, schema evolution, mixed SQL batch/stream inputs, or full-refresh semantics.

# Data Model: Spark Streaming Models

## Streaming Model

| Field | Contract |
| --- | --- |
| Language | SQL or Python. |
| Materialization | `streaming`. |
| Submission | `spark_session_based_cluster` only. |
| Output | Streaming PySpark DataFrame; reject non-DataFrames and non-streaming DataFrames. |
| Inputs | Declared SQL `ref`/`source` relations are streams; Python dbt-managed table reads are streams; direct Python reads are user-managed. |

## Target Relation

| Field | Contract |
| --- | --- |
| Identity | Rendered target relation; used as query name and checkpoint child. |
| Format | `file_format`, default `iceberg`. |
| Schema | On creation, derived from the streaming output before the query starts. |
| Configuration | `partition_by`, `options`, `location_root` and `tblproperties` govern creation; existing targets receive the adapter's partition and property synchronization. |
| Metadata | Grants, documentation, and constraints use existing adapter handling. |

## Streaming Query

| Field | Contract |
| --- | --- |
| State | Absent or active in the current Spark session. The adapter does not track stopped, failed or remote queries. |
| Name | Rendered target relation. |
| Trigger | Model `trigger`, else `DBT_STREAMING_TRIGGER`, else `60 seconds`; processing-time only. |
| Wait | Model `await_termination` overrides behavior flag; default false. |
| Write options | Validated options applied only at query startup. |

Transitions: absent → create missing target if needed → start query; active → reuse without evaluating the model or starting another query. External termination may return the session to absent. This is not a concurrency or lifecycle reconciliation protocol. If waiting is enabled, the existing materialization waits before completing its later metadata/hook steps.

## Checkpoint

| Field | Contract |
| --- | --- |
| Parent | Model `checkpoint_basedir`, else `DBT_STREAMING_CHECKPOINT_BASEDIR`, else `tmp/dbt-streaming-checkpoints`. |
| Location | `<parent>/<rendered target relation>`. |
| Ownership | Spark stores progress; the operator maintains stable, writable storage and manages cleanup or migration. |

## Streaming Input and Options

SQL inputs map rendered dbt relations to internal temporary views. Each declared input must be referenced in the model; rewriting must preserve unrelated query meaning. A Python dbt-managed input is read through the streaming table reader when it resolves to a table.

Read and write settings are optional string-to-string mappings. Validate names and value formats according to the [public contract](contracts/streaming-model.md); invalid settings fail before target mutation. Nonempty write options require an Iceberg sink. Direct Python reader calls are not modified.

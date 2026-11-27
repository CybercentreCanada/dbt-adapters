# Data Model: Spark Session Python Model Execution

## Profile Connection Selection

Represents how dbt's SQL and metadata operations connect to Spark.

| Field | Contract |
|---|---|
| Connection method | `session` selects the local Spark-session SQL connection path. |
| Session parameters | Optional Spark builder settings applied when the adapter obtains a session. |
| Relationship | This selection is independent of the Python model submission selection. |

## Python Model Submission Selection

Represents how a Python model is executed.

| Field | Contract |
|---|---|
| Submission method | `spark_session_based_cluster` opts into synchronous execution in the dbt process. |
| Default | The existing `all_purpose_cluster` default remains in effect when no explicit override is supplied. |
| Model configuration | Materialization, incremental strategy, and compiled references/configuration remain available to execution. |

The profile connection method does not choose the Python submission method, and the submission method does not validate the SQL connection method.

## Execution Session

Represents the live Spark context available to SQL and Python operations.

| Field | Contract |
|---|---|
| Builder settings | Derived from the configured session parameters. |
| Sharing precondition | Operations that depend on session-scoped views must use a compatible shared live session and catalog. |
| Identity guarantee | The adapter does not universally verify session identity across all execution contexts. |
| State | Python execution shares process and Spark state; it is not isolated per model. |

## Model Result

Represents the tabular value returned by a Python model.

| Result category | Contract |
|---|---|
| Spark tabular result | Accepted directly. |
| Supported pandas-family result | Accepted when the required optional conversion dependencies are available. |
| Other values | Rejected as unsupported; no empty-result substitution. |
| Empty result | A Spark tabular result with an explicit schema is valid, subject to provider constraints. |

## Target Relation and Staging

Represents the destination relation and any intermediate data used by publication.

| Path | State and lifecycle |
|---|---|
| New batch target | Published through the configured physical writer, subject to provider behavior. |
| Existing incremental target with session submission | Model output is exposed as a temporary view in the shared session and consumed by the configured strategy. The view may remain after success until replaced, explicitly dropped, or the session ends. |
| Existing incremental target with another submission method | Existing physical-staging behavior and cleanup remain in effect. |
| Managed write-order model | Uses the existing write-order manager's distinct create, append/replacement, and synchronization lifecycle. |
| Streaming model | Governed by the separate streaming contract; batch conversion and incremental staging do not apply. |

Ordinary physical creation does not guarantee replacement of every existing target. Session staging names do not guarantee isolation between independent invocations.

## Execution Outcome and Transitions

```text
configured model
  -> selected Python submission method
  -> session acquired and model executed
  -> result accepted or execution failed
  -> result published or failure reported
```

For an existing incremental target, the publication path is:

```text
model result -> session-scoped view -> incremental strategy -> target updated
```

The view is not a transaction boundary or a cache guarantee. A failed model or later publication step does not automatically undo external or catalog side effects already performed. Successful submission does not imply row collection or a row-count result.

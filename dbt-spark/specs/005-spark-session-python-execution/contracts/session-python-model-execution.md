# Contract: Spark Session Python Model Execution

This is an internal dbt-spark adapter configuration and execution contract, not a remote job API.

## Selection

SQL connection mode and Python model submission mode are independent choices.

```yaml
# Profile output: choose the SQL connection behavior
type: spark
method: session
host: localhost
schema: analytics
server_side_parameters:
  spark.master: "local[2]"
  spark.app.name: dbt-python-session
```

```yaml
# Model configuration: explicitly opt into local Python execution
models:
  example:
    +materialized: table
    +submission_method: spark_session_based_cluster
```

Selecting `method: session` alone does not select session-based Python execution. Selecting `spark_session_based_cluster` alone does not ensure that SQL operations share the Python session. Without an explicit Python submission override, the existing `all_purpose_cluster` default remains.

## Execution and Session Preconditions

- Session-based Python execution is synchronous in the current dbt Python process; it does not submit a remote job.
- Session acquisition applies configured session parameters.
- SQL and Python operations that rely on shared temporary views require a compatible shared live Spark session and catalog. This is an environment precondition, not a universally verified identity guarantee.
- Model code is trusted executable code with the dbt process's permissions. Execution is not a security sandbox and does not provide per-model process isolation.
- Required runtime packages must be available in the execution environment. Dependencies are not installed automatically.

## Model Inputs and Results

- Table and incremental models may use their compiled references and model configuration. Supported bounded microbatch behavior follows the configured incremental strategy.
- Spark tabular results are accepted directly. Supported pandas-family results are accepted when their optional dependencies are installed.
- Unsupported values, including `None`, mappings, lists, and scalars, fail explicitly; they are not converted into empty results.
- An empty Spark result with an explicit schema is a valid result, subject to provider constraints.

## Publication

| Situation | Contract |
|---|---|
| New batch target | Publish using the model's configured table format, location, partitioning, and table properties, subject to provider capabilities. |
| Existing incremental target with session submission | Expose output through a session-scoped temporary view and let the configured incremental strategy consume it in the same session; do not require a separate physical staging table. |
| Other existing-target submission methods | Preserve the existing physical-staging behavior and cleanup rules. |
| Managed write-order model | Preserve the write-order manager's separate create, append/replacement, and synchronization behavior. |
| Ordinary physical creation | Do not promise universal replacement of an existing target. |
| Streaming | Follow the separate streaming model contract; batch conversion and incremental staging guarantees do not apply. |

The session-scoped incremental view may remain after successful materialization until replaced, explicitly dropped, or the Spark session ends. It does not guarantee caching, exactly-once computation, or isolation between invocations.

## Failure and Completion

- Model exceptions and unsupported result values produce a failed run; the originating failure must remain available for diagnosis.
- Successful helper execution does not promise collection of model rows or a row-count result.
- Earlier external or catalog side effects are not automatically rolled back if execution fails.
- This contract provides no remote job handle, automatic dependency installation, retry, timeout, transaction, or rollback guarantee.

## Compatibility Limits

Do not infer universal session identity, cross-invocation isolation, provider-independent replacement semantics, Python schema-contract enforcement, or complete streaming lifecycle management from this contract. Changes to these boundaries require an explicit behavior contract and focused regression coverage.

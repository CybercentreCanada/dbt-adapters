# Contract: dbt-Spark Session Function Project

## Scope

This contract describes native dbt function resources consumed by Apache Spark session profiles. It does not define persistent Polaris function objects.

## Function Configuration

```yaml
functions:
  - name: <physical-name>
    config:
      type: scalar
      spark_function_scope: session
      volatility: <deterministic|non-deterministic|omit>
      # Python only:
      runtime_version: "<major.minor>"
      entry_point: <valid-python-identifier>
    arguments:
      - name: <argument-name>
        data_type: <spark-ddl-type>
    returns:
      data_type: <spark-ddl-type>
```

## SQL Function Source

The compiled source may be a scalar expression or supported scalar query body. It must not contain an outer create-function statement.

**Requirements**:
- Arguments are ordered and unique.
- Return type is explicit.
- The physical name is unqualified.
- Unsupported overloads and argument defaults are rejected.

## Python Function Source

The compiled source contains statements for the configured entry-point callable. The wrapper receives arguments in `model.arguments` order.

**Requirements**:
- Entry-point name is a valid, non-keyword Python identifier.
- Runtime version exactly matches the Spark driver interpreter.
- Return type is explicit.
- The source may handle null values explicitly.
- Profile and catalog objects are not injected.

## Consumer Contract

A SQL model references a function through dbt's native `function()` resolver. A session-based Python model may call the registered temporary name after establishing ordering through a dbt relation dependency.

Python models must use `submission_method: spark_session_based_cluster` when they consume functions.

## Adapter-Available Operations

The Spark materialization exposes adapter operations for function validation, build-value creation, and registration:

| Operation | Purpose |
| --- | --- |
| `validate_spark_function` | Validate scope, session method, active Spark runtime, names, and selected functions |
| `spark_function_build_value` | Produce SQL DDL or a discriminated Python registration value |
| `register_spark_function` | Validate the build value and register it atomically in the actual Spark session |

On an effective Databricks adapter, function materialization delegates to the existing persistent implementation.

## Failure Contract

Failures identify the dbt function unique ID or physical name and chain the original Spark or Python error. Unsupported requests return an error result and never a successful function artifact.

Failure messages must not include credentials, authorization headers, profile objects, or complete session configuration. The adapter may retain an original exception as a cause and report only function identity and runtime-safe diagnostics.

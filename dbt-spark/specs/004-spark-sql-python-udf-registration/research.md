# Research: Spark SQL and Python UDF Registration

## Decision: Implement an adapter-owned invocation registry

**Decision**: Track successfully built functions in an in-memory registry keyed by dbt unique ID and source fingerprint, and track registration separately by actual Spark session identity.

**Rationale**: Temporary functions do not follow catalog objects or assumed context sharing. An invocation registry prevents stale reuse across dbt processes, while session-keyed state handles `newSession()` and worker threads.

**Alternatives considered**:
- Infer availability from Spark catalog tables: rejected because temporary functions are outside catalog table discovery.
- Register through `getOrCreate()` without session identity: rejected because it does not guarantee the exact consumer session.

## Decision: Reuse native dbt function parsing and Spark-specific materialization

**Decision**: Keep native dbt function parsing, relation rendering, and dispatch. Dispatch Spark SQL/Python builds to Spark-specific validation and registration helpers, while Databricks continues through the default persistent path.

**Rationale**: This uses dbt-core dependency resolution and function results without leaking persistent-object assumptions into Apache Spark.

**Alternatives considered**:
- Copy the Databricks persistent SQL/Python DDL path: rejected because Apache Spark cannot execute Databricks Python DDL and Polaris deployment is not established.
- Implement function resources outside dbt-core parsing: rejected because it would bypass native dependencies and `function()` resolution.

## Decision: Require explicit `spark_function_scope: session`

**Decision**: Reject absent or different scopes on Apache Spark and accept only `session`.

**Rationale**: Session registration is the verified scope and does not imply persistent Polaris deployment.

**Alternatives considered**:
- Default to session implicitly: rejected because silent deployment claims would be misleading.
- Attempt persistent registration: rejected due to unsupported and unverified Polaris lifecycle.

## Decision: Validate and wrap Python source structurally

**Decision**: Validate identifiers and metadata, parse and compile the body, construct a wrapper callable with the configured entry point and ordered arguments, and execute it only into a private registration namespace.

**Rationale**: This preserves argument order and avoids SQL-string interpolation or closure serialization of credentials.

**Alternatives considered**:
- Wrap compiled source as a quoted SQL string: rejected because dbt-spark uses Spark's Python API, and project source must remain executable Python.
- Inject profile, catalog, or Spark objects into the namespace: rejected as insecure and incompatible with distributed execution.

## Decision: Require Spark 4.x, native parser, and table-only Polaris discovery

**Decision**: Reject SQL or Python function registration outside Apache Spark 4.x and reject SQL function registration while `IcebergSparkSessionExtensions` is enabled. Document table-only mode for native-parser Polaris deployments.

**Rationale**: Tested SQL routine parsing requires Spark 4.x and fails with the Iceberg 1.12.0 parser extension. Table-only metadata discovery avoids unsupported view APIs.

**Alternatives considered**:
- Automatically remove the parser extension or view discovery setting: rejected because existing session configuration must not be silently modified.
- Use function DDL intended for older Spark external classes: rejected because it does not implement SQL/Python scalar bodies.

## Decision: Preserve Databricks dispatch behavior

**Decision**: Gate session-only methods and Spark macros by effective adapter type. Use existing dbt-databricks or default persistent materialization for non-Spark effective adapters.

**Rationale**: Databricks persistent Unity Catalog function behavior is separate and must not inherit the temporary Spark contract.

**Alternatives considered**:
- Normalize all adapters to temporary session functions: rejected due to the Databricks reference lifecycle and existing compatibility requirements.

## Decision: Defer availability to execution

**Decision**: Preserve compile-time function dependencies for DAG ordering, but check the invocation registry and register definitions in model pre-execution hooks.

**Rationale**: Parsing and compilation must not execute or register functions. Execution is the first stateful point where the current selection can be validated.

**Alternatives considered**:
- Validate missing functions during compilation: rejected because function build state is intentionally deferred and no registration belongs in compilation.
- Assume an earlier session build is globally visible: rejected because separate Spark sessions do not share temporary functions.

## Decision: Implement table-only Polaris behavior explicitly

**Decision**: Add separate native-parser table-only discovery. Require `flags.spark_table_only: true`; reject persistent views; and reject SQL routine registration while `IcebergSparkSessionExtensions` is active.

**Rationale**: The tested Iceberg parser and native parser combination cannot safely discover views or parse routine parameters. Explicit validation avoids silent catalog configuration changes.

**Alternatives considered**:
- Modify Spark session extensions automatically: rejected because it alters caller-owned configuration.
- Use normal view discovery with native-parser mode: rejected because the runtime reports an unsupported view capability.

## Decision: Keep credentials outside Python function namespaces

**Decision**: Registration build values and Python callable namespaces contain function metadata/source and arguments only. Error handling retains function identity and exception chaining without exposing profile or server-side configuration.

**Rationale**: Trusted project source is executable code, but profile credentials and session configuration must not become implicit UDF closure state or leak through errors.

**Alternatives considered**:
- Inject profile or Spark objects for convenient code: rejected because closure serialization and distributed workers make this unsafe and non-reproducible.
- Redact exceptions globally by replacing the original error: rejected because it loses actionable Spark/Python diagnostics; preserve context and chain while excluding known sensitive configuration.

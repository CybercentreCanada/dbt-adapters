# Implementation Plan: Spark SQL and Python UDF Registration

**Branch**: `004-spark-sql-python-udf-registration` | **Date**: 2026-11-27 | **Spec**: [spec.md](./spec.md)

**Input**: Feature specification from `specs/004-spark-sql-python-udf-registration/spec.md`

## Summary

Add native dbt session-scoped scalar function support to dbt-spark for Apache Spark 4.x. SQL functions are rendered as temporary Spark SQL DDL; Python functions are wrapped from compiled project source and registered into each actual Spark session through the Spark Python UDF API.

An invocation-owned registry tracks successfully built definitions and actual sessions. It validates function contracts, names, runtime compatibility, dependencies, and catalog mode before registration, replays definitions into new sessions, and cleans up only adapter-owned temporary functions. Databricks dispatch remains on the existing persistent function path.

## Technical Context

**Language/Version**: Python 3.10+ adapter code; Apache Spark 4.x target runtime

**Primary Dependencies**: dbt-adapters function contracts, dbt-core native function resources, PySpark 4.x, existing Spark session connection and Jinja materialization infrastructure

**Storage**: In-memory invocation and session registry only; no persistent UDF catalog storage

**Testing**: pytest unit tests, live local PySpark tests, dbt functional tests, and optional Polaris/Iceberg end-to-end tests

**Target Platform**: Linux/macOS/Windows environments with a local Spark driver and compatible workers

**Project Type**: dbt adapter library package

**Performance Goals**: Register each unchanged definition at most once per actual session and fingerprint; replay into new sessions only

**Constraints**: Session method only; trusted project code; no package provisioning or secret injection; no persistent views or view discovery in table-only Polaris mode

**Scale/Scope**: Scalar SQL/Python functions, selected dbt DAG dependencies, concurrent dbt worker threads, multiple actual Spark sessions

**Catalog/Parser Gate**: Native-parser Polaris configurations use table-only relation discovery and reject persistent view materializations. SQL function registration rejects the known-incompatible Iceberg Spark session parser extension instead of modifying session extensions.

**Security Boundary**: Python registration builds a private wrapper namespace containing only compiled callable code and ordered argument names. Credentials, authorization headers, profile objects, and full session configuration are excluded from build values, callable closures, and error messages.

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

The repository constitution is a template with no adopted project principles or governance values. Therefore, no additional constitution gates are defined.

- **Spec quality**: Passes all requirements checklist items.
- **Backward compatibility**: Preserve existing Databricks function dispatch and non-function Spark behavior.
- **Security**: Reject unsupported persistence and do not serialize credentials or profile state into function definitions.
- **Testing**: Unit, live registration, functional dbt, and credentialed Polaris coverage are required according to scope.
- **Documentation**: Session lifetime and unsupported surfaces must remain explicit.
- **FR-029 Gate**: Table-only discovery and persistent-view rejection must be implemented and tested separately from general table relation lookup.
- **FR-031 Gate**: Registration namespaces and exception handling must be tested against credential-bearing server-side parameters and must not expose them.

## Project Structure

### Documentation (this feature)

```text
specs/004-spark-sql-python-udf-registration/
├── spec.md
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── contracts/
│   └── function-project-contract.md
└── checklists/
    └── requirements.md
```

### Implementation Areas

```text
dbt-spark/src/dbt/adapters/spark/
├── functions.py
├── impl.py
├── relation.py
└── session.py

dbt-spark/src/dbt/include/spark/macros/materializations/
└── functions.sql

dbt-spark/tests/unit/
├── test_functions.py
└── test_functions_live.py

dbt-spark/tests/functional/adapter/
└── test_functions.py
```

**Structure Decision**: Keep the implementation in the dbt-spark adapter package and reuse existing dbt-spark session, materialization, relation, and test infrastructure.

## FR-029 Catalog and Parser Architecture

Native-parser Polaris support is opt-in through `flags.spark_table_only`. In this mode:

- Relation discovery uses table-only listing and does not issue view-discovery statements.
- Persistent view and materialized-view materializations fail before mutation.
- SQL function registration rejects `IcebergSparkSessionExtensions` because the tested parser cannot parse routine parameters.
- The adapter never removes parser extensions or rewrites existing Spark session configuration automatically.

The implementation remains separate from ordinary table lookup so existing relation-cache behavior is preserved outside table-only mode.

## FR-031 Registration and Error Architecture

Python build values contain only function metadata and compiled source text. Before registration:

- Validate entry-point and argument identifiers structurally.
- Compile source and construct the callable in a private namespace.
- Do not add credentials, server-side parameters, profile objects, catalog configuration, or Spark session instances to that namespace.
- Sanitize build and registration failure paths while preserving function identity and the original exception chain.
- Test both direct unit exceptions and live worker failures with credential-bearing configuration.

## Complexity Tracking

No constitution violations are recorded. State separation between the invocation registry and session registrations is required to satisfy session isolation and replay; persistent catalog integration is intentionally excluded.

# Research: Spark Session Python Model Execution

## Current Implementation Coverage

**Decision**: Audit the existing execution path against the target contract and correct only behavior that focused tests prove is missing or incorrect.

**Rationale**: The repository trace shows opt-in Python submission dispatch, in-process helper execution, supported result conversion, incremental session-view staging, physical table writing, and the distinct managed write-order route already exist. The target should not be treated as a greenfield implementation.

**Evidence**:

- SQL connection selection and Python submission dispatch are separate; the session submission method remains opt-in (`src/dbt/adapters/spark/connections.py`, `src/dbt/adapters/spark/impl.py`).
- The session helper obtains Spark using configured server-side parameters and executes compiled model code synchronously (`src/dbt/adapters/spark/python_submissions.py`).
- The Python table materialization converts supported output families and rejects other output types (`src/dbt/include/spark/macros/materializations/table.sql`).
- Existing-target session incremental runs use a temporary view, while other submission paths may use physical staging (`src/dbt/include/spark/macros/materializations/incremental/incremental.sql`).
- The write-order manager has its separate materialization and synchronization behavior; ordinary physical creation is not a guaranteed replacement path.

**Alternatives considered**: Rebuild the helper and materializations (duplicates existing behavior); change ordinary `.create()` into universal replacement (contradicts the documented provider boundary); broaden this feature into streaming lifecycle work (the streaming contract is explicitly separate).

## Failure and Output Validation

**Decision**: Add focused tests for unsupported model results and helper exceptions, including the reported failure and preserved cause. Change runtime code only if these tests expose a mismatch with the target contract.

**Rationale**: The current helper raises a chained `DbtRuntimeError`, and the materialization explicitly rejects unsupported values. The code inventory found no focused Python-helper tests proving these error paths, so the gap is currently evidence/coverage rather than a confirmed implementation defect.

**Alternatives considered**: Change exception wrapping speculatively (risks altering a correct existing contract); rely only on rendered macro text or broader session-cursor tests (does not exercise the Python helper's observable failure behavior).

## Session Identity and Configuration

**Decision**: Preserve independent connection/submission selection and treat shared SQL/Python session identity plus compatible catalog configuration as an operator environment precondition. Do not add universal session identity validation.

**Rationale**: This matches the user clarification and source contract. The helper uses configured session parameters, but session reuse is not guaranteed across every thread or explicitly created session.

**Alternatives considered**: Add universal identity detection (requires stronger lifecycle guarantees than the requested target); silently claim all SQL and Python contexts share a session (contradicts documented limitations).

## Incremental, Write-Order, and Streaming Boundaries

**Decision**: Preserve session temporary-view staging for existing incremental targets, the existing physical-staging behavior for other submission methods, the separate managed write-order manager, and streaming's distinct contract.

**Rationale**: Existing tests exercise session staging and microbatch behavior. The related staging-location and write-order specifications establish different physical write lifecycles; the streaming specification owns its readers, output type, and query lifecycle.

**Alternatives considered**: Unify all staging paths (would change location and cleanup behavior); route streaming through batch conversion or incremental handling (violates its separate contract); add collision isolation or concurrency guarantees (not part of the target).

## Dependencies and Validation Environment

**Decision**: Reuse the repository's existing pytest/Hatch runners and optional local Spark/Iceberg environment; do not add a new framework or remote service. Keep optional conversion packages and runtime setup explicit.

**Rationale**: `dbt-spark/pyproject.toml` declares Python >=3.10 and PySpark in the `session` extra; `dbt-spark/hatch.toml` supplies the project's unit and opt-in Spark/Iceberg environments. The source design notes that `tzlocal` is used by the helper but not explicitly declared in the session extra and is not installed automatically; this plan does not broaden the target to change dependency provisioning.

**Alternatives considered**: Add an external Spark service or new test framework (unnecessary for the target); claim a live Spark integration run without executing it (not verified); introduce automatic runtime dependency installation (explicitly out of scope).

## Performance and Operational Guarantees

**Decision**: Add no throughput, availability, retry, timeout, rollback, or cross-invocation isolation guarantee. Assert that session incremental staging does not create a physical staging table.

**Rationale**: The specification and source document describe synchronous process execution, process-wide state, and non-transactional side effects. A numerical performance target has no source evidence and would imply a new product commitment.

**Alternatives considered**: Invent latency or concurrency targets (not measurable from current evidence); add per-model isolation or automatic recovery (beyond the clarified target).

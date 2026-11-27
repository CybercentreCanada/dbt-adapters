# Data Model: Spark SQL and Python UDF Registration

## Function Resource

Represents a dbt function resource after parsing and compilation.

| Field | Type | Validation |
| --- | --- | --- |
| unique_id | string | Required dbt resource identity |
| identifier | string | Valid, unique physical name; quote safely |
| language | `sql` or `python` | Only scalar implementations are accepted |
| arguments | ordered list | Unique names and valid Spark DDL types; no defaults |
| return_type | string | Required valid Spark scalar data type |
| compiled_body | string | Required nonempty compiled body |
| dependencies | ordered unique IDs | Function dependencies used for replay order |
| entry_point | string or null | Required Python identifier; SQL may omit |
| runtime_version | string or null | Python requires a matching driver `major.minor` |
| volatility | enum or null | `deterministic`, `non-deterministic`, or absent |
| scope | string | Must be `session` |

**Relationships**:
- A function belongs to one dbt invocation.
- A function may depend on one or more function resources.
- A function may be consumed by SQL or session-based Python models.

## Temporary SQL Function

Derived from a SQL Function Resource.

**Fields**:
- Temporary name
- Ordered typed arguments
- Explicit return type
- Volatility clause
- Compiled SQL body

**Rules**:
- Render one unqualified, backtick-quoted identifier.
- Emit temporary function DDL.
- Use deterministic or nondeterministic syntax only for supported values.
- Expose no database or schema qualification.

## Temporary Python Function

Derived from a Python Function Resource.

**Fields**:
- Temporary name
- Ordered argument names and declared types
- Explicit return type
- Entry-point identifier
- Driver runtime version
- Optional nondeterministic marker
- Compiled callable body

**Rules**:
- Build a callable structurally rather than by concatenating unvalidated source.
- Do not execute project source during parsing or compilation.
- Explicitly register the return type.
- Mark nondeterministic registration where supported.
- Registration namespace fields are the entry point, ordered argument parameters, and compiled body only.
- Credentials, authorization headers, profile objects, and full session configuration are not model fields and must not enter the namespace or build value.

## Invocation Registry

Tracks successfully built function definitions for the current dbt invocation.

| State | Meaning |
| --- | --- |
| definition | Successfully built function and source fingerprint |
| session registration | Session identity plus successfully registered function fingerprint |
| owned temporary name | Name currently owned by this invocation |
| collision index | Physical names normalized using active Spark case sensitivity |

**State transitions**:
1. Function build starts.
2. Contract, name, session, and dependency validation completes.
3. Registration succeeds.
4. Definition and registration state are published.
5. Invocation cleanup drops only owned temporary functions.
6. Registry state is cleared.

Failed registration never becomes successful state. Cleanup errors remain separate from earlier build or execution errors.

## Consumer

Represents a model using function resources.

**Fields**:
- dbt unique ID
- language
- materialization
- Python submission method, for Python consumers
- ordered function dependencies
- rendered consumer query or callable

**Rules**:
- Function dependencies establish DAG ordering.
- SQL and session-Python consumers require a registered function in the actual execution session.
- Model-only selections with missing function dependencies fail during execution.
- Streaming consumers are not in scope for the initial feature.

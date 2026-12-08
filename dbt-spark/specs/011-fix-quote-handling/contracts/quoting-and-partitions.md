# Contracts: Quoting, Text, and Partition Expressions

These are library/macro contracts rather than web endpoints. Existing user configuration names remain unchanged.

## 1. Raw identifier contract

`SparkAdapter.quote(name)`, `SparkColumn.quoted`, inherited `SparkRelation.quoted(name)`, and the standalone `quote_identifier(name)` consume original name text. When enabled, Spark quoting wraps a component in backticks and doubles each embedded backtick exactly once. A name containing two literal backticks retains those two characters after execution; it must not be mistaken for pre-escaped input.

Qualified relations honor their existing per-component quote policies. Column paths preserve each component. Examples:

| Authored reference | Original component identity |
| --- | --- |
| `` `a``b` `` | one name containing a backtick |
| `` `a.b` `` | one name containing a period |
| `a.b` | two path components |
| `` `a,b` `` | one name containing a comma |

Identifier escaping never substitutes for SQL or Python value escaping. Explicitly disabled quote policies retain their current behavior. Invalid use of unquoted punctuation is not silently repaired by enabling quoting globally.

## 2. SQL value contract

`spark__escape_single_quotes(value)` returns escaped **content**, not a surrounding SQL literal. Callers retain delimiters. Existing conversion to string is preserved. Backslashes are escaped before apostrophes so literal escape-like text and a backslash adjacent to a quote retain their meaning.

`write_order.py:sql_string(value)` returns a **complete** quoted literal, remains standard-library-only, and preserves the same value semantics. Do not put its complete output inside another pair of quotes.

Apply value escaping symmetrically to property keys and values, including UNSET keys, descriptions at create/update time, and supported location/option values. SQL option keys emitted as identifiers use identifier escaping. Existing allowed values and parser settings stay unchanged.

**Observable outcome**: a successful read returns the effective input text exactly. Empty strings stay empty; actual tabs/newlines differ from literal backslash-t/backslash-n. Text resembling another statement remains literal text.

## 3. Generated Python contract

Proposed utility macro: `spark__python_string_literal(value)`.

- Input: a scalar at an existing string boundary.
- Output: an expression that evaluates to the original effective string, using the existing double-JSON-serialization plus `json.loads` pattern.
- Runtime requirement: the generated script imports the standard-library `json` module.
- No requirement for dbt or an added package in inlined write-order jobs.
- Raw SQL query text is serialized only as a Python value and restored before query parsing; it is not SQL-literal escaped.

For structured values, preserve their JSON collection shape using a JSON round-trip, then retain existing writer-side conversions. Do not put JSON booleans/null directly into executable Python literal context. No new option or property type is accepted solely because it is serializable.

Coverage includes double quotes, apostrophes, backticks, backslashes, literal escape-like sequences, real permitted control characters, BMP Unicode, and astral Unicode. Avoid direct JSON-to-Python literal interpretation for strings with surrogate-pair escapes.

## 4. Partition configuration and adapter interface

Existing macro signature is preserved:

`dbt_spark_validate_partition_by(partition_by, file_format='iceberg', writer='sql', require_partition=false, materialization='model')`

Proposed pure macro-callable adapter methods, decorated `@available`:

- `validate_partition_by(partition_by, file_format, writer, require_partition, materialization) -> None`: structural validation plus existing caller-specific capability rules and contextual errors.
- `python_partition_spec(partition_by) -> list[descriptor]`: return descriptors already validated for Python-writer expression capability. Descriptors have `transform`, `column_parts`, `column_sql`, `writer_column_sql`, and optional `width`, as described in [data-model.md](../data-model.md).

These methods do not acquire a Spark session or execute SQL. They share parsing with metadata normalization. Configuration strings are not concatenated into Python code. Macro rendering chooses a fixed allowlisted transform, a validated integer width, and a Unicode-safe serialized `column_sql` reference. Identity references and transform arguments preserve original case.

Supported expression forms:

- Identity: one quoted or unquoted identifier, optionally with separately quoted path components.
- Time transform: `years(column)`, `months(column)`, `days(column)`, `hours(column)`.
- Width transform: `bucket(positive_integer, column)`; `truncate(positive_integer, column)` only on already-supported SQL Iceberg paths.

| Writer/file format | Capability |
| --- | --- |
| SQL + Iceberg | identity, time, bucket, truncate |
| Python/streaming + Iceberg | identity, time, bucket |
| Existing other formats | identity only, subject to current restrictions |

Commas or parentheses inside a quoted identifier are data, not argument separators or transform markers. A quoted period remains part of one component. Preserve existing non-mapping sequence acceptance and microbatch non-empty requirements. Unsupported transforms, malformed syntax, extra arguments/statements, and invalid widths cause contextual errors before pre-hooks or target mutation. No writer truncate implementation is added.

## 5. Acceptance corpus and evidence

Use original-character comparisons rather than counting escape characters in output alone.

| Corpus | Representative cases | Required observation |
| --- | --- | --- |
| Identifier | repeated/edge backticks, quote/comma/space/dot, Unicode, quoted qualified parts | exact name and object resolution |
| Text | empty; quotes; literal and actual newline/tab; odd/even backslashes before quotes; BMP/astral Unicode | exact effective metadata or writer argument |
| Comments | line apostrophe, line comma, line both, multiline block, between projections, trailing line without newline | four materializations × initial/second-run results |
| Partition | quoted comma/dot/backtick/parentheses, nested path, case-sensitive name, time/bucket, SQL-only truncate | authoritative column identity and transform |
| Invalid controls | malformed quotes, extra expressions, invalid widths, unsupported options/transforms | contextual error; existing target preserved |
| Compatibility | published base 1.24.6 and 1.25.0; simple names/defaults | same outcomes without duplicated escaping |

Real Jinja utilities must be exercised rather than identity fake escape functions. Partition checks must inspect authoritative Iceberg source-field metadata or structurally parsed DDL; a helper deleting backticks cannot establish the contract. Cases unsupported by a runtime are reported separately from successful qualification, not counted as passes.

## Implementation clarification: writer-reference reparsing

Live Spark 4.1.4 evidence shows that DataFrameWriterV2 reparses the name of an unresolved attribute for partition transforms. Canonical `column_sql` alone therefore fails for embedded backticks, commas, or parentheses. The internal descriptor also supplies `writer_column_sql`, derived per component for that second parsing boundary. All DataFrameWriterV2 partition references use it; SQL statements retain canonical `column_sql`. This changes no authored configuration or original name. Actual source-field metadata must validate the result.

## Implemented target-location interface

`relation_identifier(reference: str) -> str` is a pure `@available` adapter method. It parses a single Spark table reference and returns the original final identifier, decoding backtick delimiters and doubled backticks without splitting quoted dots. String-form Python location targets use it; relation-object targets retain their `.identifier` path. Malformed or non-relation syntax raises a contextual compilation error before a writer runs.

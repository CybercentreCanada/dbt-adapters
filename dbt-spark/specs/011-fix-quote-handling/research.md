# Research: Correct Quote and Backtick Handling

**Date**: 2026-12-04
**Status**: Complete; all planning unknowns resolved.

## 1. Identifier ownership and dependency compatibility

**Decision**: Retain inherited `BaseRelation.quoted()` and the current backtick-doubling implementations of `SparkAdapter.quote`, `SparkColumn.quoted`, and `quote_identifier`. Input is a raw name; quoted references are output, never re-escaped inputs.

**Rationale**: Commit `a34b261f` added a Spark relation override on November 4. Commit `67a3e899` added embedded-character escaping to the base library on November 16; it shipped in 1.24.6 and arrived through merge `168f8869`. The override then escaped twice. Commit `b11b457d` removed it. The declared dependency floor is now 1.24.6. The prior review verified consistent identifier round-trips with installed 1.25.0.

**Alternatives considered**: Reintroducing a compatibility override or pinning the base library below the fix would recreate duplicate ownership or violate the supported floor. Editing the shared base library would unnecessarily affect all adapters.

## 2. SQL fragments versus complete literals

**Decision**: Keep `spark__escape_single_quotes` as an escaped-content macro, escaping backslashes before apostrophes. Use it consistently for description text, property keys/values, SQL location strings, and quoted option values. Escape SQL option keys with identifier quoting where they are identifier tokens, rather than treating them as string literals. Keep `write_order.py:sql_string` as a complete, single-quoted literal with its existing ordering.

**Rationale**: Callers already supply delimiters. The existing macro misses backslashes, while `sql_string` already handles both characters correctly. Live review reproduced control-character substitution in a path and a parse failure for a backslash preceding an apostrophe. `write_order.py` is inlined in submitted jobs and intentionally uses only the standard library.

**Alternatives considered**: Changing the macro to emit full literals would double-delimit existing callers. Applying identifier escaping to values confuses distinct grammar contexts. Adding a new package dependency or importing adapter code into inlined jobs breaks the existing submission contract.

**Affected boundaries**: `macros/adapters.sql` initial properties, SQL location, options, table/view descriptions and comment updates; `macros/relations/tblproperties.sql` SET and UNSET; `macros/utils/escape_single_quotes.sql`.

## 3. Generated Python strings and Unicode

**Decision**: Introduce a shared scalar-string rendering macro in `macros/utils/python_string_literal.sql`. Its expression uses double JSON serialization followed by runtime `json.loads`, with `import json` in every consuming generated script. The helper converts values to strings only at existing string-conversion boundaries. Existing JSON collections also use a JSON round-trip rather than being interpreted directly as Python literal syntax.

**Rationale**: SQL escaping does not escape double-quoted Python strings. The prior review reproduced invalid generated code for `say "hello"`. Research additionally reproduced astral Unicode corruption: a direct Jinja `tojson` expression containing an emoji yields two surrogate characters when interpreted as Python, while `json.loads` of double-serialized JSON restores the original character. The managed property path already uses this robust round-trip.

**Alternatives considered**: Direct `tojson` handles ordinary quotes but fails the exact Unicode contract. A new adapter `repr` method would work but adds a macro-accessible interface where a Jinja helper and existing standard-library runtime pattern suffice. Raw interpolation and SQL escaping are incorrect for Python syntax.

**Affected boundaries**: temporary view and target names, fallback properties, format strings, streaming target names and resolved ref/source map keys, compiled streaming query text, creation options, checkpoint/trigger values, location helpers, and existing scalar reader/writer option emissions. Review the managed target and write-order collection emissions for the same Unicode issue.

## 4. Existing conversions, defaults, and validation

**Decision**: Retain existing property string conversion, string-key filtering, ignored `polaris_` keys, option allowlists/types, omitted-property behavior, location enforcement, and checkpoint/trigger fallback rules. Render text safely after existing validation; do not accept new configuration families or broaden scalar types for string-only options.

**Rationale**: Managed properties currently call `str(key)` and `str(value)`; property processors also normalize values. Direct JSON scalars embedded as Python can introduce `true`/`null` syntax or change these conversions. Empty string and omitted setting have different existing meanings; an `or` fallback must not be replaced casually.

**Alternatives considered**: Making every value string-only would break existing property behavior. Automatically accepting arbitrary keys/types because they can be serialized exceeds the feature scope.

## 5. Partition parsing and writer capabilities

**Decision**: Reuse the existing SQLGlot Spark partition grammar, returning typed descriptors with raw column parts and validated transform/width. Share it between `dbt_spark_validate_partition_by`, Python rendering, and metadata normalization. Preserve original case for execution; apply runtime case sensitivity only for metadata comparisons. Add pure `@available` adapter methods for validation and descriptor access; no database connection is needed to parse configuration.

**Rationale**: Python rendering deletes all backticks. The validation macro also counts parentheses and splits on commas, rejecting valid `days(`a,b`)` or misclassifying a quoted name containing parentheses. Parsing identifies a quoted period as part of one name and an unquoted period as a path separator.

**Capabilities**:

| Path | Partition expressions |
| --- | --- |
| SQL Iceberg | identity, years, months, days, hours, bucket, truncate |
| Python and streaming | identity, years, months, days, hours, bucket |
| Other formats | existing identity-only restrictions |

Installed PySpark 4.1.4 exposes no `partitioning.truncate`. The existing validator already rejects truncate for non-SQL writers. Preserve that rejection before pre-hooks, drops, schema changes, or stream startup. Quoted identity names are not transforms merely because their text contains parentheses.

**Alternatives considered**: Removing only outer backticks or adding regex/comma splitting still duplicates parsing and loses component identity. Rendering metadata-normalized lowercase names changes case-sensitive behavior. Implementing truncate as a string argument would silently expand writer support.

## 6. Model text and test evidence

**Decision**: Keep authored SQL intact; retain the newline before the schema-query closing parenthesis in `materialize_write_order_sql`. Streaming rewrites must receive exactly the original compiled query as a safely serialized Python string. No global SQL comment removal or regex quote rewriting is introduced.

**Rationale**: The six existing live comment cases passed after the boundary fix. They cover four materializations and two runs, or 48 behavior combinations. Class-scoped project fixtures require separate test classes, since parameterized model fixtures can reuse a project directory. Existing tests sometimes substitute an identity escape macro or strip every backtick from expected partition metadata; those shortcuts cannot verify these contracts.

**Alternatives considered**: Requiring a final newline changes the authoring contract. Mock-only success cannot establish Spark literal semantics or stored column identity.

## 7. Qualification environment

**Decision**: Use existing Hatch unit and code-quality commands; extend local Spark/Iceberg functional and live writer suites. Add isolated dependency qualification environments for base versions 1.24.6 and 1.25.0, with a resolver-selected compatible dbt-core version. Do not use editable base-library installation in those two environments. Record actual dependency versions and import locations.

**Rationale**: Hatch default/local pre-install commands request editable sibling packages, but dependency synchronization can select a published base version. Earlier runtime inspection reported 1.25.0 from site-packages, so the configured path alone does not establish what was tested. Existing local catalog runner sets loopback networking, refuses existing catalogs, and cleans up only its own services. The default unit run skips opt-in live cases; skips are not evidence of those capabilities.

**Alternatives considered**: Testing only a checkout cannot prove the declared floor. Broadening dependency support or changing unrelated CI is unnecessary. A new database service is unnecessary because the existing REST catalog supports the required table/view checks.

## Evidence limits

This phase inspected source, test setup, dependency declarations, history, and prior reproduced results. It does not claim the outstanding fixes are implemented. Previously reported evidence: 365 focused checks passed; the original identifier paths round-tripped; generated Python property code, SQL backslash preservation, and partition name rendering had confirmed failures. Feature qualification will execute the contract matrix after implementation.

## Implementation research: identity references

Live qualification found Spark DataFrameWriterV2 reparses UnresolvedAttribute.name for partition transforms. Plain col/expr references lose punctuation and aliased columns are rejected by the API. A derived per-component identity reference passes the API's parsing boundaries; dotted components require accounting for the name's automatic quoting. Introduced internal descriptor writer_column_sql for DataFrameWriterV2 rendering, retaining canonical column_sql for SQL statements. Authoritative source IDs verify resulting names. Iceberg also rejects a schema containing both literal a.b and nested a.b; tests now use separate schemas for those distinct cases.

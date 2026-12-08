# Data Model: Quote and Backtick Handling

This feature adds no persisted application tables. The following values describe the existing names, settings, and model text as they cross parsing/rendering boundaries.

## Identifier

| Field | Meaning |
| --- | --- |
| `raw_parts` | Ordered original name components; an embedded period in one component is data |
| `quote_policy` | Existing per-component policy for relation rendering |
| `execution_reference` | Rendered Spark reference with boundaries preserved and backticks escaped once |
| `comparison_identity` | Raw components normalized only according to existing runtime case rules |

Relations and nested column paths each contain identifiers but are not interchangeable. Raw `a` followed by `b` in a path differs from the single raw name `a.b`. A raw backtick is retained in the original name; the doubled form is only a rendered reference.

**Validation**: Existing quote policies stay authoritative. Names in explicitly quoted references use the existing grammar. No general punctuation rejection is introduced for raw names. Re-escaping an already-rendered reference is not a supported use of a raw-name quoting API.

## Text Setting

| Field | Meaning |
| --- | --- |
| `kind` | Description, property key/value, option, or supported path/trigger |
| `original_value` | Supplied value before any existing type conversion |
| `effective_text` | Exact string after existing conversions/defaults |
| `destination_context` | SQL literal content, generated Python value, or writer argument |
| `retrieved_text` | Stored metadata or exact argument observed by the writer |

**Invariant**: Accepted text keeps the same characters and code points after rendering and execution. Literal backslash-n differs from an actual newline. Astral characters remain one original character, not a surrogate pair in a Python string.

**Validation**: Keep existing property filtering, string-only option types, allowed keys, file-format gates, location requirements, and omitted-setting defaults. Only boundaries that already convert values to strings retain that conversion. `None` configuration versus an empty supplied string retains its current distinction.

**State transitions**: configuration -> validated effective value -> context-specific rendering -> execution -> metadata/argument observation. Property synchronization may create/update/remove an exact key; unrelated keys are unaffected. Rendering is transient and does not become a persisted replacement for original text.

## Model Text

| Field | Meaning |
| --- | --- |
| `compiled_sql` | Authored query after normal model compilation |
| `comment_forms` | Line, block, inline, or trailing comments contained in it |
| `materialization` | Existing table/view/incremental/ephemeral/streaming behavior |
| `expected_results` | Column identities and rows from the equivalent control |

**Invariant**: Statement boundaries added around query text do not become part of a trailing comment. Python serialization of a streaming query restores the exact compiled SQL string before the existing SQL rewrite. No global comment stripping or escape replacement is applied to query source.

## Partition Expression

The shared parser returns a descriptor; it is an internal value, not a new user configuration format.

| Field | Type | Meaning |
| --- | --- | --- |
| `transform` | string | `identity`, `years`, `months`, `days`, `hours`, `bucket`, or `truncate` |
| `column_parts` | ordered list of strings | Decoded original column/path components |
| `column_sql` | string | Execution reference preserving original case and component boundaries |
| `writer_column_sql` | string | Derived argument preserving component identity across Spark writer-reference reparsing |
| `width` | positive integer or absent | Bucket count or truncate width |

**Relationships**: A descriptor contains one Identifier. A PartitionConfig contains an ordered list of descriptors or their normalized comparison forms. Writer capability is checked before rendering. Metadata parsing uses the same structural rules, then applies existing case normalization for comparisons.

**Validation**: One expression per input entry; non-empty names; valid balanced quoted syntax; existing transform arity; strictly positive integer width; no trailing comma or extra statement; string or existing accepted non-mapping sequence input. Preserve tuple/sequence acceptance at the macro boundary by normalizing it to a list. Empty/omitted input is allowed unless the caller requires partitioning.

**State transitions**: input -> structurally parsed descriptor -> writer/file-format capability check -> controlled writer expression -> table metadata -> normalized comparison. Invalid configuration stops before target mutation. A pre-existing target retains its schema and partition configuration; rejection does not substitute a different column name.

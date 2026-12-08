# Implementation Plan: Correct Quote and Backtick Handling

**Branch**: `feature/dbt-spark-tblproperties-v2` | **Date**: 2026-12-04 | **Spec**: [spec.md](spec.md)

**Input**: Feature specification from `specs/001-fix-quote-handling/spec.md`

## Summary

Preserve identifier identity, configured text, and model comment boundaries throughout dbt-spark execution. Retain the completed base-relation and trailing-comment fixes, unify SQL escaped fragments, use Unicode-safe JSON round-trips for generated Python text, and share a structured partition parser across validation, rendering, and metadata comparison. Extend meaningful regression checks and real Spark qualification without modifying other adapter packages or adding dependencies.

## Technical Context

**Language/Version**: Python >=3.10 (declared classifiers 3.10–3.13); Jinja SQL/Python model templates. Primary local validation uses Python 3.12, PySpark 4.1.4, and Java 17.

**Primary Dependencies**: dbt-adapters >=1.24.6,<2; dbt-core >=1.8.0rc1,<2; dbt-common >=1.10,<2; SQLGlot >=30.8,<31; existing Jinja, standard-library JSON, and optional PySpark >=4,<5. No new runtime package dependency.

**Storage**: Existing Spark/Iceberg tables, views, properties, descriptions, partition metadata, and local checkpoint files. No new persistent application schema.

**Testing**: pytest, real Jinja render/compile checks, recording writer doubles, local Spark/Iceberg functional and live tests, existing pre-commit Black/Flake8/MyPy checks, and isolated published-base dependency checks.

**Target Platform**: Existing supported Spark connection methods; primary execution qualification on local session Spark 4.1.4 with Iceberg REST catalog and loopback networking. Preserve existing transport behavior; run existing Apache Spark integration profile for changed SQL grammar where supported.

**Project Type**: Python library and dbt adapter plugin with user-facing Jinja macros and generated worker code.

**Performance Goals**: No additional database round-trips for escaping or partition validation. Scalar escaping is linear in string length; parse each configured partition expression through the existing grammar without persistent caches or new services. No new latency SLA is required by the spec.

**Constraints**: Exact character preservation, quote-policy compatibility, existing writer capability restrictions, standard-library-only inlined write-order jobs, early invalid-partition rejection, unchanged configuration defaults, no credentials in artifacts, and live validation for SQL behavior.

**Scale/Scope**: One adapter package; five user stories, thirteen requirements, six outcomes; six comment forms across four materializations and two runs. Existing runtime support only; no Azure publishing changes or other adapters' feature work.

## Constitution Check

*GATE: assessed before research and reassessed after design.*

The constitution file contains unfilled template placeholders, not adopted rules. No constitutional gate can be derived from example comments. AGENTS.md and the approved specification supply the applicable gates.

| Gate | Pre-research | Post-design evidence |
| --- | --- | --- |
| Scope stays in dbt-spark | Pass | Source changes limited to Spark macros, partition adapter helpers, test environments, tests, and changelog |
| Shared framework impact is bounded | Pass | Base relation escaping remains inherited; no base-framework change planned |
| Macro-callable adapter methods use `@available` | Pass | Pure partition methods are explicitly included in the interface contract |
| SQL behavior has real execution validation | Pass | Quickstart includes Spark literal, metadata, comment, partition, and streaming qualification |
| Required quality and unit checks | Pass | Existing Hatch commands retained; focused contract checks added |
| User-facing fixes have a changelog | Pass | One Fixes entry via `changie new`, plus retain the existing comment-fix entry if separate |
| Existing defaults/types/capabilities remain | Pass | Contract separates escaping from validation and retains non-SQL truncate rejection |
| Credentials stay outside source | Pass | Existing local catalog and authoritative environment example; no credentials in artifacts |

All design gates pass. Implementation-time execution checks remain required; this assessment does not report them as executed.

## Project Structure

### Documentation (this feature)

```text
specs/001-fix-quote-handling/
├── spec.md
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── contracts/
│   └── quoting-and-partitions.md
└── checklists/
    └── requirements.md
```

`tasks.md` is a later `$speckit-tasks` output and is not created by this phase.

### Source Code (repository root)

```text
dbt-spark/
├── src/dbt/adapters/spark/
│   ├── relation.py                 # inherited identifier quoting baseline
│   ├── column.py                   # identifier regression baseline
│   ├── impl.py                     # available partition methods, SQL boundary baseline
│   ├── sql_rewrite.py              # preserve streaming query semantics
│   └── relation_configs/
│       ├── partitions.py           # shared validated descriptors and normalization
│       └── write_order.py          # standalone identifier/full-literal helpers
├── src/dbt/include/spark/macros/
│   ├── adapters.sql
│   ├── relations/tblproperties.sql
│   ├── utils/escape_single_quotes.sql
│   ├── utils/python_string_literal.sql  # planned shared helper
│   └── materializations/
│       ├── table.sql
│       ├── streaming.sql
│       └── incremental/validate.sql
├── tests/unit/                     # escaping, render/compile, parser and policy contracts
├── tests/functional/adapter/       # metadata, properties, comments and streaming results
├── hatch.toml                     # suite discovery and isolated compatibility environments
├── scripts/run_local_tests.sh     # use existing lifecycle and suite orchestration
└── .changes/unreleased/            # Fixes entry
```

**Structure Decision**: Extend existing modules and test fixtures. Partition descriptors belong beside the existing grammar; literal serialization remains in Jinja utility macros. Preserve the standalone write-order module rather than importing adapter helpers into submitted jobs.

## Phase 0 — Research Outcome

Completed [research.md](research.md) resolves literal fragment ownership, Unicode-safe Python serialization, partition grammar/capability differences, early validation, and actual dependency-source verification. No unresolved planning clarification remains.

## Phase 1 — Design

### A. Identifier and model-text regression boundaries

Keep inherited `BaseRelation.quoted()`; do not pre-escape raw relation components or reinstate Spark's removed override. Extend agreement/round-trip cases for repeated backticks, spaces, apostrophes, commas, periods, Unicode, and explicit quote-policy controls. Verify quoted qualified components separately from nested column paths and supported function names.

Retain the schema-query newline before its closing parenthesis. Audit only boundaries that embed model text, including streaming query serialization; do not strip comments or escape SQL source as though it were a data literal. Keep six separate functional classes for the existing comment matrix.

### B. SQL literals and metadata

Extend the escaped-content macro to escape backslashes before apostrophes, retaining caller-supplied delimiters and existing conversion semantics. Replace inline apostrophe-only description replacements. Apply the macro to SQL property keys, values, removal keys, complete location text, and quoted option values. Use identifier quoting for SQL OPTIONS keys that are identifiers. Maintain the standard-library `sql_string` full-literal contract and test equivalent round-trips between it and the macro fragment.

Cover initial creation and later drift synchronization; changes must not repair one path while leaving comment updates or property removal broken. Preserve ignored/system-property filtering and unsupported value validation.

### C. Generated Python values

A shared Jinja scalar-string helper emits a `json.loads` expression from a double-serialized JSON string. All consuming generated scripts import `json` at top-level. Apply it to names, options, properties, query text, locations, checkpoint paths, triggers, and existing scalar `tojson` emissions. Use double-serialized JSON collections for structured settings where existing code requires a collection, preserving prior string conversions at writer boundaries.

This preserves BMP and astral Unicode, quotes, literal escape-like sequences, and actual permitted control characters without a dbt import in the worker. Keep existing option allowlists and fallback semantics. Tests must render actual utility macros, compile generated jobs, and record exact writer arguments rather than replacing escaping with identity functions.

### D. Partition descriptors and validation

Extract a shared parser from the existing SQLGlot Spark grammar. A validated descriptor identifies transform, raw column parts, canonical execution reference, and optional positive integer width. Execution references preserve original case and quote each component separately; comparison normalization retains the runtime case-sensitivity rules.

Expose pure `@available` methods `validate_partition_by(partition_by, file_format, writer, require_partition, materialization)` and `python_partition_spec(partition_by)`. The macro validator retains its signature and contextual error semantics, delegates parsing/capability checks, and runs before hooks or target mutations. The Python rendering macro consumes descriptors and constructs only allowlisted transforms with validated widths and safely serialized column references.

SQL Iceberg retains identity/time/bucket/truncate support. Python/streaming retains identity/time/bucket only; other formats retain current restrictions. Malformed names, extra arguments, invalid widths, multiple expressions in one entry, and unsupported transforms fail before target mutation. Preserve existing accepted sequence inputs at the macro boundary by converting validated non-mapping sequences to lists.

### E. Qualification and requirement coverage

| Requirements | Primary evidence |
| --- | --- |
| FR-001–003, FR-012 | identifier agreement, Spark round-trips, qualified/name policy controls, base 1.24.6 and 1.25.0 compatibility |
| FR-004–005 | actual SQL escaped fragment/full-literal round-trips, persisted docs and SET/UNSET property retrieval |
| FR-006 | Unicode-safe rendered Python compilation and exact recorded arguments, live writer and stream creation |
| FR-007–008 | six comment forms × four materializations × two runs, including ephemeral downstream results |
| FR-009–011 | shared grammar descriptors, capability rejection, authoritative source-column metadata, unchanged target on invalid config |
| FR-013 | simple-value controls, existing defaults, numeric property conversions, omitted/empty and ignored-property behavior |

Extend existing unit test modules and add dedicated quote/literal regression cases as needed. Functional quote coverage may use a new `test_quote_handling.py`; include it and `test_streaming_session.py` explicitly in local suite discovery. Live writer tests must inspect authoritative Iceberg field/source identities instead of removing backticks from textual metadata. Update test doubles for the shared macro/helper signatures.

Add isolated `quote-compat-floor` and `quote-compat-current` Hatch environments using the project package but no editable base pre-install. Pin published base versions 1.24.6 and 1.25.0 respectively; let dependency resolution choose a compatible core and verify the actual versions/import paths. Extend these cases to the current declared floor if it changes before implementation. Do not treat older detached write-order environment pins as the package support contract.

## Delivery Boundaries

This phase delivers design artifacts only. Next, generate dependency-ordered tasks for regression tests, literal boundaries, partition integration, live qualification, environment wiring, and changelog. No implementation edits, release, deployment, or branch switching are part of this planning invocation.

Live implementation qualification refined partition rendering: the descriptor includes derived `writer_column_sql` for Spark DataFrameWriterV2 attribute-name reparsing, while canonical `column_sql` remains appropriate for SQL statements. This applies to identity, time, and bucket arguments, and changes no authored names or capabilities.

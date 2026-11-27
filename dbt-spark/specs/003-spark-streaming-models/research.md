# Research: Spark Streaming Models

## Existing implementation and scope

**Decision**: Audit and preserve the existing materialization, making focused corrections only where it diverges from the feature contract.

**Rationale**: `streaming.sql` already handles both model languages, target creation, active-query lookup, wait behavior, Spark streaming writers and option validation. The source design explicitly labels lifecycle, remote execution, mixed inputs, additional triggers, supervision, schema evolution and full refresh as candidate gaps rather than existing or committed functionality.

**Alternatives considered**: Rebuild streaming from scratch (duplicates functioning code); implement all listed gaps (contradicts the feature's scope).

## Configuration validation and ordering

**Decision**: Ensure existing allowlist validators run before hooks and target metadata changes; reuse them for generating reader and writer options without maintaining a second divergent allowlist.

**Rationale**: Today `streaming.sql` runs pre-hooks and existing-target partition/property synchronization before rendering the main statement, where read/write/legacy option validators are invoked. The specification requires invalid options to fail before target mutation. The existing non-streaming guard is called by Spark table, view, incremental, and snapshot macros; inherited or other materializations need an explicit audit before claiming universal coverage.

**Alternatives considered**: Rely only on current statement rendering (too late for existing-target metadata); duplicate validators at each call site (risks drift).

## Query identity, reuse and lifecycle

**Decision**: Use the rendered target relation as the query name and checkpoint child; look up active queries in the same session and reuse sequentially. Document that model code as well as options requires external restart.

**Rationale**: Both generated language paths already check `spark.streams.active` before model evaluation and print an option-change warning, but the warning omits code changes. There is no cross-process lock or lifecycle manager, so avoid asserting safety under concurrent startup or checkpoint operations.

**Alternatives considered**: Restart automatically or reconcile changes (out of scope and changes operational behavior); add a lock without a defined concurrency contract (unjustified).

## Input rewriting

**Decision**: Keep SQLGlot's Spark-dialect table-node rewriting and adapter-managed streaming reads; verify declared relation matching and semantics with focused tests.

**Rationale**: `sql_rewrite.py` already replaces relation nodes, preserves aliases, and explicitly reports parsing and unmatched-input errors. Python uses streaming reads for table-valued dbt inputs while direct user reads remain outside adapter control. SQLGlot may reformat comments or SQL text, so assertions should check preserved meaning, not byte-for-byte output.

**Alternatives considered**: String replacement (can alter comments and literals); change user-authored Python reader options (violates the boundary).

## Spark and Iceberg verification

**Decision**: Use the existing unit suite as the fast gate and the existing opt-in local Spark suite as a live check, adding only focused tests needed to prove missing contract behavior.

**Rationale**: `hatch.toml` pins local tests to PySpark 4.1.4; the fixture configures Iceberg Spark runtime 1.12.0, temporary warehouse/checkpoints, and cleanup. The README's local-test description still says Spark 3.5.6 and should be corrected. The current live streaming test executes a rendered Python macro directly; it is not proof of end-to-end dbt execution or SQL streaming input handling.

**Alternatives considered**: Claim the live test proves all SQL/Python requirements (unsupported); require a credentialed remote Spark deployment (not required by the source design).

## Evidence and limits

- Focused baseline: `.hatch/write-order-tests/bin/python -m pytest --noconftest -o addopts='' tests/unit/test_streaming_materialization.py -q` passed 50 tests on 2026-11-27. This verifies existing unit tests only.
- Local live tests were not run during planning. A future validation must distinguish tests that pass, skip, or fail and must not report a skipped suite as a live certification.
- No adapter-specific throughput or availability target is specified; source and sink behavior, operational checkpoint durability, and deployment security remain external responsibilities.

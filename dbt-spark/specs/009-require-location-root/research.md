# Research: Require Explicit Spark Storage Locations

## Decision 1: Keep one shared enforcement boundary

- **Decision**: Enforce missing-root behavior only inside the existing SQL and Python location helpers.
- **Rationale**: All permanent table, seed, write-order, physical-staging, and streaming callers already request location behavior through these helpers. Central enforcement prevents divergence, preserves temporary-view and other helper-bypass paths, and matches the specified compiler-time boundary.
- **Alternatives considered**:
  - Add a global project/model parse-time validator: rejected because the specification explicitly does not promise that every model requires storage and because runtime branches differ.
  - Add checks to each materialization caller: rejected because duplicate policy would drift across SQL, Python, seed, write-order, and streaming paths.

## Decision 2: Preserve the enabled-by-default flag and explicit opt-out

- **Decision**: Retain the registered `require_location_root` flag with default `true`; with no root and the flag disabled, emit no explicit location.
- **Rationale**: The flag is already registered in `src/dbt/adapters/spark/impl.py`, documented for users, and used by both location helpers. Existing local and functional profiles disable it when testing provider-managed placement.
- **Alternatives considered**:
  - Make the default disabled: rejected because it would not meet the governance intent of explicit locations.
  - Remove the opt-out: rejected because managed-table deployments and current test profiles intentionally rely on provider-managed placement.

## Decision 3: Preserve relation-sensitive location derivation

- **Decision**: Keep permanent locations based on the model alias and Python physical-staging locations based on the supplied final target relation identifier.
- **Rationale**: `python__location_clause(target_relation=none)` already accepts relation objects and strings, including microbatch and custom staging identifiers, while the SQL helper uses the permanent model alias. This aligns each generated location with the relation being created.
- **Alternatives considered**:
  - Reconstruct staging identifiers from model aliases: rejected because it can disagree with hooks and microbatch suffixes.
  - Always use the model alias: rejected because permanent and physical staging tables would collide.

## Decision 4: Preserve format-specific outputs and concatenation semantics

- **Decision**: Keep SQL clause rendering, Iceberg table properties, non-Iceberg writer options, `is not none` presence checks, and direct slash concatenation unchanged.
- **Rationale**: These are established observable contracts and are already covered in part by macro tests. Introducing trimming, normalization, blank-value rejection, or path validation would expand scope and could break valid deployment-specific paths.
- **Alternatives considered**:
  - Normalize trailing slashes or reject empty roots: rejected by the feature boundary.
  - Treat every format identically: rejected because the existing Python writer uses different Spark location APIs for Iceberg and non-Iceberg formats.

## Decision 5: Complete a shared behavior matrix in existing tests

- **Decision**: Extend existing unit suites rather than creating a parallel test framework. Cover both helper types for null/absent roots, enabled/disabled settings, configured roots, empty strings, trailing slashes, format-specific Python output, and staging relation identifiers. Use existing streaming, write-order, and local Spark functional tests for caller integration.
- **Rationale**: `tests/unit/test_macros.py` already renders both helpers and contains part of the Python matrix, but no equivalent SQL enabled-error test is present. Existing caller tests provide lower-cost integration coverage without duplicating setup.
- **Alternatives considered**:
  - Functional-test every path against live storage: rejected because helper rendering is deterministic and local functional infrastructure is unnecessary for most matrix cases.
  - Test only current implementation branches: rejected because the specification requires cross-language and cross-caller compatibility.

## Verified implementation surfaces

- `src/dbt/adapters/spark/impl.py` registers the default-enabled `require_location_root` flag.
- `src/dbt/include/spark/macros/adapters.sql` implements SQL and Python location rendering, actionable compiler errors, presence checks, and format-specific Python output.
- Table, seed, write-order, Python table, physical staging, and streaming paths call one of the shared location helpers.
- Temporary-view table creation bypasses the helper.
- Existing tests cover configured SQL output, configured Python output, staging and microbatch identifiers, non-Iceberg options, disabled Python omission, and enabled Python failure.
- Existing local Spark coverage explicitly disables the flag for catalog-managed tables and validates real physical-staging locations separately.

No external dependency or additional storage service is required.

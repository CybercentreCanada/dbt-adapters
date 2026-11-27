# Research: Spark Python Incremental Staging Location

## Decision 1: Derive physical staging paths from the final staging relation

- **Decision**: For a physical Python incremental staging write with `location_root`, use the final staging relation as the input to location selection. Continue to use the permanent target relation for permanent Python writes.
- **Rationale**: The location macro and shared Python writer already support relation-based location selection. The incremental materialization chooses between a temporary view and physical staging, then uses the staging relation for the write and cleanup. Passing the actual write relation keeps location derivation aligned with the relation that is created and avoids independently reconstructing a staging identifier.
- **Alternatives considered**:
  - Derive a staging suffix separately from the model alias: rejected because it can diverge from microbatch or customized relation identifiers.
  - Change all Python writes to use staging-style paths: rejected because permanent writes must remain alias-based.

## Decision 2: Preserve existing physical-versus-view selection and lifecycle

- **Decision**: Do not change which submission methods require physical staging, incremental strategy behavior, or cleanup. Limit the behavior change to location derivation for the physical Python staging write.
- **Rationale**: The incremental materialization already selects physical staging for relevant Python submission methods and drops the physical staging relation after a successful strategy. The session-based submission path uses a temporary view and must retain that behavior.
- **Alternatives considered**:
  - Convert view-based staging to a physical table: rejected because it changes established behavior and is unnecessary to address physical path collisions.
  - Change the cleanup lifecycle: rejected because the feature does not require a lifecycle change.

## Decision 3: Honor Iceberg's table location contract

- **Decision**: Preserve the existing format-specific location options; Iceberg writes must use the table property that establishes the table location, while non-Iceberg formats retain their current location option.
- **Rationale**: The shared Python writer already distinguishes Iceberg from other formats. Local Spark Iceberg functional coverage can verify the actual catalog location, not just the rendered macro output.
- **Alternatives considered**:
  - Treat all formats as accepting the same location option: rejected because local integration evidence documents that Iceberg ignores the generic DataFrameWriterV2 location option.

## Existing implementation and validation points

- `src/dbt/include/spark/macros/materializations/incremental/incremental.sql` selects physical staging versus a temporary view and coordinates staging writes, strategy execution, and cleanup.
- `src/dbt/include/spark/macros/adapters.sql` implements Python location selection, including the permanent alias default and staging identifiers.
- `src/dbt/include/spark/macros/materializations/table.sql` contains the shared Python writer and applies the location clause to its target relation.
- `tests/unit/test_macros.py` covers permanent and staging location rendering, including microbatch-suffixed relation names and format-specific location options.
- `tests/functional/adapter/test_python_incremental_staging_location.py` verifies actual Iceberg locations, results, physical staging cleanup, and temporary-view compatibility using the local profile.

No external research or new dependency is required; the behavior and test infrastructure are present in the repository.

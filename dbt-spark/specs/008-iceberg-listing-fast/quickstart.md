# Quickstart: Validate Iceberg Listing Fast Mode

## Primitives

Run from `dbt-spark/`:

```bash
hatch run unit-tests -- tests/unit/test_adapter.py tests/unit/test_session_correctness.py
```

For live validation:

```bash
DBT_RUN_ICEBERG_LISTING_TESTS=1 hatch run integration-tests -- tests/functional/adapter/test_iceberg_listing.py
```

## Required Unit Cases

1. Dispatch fast listing only when both behavior flags are enabled and catalog eligibility succeeds.
2. Verify the exact Iceberg-only catalog class and rejection of mixed/custom catalogs.
3. Verify positive and negative cache outcomes by session and catalog.
4. Verify concurrent cache misses perform one catalog lookup.
5. Verify JVM fallback and retry after handled detection failure.
6. Verify zero, one, and 1,000 relation rows produce exactly two namespace queries and no macros or describes.
7. Verify temporary-row exclusion and persistent-view deduplication.
8. Verify quote/include policies, database/schema identity, and on-demand column lookup.
9. Verify missing-schema handling for each namespace query.
10. Verify permission and unsupported-view errors propagate.

## Live Validation

Use a local Spark session with an Iceberg-only catalog and persistent-view support.

Create and clean up:
- One persistent Iceberg table.
- One persistent view over that table.
- One temporary view colliding with the persistent table name.

Compare regular and fast listing by database, schema, identifier, relation type, and Iceberg type. Confirm that presentation metadata is not used as a proxy for column availability.

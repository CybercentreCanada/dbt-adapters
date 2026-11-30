# Internal Listing Contract

## Dispatch

The adapter dispatches relation discovery according to the following matrix:

| V2 enabled | Fast enabled | Catalog eligible | Selected path |
|---|---|---|---|
| No | Any | Any | V1-first regular listing |
| Yes | No | Any | V2-first regular listing |
| Yes | Yes | Remote, unknown, mixed, custom | V2-first regular listing |
| Yes | Yes | Confirmed local Iceberg-only session catalog | Fast listing |

## Fast Listing

For an eligible call:

1. Execute `SHOW TABLES IN <schema_relation> LIKE '*'`.
2. For normal relation listings, execute `SHOW VIEWS IN <schema_relation> LIKE '*'`.
3. Exclude temporary rows.
4. Deduplicate persistent views against table identities.
5. Return persistent tables and views with the requested database/schema and identifier.

The fast listing call executes no per-relation `DESCRIBE` operation.

## Catalog Detection

Catalog detection:

- Uses `spark.sql.catalog.<catalog>` when configured.
- Falls back to the live JVM catalog class when configuration is absent.
- Resolves `spark.catalog.currentCatalog()` on each call when no catalog is supplied.
- Caches positive and negative results by session and resolved catalog.
- Allows concurrent calls for the same pair to observe one cache miss lookup.

## Error Contract

- Recognized missing-schema errors return `[]`.
- Unknown catalog class or handled detection failure retains regular listing.
- Permission, unsupported view listing, and other fast-listing execution errors propagate.
- Fast-listing execution errors never trigger automatic regular-listing fallback.

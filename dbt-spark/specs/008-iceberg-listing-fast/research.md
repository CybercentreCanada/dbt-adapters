# Research: Iceberg Listing Fast Mode

## Decision: Eligible only for confirmed local Iceberg Spark catalogs

**Decision**: Use fast listing only for a Spark session connection when the behavior flag and V2 listing flag are enabled and the resolved catalog class is exactly `org.apache.iceberg.spark.SparkCatalog`.

**Rationale**: The exact class is sufficient to avoid provider inference from model configuration and excludes mixed-provider `SparkSessionCatalog` and custom catalogs.

**Alternatives considered**:
- Infer eligibility from model `file_format`: rejected because mixed catalogs remain possible.
- Permit all Iceberg-named catalogs: rejected because custom names and classes do not prove provider behavior.
- Enable for remote connections: rejected because catalog and JVM discovery are local-session mechanisms.

## Decision: Cache positive and negative catalog classifications

**Decision**: Cache boolean classification results by Spark session object and resolved catalog name under the adapter's lock.

**Rationale**: Repeated and concurrent discovery calls avoid duplicate class lookups, while separate sessions and catalogs remain isolated.

**Alternatives considered**:
- Global cache by catalog name: rejected because sessions may have different catalog state.
- Cache only positive matches: rejected because negative class determinations are also stable and should avoid repeated work.
- No cache: rejected because repeated catalog detection would add overhead.

## Decision: Retry transient and unknown detection failures

**Decision**: Log handled catalog detection failures at debug level, return regular-listing eligibility, and do not cache unknown or failed results.

**Rationale**: Detection failures must not convert relation discovery into a false success or permanently disable the optimization.

**Alternatives considered**:
- Cache failures as negative: rejected because subsequent calls could remain permanently degraded.
- Raise detection exceptions: rejected because regular listing should remain available.

## Decision: Use exactly two namespace queries

**Decision**: Successful fast listing executes `SHOW TABLES` and `SHOW VIEWS` once for the requested namespace and builds relations from the resulting rows.

**Rationale**: Persistent views and table identities can be derived from namespace rows without per-relation `DESCRIBE` calls.

**Alternatives considered**:
- Keep per-relation `DESCRIBE`: rejected because it defeats the optimization.
- Use only `SHOW TABLES`: rejected because persistent views would not be represented accurately.

## Decision: Preserve missing-schema handling and propagate other errors

**Decision**: Recognized missing-schema errors from either namespace query return an empty list. Permissions, unsupported view listing, and other execution failures propagate unchanged.

**Rationale**: The fast path must not turn authorization or unsupported-operation failures into success-shaped empty results or silently retry regular listing.

**Alternatives considered**:
- Automatically retry regular listing: rejected because that can hide an explicitly selected fast-path failure.
- Convert all listing errors to empty results: rejected because it loses error visibility.

## Decision: Defer presentation metadata

**Decision**: Fast-listing relations use empty presentation metadata and rely on existing column/catalog paths when metadata is requested.

**Rationale**: Empty presentation metadata does not establish an empty column set, and dbt documentation and catalog discovery can still fetch columns on demand.

**Alternatives considered**:
- Describe every relation eagerly: rejected because it recreates the per-relation cost being removed.
- Stop column metadata for fast relations: rejected because documentation and catalog discovery would become incomplete.

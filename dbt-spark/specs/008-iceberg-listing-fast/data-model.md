# Data Model: Iceberg Listing Fast Mode

## Behavior Setting

**Entity**: Iceberg Listing Fast Setting

- `name`: `iceberg_listing_fast`
- `default`: `true`
- `scope`: Adapter behavior configuration
- `relationship`: Applies only when `use_v2_relation_listing` is also `true`

## Catalog Classification

**Entity**: Catalog Classification

- `session`: Spark session object
- `catalog`: Resolved catalog name
- `result`: Iceberg-only (`true`) or not eligible (`false`)
- `cache key`: `(session, catalog)`
- `state`: Definitive positive/negative, or uncached unknown/failure

**Validation**:
- Remote credentials never enter classification.
- Only the exact Iceberg Spark catalog class is positive.
- Unknown classes and handled detection failures are uncached.

## Namespace Listing Row

**Entity**: Listing Row

- `namespace`
- `relation_name`
- `is_temporary`

**Validation**:
- Rows with `is_temporary=true` are excluded.
- Returned relation database and schema come from the requested schema relation.
- View and table identity is `(namespace, relation_name)`.

## Returned Relation

**Entity**: Persistent Relation

- `database`: Requested relation database
- `schema`: Requested relation schema
- `identifier`: Persistent namespace relation name
- `quote_policy`: Preserved from the requested relation
- `include_policy`: Preserved and forced to include the identifier
- `type`: Table or view
- `is_iceberg`: Table `true`; view `false`
- `is_delta`: Always `false`
- `is_hudi`: Always `false`
- `information`: Empty presentation metadata

**Identity rules**:
- Persistent tables and persistent views are separate type values.
- A persistent view removes a colliding table result with the same namespace and name.
- Temporary rows never contribute persistent identity.

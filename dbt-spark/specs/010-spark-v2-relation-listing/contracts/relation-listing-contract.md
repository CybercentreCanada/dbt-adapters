# Internal Contract: Spark Relation Listing

This contract describes the Python behavior of `SparkAdapter.list_relations_without_caching(schema_relation)`. It is an internal adapter contract, not a REST or external API.

## Input

```text
list_relations_without_caching(schema_relation: BaseRelation) -> list[BaseRelation]
```

The input identifies the namespace to list and supplies database/catalog, schema, quote policy, and include policy.

## Dispatch Contract

| Table-only mode | `use_v2_relation_listing` | `iceberg_listing_fast` | Catalog eligibility | Selected path |
| --- | --- | --- | --- | --- |
| Off | `false` | Either | Any | V1-first |
| Off | `true` | `false` | Any | Regular V2-first |
| Off | `true` | `true` | Ineligible or unknown | Regular V2-first |
| Off | `true` | `true` | Eligible | Fast listing |
| On | `true` | `true` | Eligible | Fast listing, tables only |
| On | Otherwise | Any | Any | Table-only describe path |

## Fallback Contract

### Regular V2 fallback

Regular V2 may attempt V1 once only when a `DbtRuntimeError` message satisfies one of:

- contains `"not supported"` case-insensitively
- contains `"UNSUPPORTED_"` case-sensitively

The fallback must emit a debug-level log.

### V1 fallback

V1 may attempt regular V2 only when the error message contains:

```text
SHOW TABLE EXTENDED is not supported for v2 tables
```

All other operational failures propagate unless the established missing-object handler recognizes them.

## Missing-Object Contract

At the regular V1-first and V2-first wrapper boundaries, recognized missing-schema and missing-table/view errors return an empty list. At the V1-to-V2 fallback boundary and fast-listing boundary, recognized missing-schema errors return an empty list, while missing-table/view errors propagate unless handled during individual relation metadata retrieval.

The table-only describe path has no outer missing-schema or missing-object normalization; errors at that boundary propagate.

If a relation disappears during a DESCRIBE operation, omit that relation and continue processing surviving listed relations.

Permission errors, malformed identifiers, and unrelated runtime errors must propagate.

## Relation Identity Contract

Relations must retain:

- database/catalog identity from the requested relation when available
- schema identity
- identifier
- quote policy
- include policy, except identifier inclusion is enabled for returned relations
- relation type and provider metadata when available

An absent catalog must not render as the string `"None"`. Empty DESCRIBE metadata must raise an explicit error instead of fabricating a relation.

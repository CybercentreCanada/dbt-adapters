# Data Model: Spark V2 Relation Listing

## Listing Configuration

**ListingConfiguration**

| Field | Meaning | Values/Rules |
| --- | --- | --- |
| `use_v2_relation_listing` | Preferred regular listing mechanism | Boolean; default `true` |
| `iceberg_listing_fast` | Enables eligible catalog fast listing | Boolean; default `true` |
| `catalog_eligibility` | Whether the current Spark catalog is confirmed eligible | Eligible, ineligible, or unknown |
| `table_only_mode` | Restricts returned relations to tables | Boolean |

## Listing Selection

**ListingSelection**

| Input State | Selected Path |
| --- | --- |
| Non-table-only mode + V2 enabled + fast enabled + eligible catalog | Fast listing |
| Non-table-only mode + V2 enabled + fast disabled or catalog ineligible/unknown | Regular V2 listing |
| V2 disabled + non-table-only mode | V1-first listing |
| Table-only mode + V2 enabled + fast enabled + eligible catalog | Fast listing |
| Table-only mode + otherwise | Existing table-only DESCRIBE listing |

## Listing Outcome

**ListingOutcome**

| Outcome | State Change | Error Visibility |
| --- | --- | --- |
| Success | Return discovered relations | No error |
| Missing schema at regular wrappers, V1-to-V2 fallback, or fast listing | Return an empty relation list | No error at those boundaries |
| Missing table/view at regular V1-first or V2-first wrapper | Return an empty relation list | No error at those boundaries |
| Missing table/view at V1-to-V2 fallback or fast listing boundary | Stop listing | Propagate the error, except a relation that disappears during its own metadata retrieval is omitted |
| Listing error at table-only describe outer boundary | Stop listing | Propagate the error; per-relation missing-object handling still applies |
| Disappeared relation during DESCRIBE | Omit only that relation | Preserve sibling relations; debug log is permitted |
| Recognized unsupported V2 | Attempt V1 once | Debug-level fallback log |
| Recognized unsupported V1 for V2 tables | Attempt regular V2 once | No success-shaped masking |
| Permission, invalid identifier, or unrelated runtime failure | Stop listing | Propagate the original runtime error |
| Empty DESCRIBE metadata for an existing row | Stop listing | Raise an explicit error |

## Relation

**Relation**

Fields include database/catalog identity, schema, identifier, relation type, provider flags, quote policy, and include policy. The constrained fields are:

| Field | Validation |
| --- | --- |
| `database` | An absent catalog must not be rendered as the literal `"None"` value. |
| `quote_policy` | Preserve the requested relation's quote policy. |
| `include_policy` | Preserve the requested relation's inclusion policy except that identifier inclusion is enabled. |
| `type` | Distinguish returned views and tables accurately. |

DESCRIBE metadata must be present for a listed row that is not missing.

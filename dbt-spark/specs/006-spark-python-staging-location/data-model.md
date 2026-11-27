# Data Model: Spark Python Incremental Staging Location

This feature changes how a physical Python staging write selects a storage path. It introduces no persisted dbt metadata or new externally stored entity.

## Entities

### Permanent Target Relation

- **Purpose**: The durable model relation receiving incremental results.
- **Fields**:
  - `identifier`: The permanent model relation identifier, corresponding to the model alias.
  - `location`: When a location root is configured, `<location_root>/<model_alias>`.

### Staging Relation

- **Purpose**: Holds newly computed data before the incremental strategy applies it to the permanent target.
- **Fields**:
  - `identifier`: The final relation identifier; may include the default temporary suffix, a microbatch suffix, or a supported customized identifier.
  - `location`: For physical Python staging with a configured location root, `<location_root>/<final_staging_relation_identifier>`; this must differ from the permanent target location.
- **Validation**: The final staging identifier must differ from the permanent target identifier. If the resolver returns the target identifier, staging creation is rejected before any staging write.
- **Lifecycle**: Created or materialized for physical staging, consumed by the incremental strategy, and removed after successful completion using existing cleanup behavior. If staging uses a temporary view, it remains on the existing view lifecycle.
- **Location invariant**: For physical Python staging with a configured location root, its location is `<location_root>/<final_staging_relation_identifier>` and differs from the permanent target location.

### Storage Location Root

- **Purpose**: Configured parent path for a model's permanent and staging storage.
- **Relevant attributes**: Root path and relation identifier used to derive the child location.
- **Validation**: When absent, existing root-required validation and location behavior remain unchanged.

### Incremental Strategy

- **Purpose**: Applies staged model output to the permanent target.
- **Relationship**: Reads from the staging relation and writes/merges into the permanent target; its supported strategies share the same staging location invariant.

## Validation and identity rules

- The final relation being written is the source of truth for deriving its location.
- Permanent and staging locations must not resolve to the same storage path.
- The final staging identifier must be used without bypassing supported staging-relation routing.
- No new entity identity, persisted state, or schema migration is introduced.

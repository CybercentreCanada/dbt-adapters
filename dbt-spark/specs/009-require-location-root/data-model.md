# Data Model: Require Explicit Spark Storage Locations

## Location Requirement Flag

- **Purpose**: Determines whether a location request without a configured root fails compilation.
- **Fields**:
  - **Name**: `require_location_root`
  - **Type**: Boolean
  - **Default**: `true`
  - **Scope**: Project-level behavior configuration
- **States**:
  - **Enabled**: A missing or null root causes a compiler error when a location helper renders.
  - **Disabled**: A missing or null root produces no explicit location assignment.
- **Invariant**: The flag does not override a supplied string root.

## Storage Location Root

- **Purpose**: Parent location used to derive a table or physical staging location.
- **Fields**:
  - **Name**: `location_root`
  - **Accepted configured form**: String
  - **Absence states**: Missing or null
  - **Scope**: Resolved from the current model's or seed's effective dbt config. It may be set directly on that resource or inherited from an applicable project subtree under `models:` or `seeds:`; a more-specific applicable config takes precedence according to dbt's normal config resolution.
- **Validation rules**:
  - Missing and null are equivalent for location enforcement.
  - Any supplied string is present, including an empty string.
  - No normalization, URI validation, blank-value validation, or writability check is implied.
- **Relationship**: Combined with a location identifier by direct slash concatenation.

## Model Alias

- **Purpose**: Identifies the permanent model or seed target used by SQL and default Python permanent location rendering.
- **Fields**:
  - **Name**: `alias`
  - **Source**: Resolved model node
- **Invariant**: A missing-root error identifies this alias even when Python staging supplies a different target relation.

## Location Request

- **Purpose**: Represents a helper render that asks for a location decision.
- **Inputs**: `location_root`, `require_location_root`, permanent model alias, optional target relation, and file format.
- **Outputs**: An explicit SQL location clause, Python target location plus writer assignment, no explicit assignment, or a compilation failure.

### Decision matrix

| Root | Flag | Result |
| --- | --- | --- |
| Missing or null | Enabled | Compiler error identifying the model alias and corrective options |
| Missing or null | Disabled | No explicit location assignment |
| Supplied string | Either | Derived location is rendered |

## Permanent Target Location

- **Identifier basis**: Model alias for the SQL helper and the default Python helper.
- **Derived form**: `<location_root>/<model_alias>`
- **Lifecycle**: Used for table or seed creation/replacement; it does not relocate existing tables.

## Physical Staging Relation Location

- **Identifier basis**: Final Python target relation identifier supplied to the helper.
- **Derived form**: `<location_root>/<final_staging_identifier>`
- **Examples**: `orders__dbt_tmp`, `orders__dbt_tmp_batch_1`, or a supported custom staging identifier.
- **Relationship**: Can differ from the permanent target location while using the same configured root.

## Enforcement Boundary

No persisted state is created by this feature. A caller that does not render a location helper is outside the enforcement boundary; a caller that renders it is checked even if a later runtime branch would not create a persistent table.

# Feature Specification: Require Explicit Spark Storage Locations

**Feature Branch**: `009-require-location-root`

**Created**: 2026-11-30

**Status**: Draft

**Input**: [spec-design-spark-flag-require-location-root.md](../spec-design-spark-flag-require-location-root.md)

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Require an Explicit Location by Default (Priority: P1)

As a data engineer, I want table-producing work to fail clearly when no storage location root is configured, so that placement does not silently depend on deployment-specific defaults.

**Why this priority**: This prevents newly created data assets from appearing in unexpected storage locations and makes the corrective action visible before table creation proceeds.

**Independent Test**: Compile a table-producing model or seed with no storage location root while the requirement remains enabled, and verify that compilation stops with an actionable message.

**Acceptance Scenarios**:

1. **Given** the location requirement is enabled and a model alias is known, **When** the model's location is resolved without a configured root, **Then** compilation fails and the message identifies the alias and explains how to configure a root or disable the requirement.
2. **Given** the location requirement remains at its default value, **When** a seed's location is resolved without a configured root, **Then** compilation fails before a table location is assigned.
3. **Given** a user disables the location requirement, **When** a location is resolved without a configured root, **Then** compilation succeeds without assigning an explicit location and placement remains under the engine or provider's normal rules.

---

### User Story 2 - Preserve Configured and Staging Locations (Priority: P2)

As a data engineer, I want an explicitly configured location root to continue controlling permanent and staging placement, so that model outputs remain predictable when the safety requirement is enabled or disabled.

**Why this priority**: Explicit locations are already the source of truth for deployments that use this configuration, and the change must not disrupt established placement or staging isolation.

**Independent Test**: Resolve permanent and physical staging locations with an explicit root, under both enabled and disabled requirement settings, and verify that all derived paths remain based on the appropriate final relation identifier.

**Acceptance Scenarios**:

1. **Given** a configured root and model alias, **When** the permanent location is resolved under either requirement setting, **Then** the location uses the root followed by the permanent model alias.
2. **Given** a configured root and a physical staging relation with a temporary or batch-specific identifier, **When** its location is resolved, **Then** the staging location uses the final staging identifier rather than the permanent model alias.
3. **Given** a configured root, **When** the user disables the location requirement, **Then** the explicit root remains authoritative rather than being ignored.
4. **Given** an applicable project configuration supplies a root and a model or seed supplies a more-specific root, **When** its location is resolved, **Then** the more-specific configured value is used according to dbt's normal configuration precedence.

---

### User Story 3 - Apply Consistent Behavior Across Creation Paths (Priority: P3)

As an adapter maintainer, I want all creation paths that request location assignment to follow the same requirement, so that SQL models, Python models, seeds, write-order operations, incremental staging, and streaming initialization do not disagree.

**Why this priority**: Consistent location behavior reduces confusing differences between supported model types while retaining paths that intentionally do not request a table location.

**Independent Test**: Exercise each supported creation path that requests a permanent or physical staging location and compare its missing-root, disabled-requirement, and configured-root outcomes.

**Acceptance Scenarios**:

1. **Given** a supported permanent-table, seed, incremental, write-order, or physical-staging path, **When** that path requests location resolution with no root and the requirement is enabled, **Then** it produces the same actionable failure behavior.
2. **Given** a supported SQL or Python model path, **When** a string root is supplied, **Then** the resolved placement is consistent with the permanent or final staging identifier.
3. **Given** a streaming sink or model initialization path that requests a location, **When** no root is supplied and the requirement is enabled, **Then** initialization stops with the same corrective guidance.
4. **Given** a path that intentionally creates no persistent table location, **When** that path runs without a root, **Then** it is not newly blocked solely because the location helper is unused.

---

### Edge Cases

- A missing root and an explicitly null root have the same outcome.
- A supplied string root, including an empty string, is treated as present; this feature does not add blank-value or URI validation.
- A trailing slash remains subject to existing concatenation behavior; the feature does not add path normalization.
- The requirement applies when a location is requested during compilation, even if a later runtime branch would not create a persistent table.
- Existing tables are not relocated and the feature does not migrate stored data.
- A missing root is only rejected on paths that resolve a location; the feature does not promise a global parse-time check for every model.
- `require_location_root` is a project behavior flag under `flags`; `location_root` is a resource config resolved for the current model or seed. A root may be inherited from an applicable `models:` or `seeds:` subtree in `dbt_project.yml`, and a more-specific model or seed config follows dbt's normal precedence.
- Explicit locations do not grant storage access, validate writability, or prove that the destination is authorized by deployment policy.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The adapter MUST provide a project-level `require_location_root` behavior flag.
- **FR-002**: The default value of `require_location_root` MUST be enabled.
- **FR-003**: When a storage location is requested and the configured root is null or absent, an enabled `require_location_root` flag MUST stop compilation before location assignment.
- **FR-004**: A missing-root failure MUST identify the affected model alias and direct the user to either configure `location_root` or disable `require_location_root`.
- **FR-005**: When a storage location is requested, the root is null or absent, and the flag is disabled, the adapter MUST omit an explicit location assignment and preserve provider-managed placement.
- **FR-006**: A supplied string `location_root` MUST remain authoritative regardless of the flag setting.
- **FR-007**: Permanent table locations MUST continue to use the configured root and the permanent model alias.
- **FR-008**: Physical Python staging locations MUST continue to use the configured root and the final staging relation identifier, including temporary and microbatch suffixes.
- **FR-009**: The missing-root, opt-out, and configured-root behaviors MUST be consistent for permanent tables, seeds, incremental creation or replacement, physical staging, write-order creation, and streaming initialization paths that request a location.
- **FR-010**: The adapter MUST NOT add location assignment to paths that do not request a persistent table location.
- **FR-011**: The adapter MUST NOT add blank-value validation, URI validation, path normalization, storage authorization checks, writability checks, directory creation, or existing-table relocation as part of this feature.
- **FR-012**: Changing the flag MUST NOT change already-configured permanent or physical staging location derivation.
- **FR-013**: Error and compatibility behavior MUST be verifiable for both flag settings, null or absent roots, configured roots, and location-bearing creation paths.
- **FR-014**: `location_root` MUST be read from the current model's or seed's resolved dbt config. It MAY be set directly on that resource or inherited from an applicable project config under `models:` or `seeds:`; more-specific applicable config MUST take precedence according to dbt's normal config resolution. `require_location_root` MUST remain a project behavior flag under `flags`, not a model or seed config.

### Configuration Scope

Configure `require_location_root` as a project behavior flag. Configure `location_root` as a model or seed resource config, either directly on the resource or in an applicable project configuration subtree. For example:

```yaml
flags:
  require_location_root: true

models:
  my_project:
    +location_root: /warehouse/models

seeds:
  my_project:
    +location_root: /warehouse/seeds
```

These project-level values are defaults for applicable resources. A more-specific model or seed config may supply its own root and takes precedence under dbt's normal configuration resolution. The adapter reads the resolved value for the current resource; it does not implement a separate inheritance or precedence system.

### Key Entities

- **Location Requirement Flag**: The project-level setting that determines whether a missing storage location root blocks location resolution; enabled by default.
- **Storage Location Root**: The configured parent location from which table placements are derived.
  - **Scope**: Resolved per model or seed from its effective dbt resource config; it may be set directly or inherited from applicable project configuration under `models:` or `seeds:`.
- **Model Alias**: The final permanent identifier used when deriving a model's storage location.
- **Permanent Target Location**: The storage placement assigned to the persistent model or seed.
- **Physical Staging Relation**: A persisted intermediate relation whose location is derived from its final staging identifier.
- **Location Request**: A model creation or initialization path that asks the adapter to assign a storage placement and is therefore subject to the requirement.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: In 100% of tests where the flag is enabled and a location is requested without a root, compilation stops before location assignment and the message contains the alias plus both corrective options.
- **SC-002**: In 100% of tests where the flag is disabled and no root is supplied, supported location requests complete without an explicit location assignment.
- **SC-003**: Every tested configured root produces the expected permanent location from the permanent alias and the expected physical staging location from the final staging identifier under both flag settings.
- **SC-004**: Every supported permanent, seed, incremental, write-order, physical-staging, and streaming initialization test follows the same flag outcome for equivalent root and alias inputs.
- **SC-005**: Compatibility tests confirm that paths without a persistent location request retain their prior behavior.
- **SC-006**: All tests for empty roots, trailing slashes, null roots, absent roots, microbatch staging identifiers, and both flag settings complete with the outcomes defined in this specification.
- **SC-007**: Focused unit and functional validation completes without introducing path normalization, access checks, storage probes, or table relocation.
- **SC-008**: Configuration tests confirm that model and seed roots are resolved from their applicable project config and that a more-specific resource config overrides an inherited value according to dbt's normal config precedence.

## Assumptions

- The storage provider and catalog already support the locations configured by the user.
- Storage credentials, authorization, governance, and writability remain deployment responsibilities.
- Existing staging relation naming and cleanup behavior are authoritative and are not redesigned by this feature.
- Physical staging locations and permanent model locations must remain distinct whenever their relation identifiers differ.
- Paths that bypass location resolution are intentionally outside the enforcement boundary.
- A configured empty string is present rather than missing, preserving existing derivation behavior.
- Validation uses isolated test storage and never production data or credentials.

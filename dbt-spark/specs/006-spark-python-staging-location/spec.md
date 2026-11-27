# Feature Specification: Spark Python Incremental Staging Location

**Feature Branch**: `006-spark-python-staging-location`

**Created**: 2026-11-27

**Status**: Draft

**Input**: [spec-design-spark-python-incremental-staging-location.md](../spec-design-spark-python-incremental-staging-location.md)

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Run Incremental Python Models Without Storage Path Collisions (Priority: P1)

As a data engineer, I want an existing Python incremental model to store newly computed data at a staging location that is distinct from the permanent model location so that repeated runs do not collide or interfere with the permanent target.

**Why this priority**: This directly prevents staging-table creation failures and protects the existing permanent model data during incremental runs.

**Independent Test**: Run an existing Python incremental model twice with a storage location configured and a submission method that uses a physical staging table. The second run must complete and leave both the permanent and staging behavior correct.

**Acceptance Scenarios**:

1. **Given** an existing Python incremental model with a configured storage location, **When** dbt runs the model with a submission method that creates a physical staging table, **Then** the staging table uses a location derived from the final staging relation name and differs from the permanent target location.
2. **Given** a successful physical-staging incremental run, **When** the incremental strategy completes, **Then** the staging table is removed and the permanent target remains available.

---

### User Story 2 - Preserve Permanent, SQL, View, and Lifecycle Behavior (Priority: P2)

As an adapter maintainer, I want the staging-location correction to remain limited to existing-target physical Python staging so that permanent Python writes, SQL behavior, temporary-view staging, new targets, and full-refresh runs retain their established behavior.

**Why this priority**: The change must solve the collision without introducing regressions across other model and staging paths.

**Independent Test**: Exercise permanent Python writes, SQL incremental runs, Python temporary-view runs, new-target runs, and full-refresh runs and compare their storage and lifecycle behavior with the established baseline.

**Acceptance Scenarios**:

1. **Given** a permanent Python model write, **When** dbt resolves its location, **Then** the location continues to use the permanent model alias.
2. **Given** a SQL incremental model or a Python model that stages through a temporary view, **When** it runs, **Then** its prior location and staging behavior remain unchanged.
3. **Given** a new Python target or a full-refresh run, **When** it writes the model, **Then** it does not use staging-specific location naming.

---

### User Story 3 - Follow Final and Batch-Specific Staging Names (Priority: P3)

As a data engineer using microbatches or a custom staging relation convention, I want the staging location to follow the final resolved staging relation name so that batch suffixes and supported relation customizations remain represented in the storage location.

**Why this priority**: Final relation names are the authoritative routing and naming contract, especially when hooks or batch processing modify the staging identifier.

**Independent Test**: Create staging relations for a default incremental run, a microbatch run, and a custom staging hook, then verify each location is derived from the final staging relation identifier.

**Acceptance Scenarios**:

1. **Given** a default incremental staging relation, **When** its location is resolved, **Then** the location includes the temporary staging suffix.
2. **Given** a microbatch staging relation with a batch-specific suffix, **When** its location is resolved, **Then** the location includes the complete final staging identifier.
3. **Given** a custom staging relation hook that changes the staging identifier, **When** a physical staging table is created, **Then** the location follows the resolved relation while retaining the hook's routing behavior.
4. **Given** the staging-relation hook returns the same identifier as the permanent target, **When** dbt resolves the physical staging relation, **Then** it fails before staging creation with a clear error rather than writing to the target location.

---

### Edge Cases

- **No configured storage location:** Existing location validation and behavior must remain unchanged.
- **Physical staging relation without a distinct identifier:** If the resolved staging identifier equals the permanent target identifier, fail before creating the staging relation with a clear error; never write staging data to the permanent target location.
- **Custom relation routing:** Location resolution must not bypass or reconstruct routing performed by the staging-relation hook.
- **Existing target with a location collision:** Repeated incremental runs must create and use a distinct staging location successfully.
- **Microbatch batches:** Every batch-specific staging identifier must remain distinct from the permanent target and other staging identifiers.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The system MUST derive a physical Python incremental staging-table location from the final staging relation identifier when a storage location root is configured.
- **FR-002**: The physical staging-table location MUST differ from the permanent Python model target location.
- **FR-003**: Permanent Python model locations MUST continue to be derived from the permanent model alias and configured storage root.
- **FR-004**: Physical Python incremental staging MUST continue to be cleaned up after the incremental strategy completes successfully.
- **FR-005**: The location behavior MUST apply consistently across supported incremental strategies that consume a physical staging table.
- **FR-006**: When no storage location root is configured, existing location validation and behavior MUST remain unchanged.
- **FR-007**: If a supported staging-relation hook changes the final staging identifier, location resolution MUST use that final identifier without changing the hook's routing behavior.
- **FR-008**: SQL incremental models and Python models that use temporary-view staging MUST retain their established location and staging behavior.
- **FR-009**: New-target and full-refresh Python writes MUST retain their established location behavior and must not receive staging-specific naming.
- **FR-010**: The change MUST be implemented only within the dbt-spark adapter unless a separately approved cross-package change is required.
- **FR-011**: If the resolved physical staging relation has the same identifier as the permanent target, the system MUST fail before staging creation with a clear error.

### Key Entities

- **Permanent Target Relation**: The persistent relation represented by the Python model; its location is derived from the model alias.
- **Staging Relation**: An internal relation used to hold newly computed incremental data; its final identifier may include temporary or batch-specific suffixes.
- **Storage Location Root**: The configured parent location used to derive permanent and staging table locations.
- **Incremental Strategy**: The process that applies staged data to the permanent target.
- **Staging-Relation Hook**: The existing customization point that receives the provisional staging relation and returns the final relation used for staging creation, strategy input, and cleanup.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: A repeated existing-target Python incremental run completes without a storage path collision in 100% of test executions using the supported physical-staging submission setup.
- **SC-002**: Permanent and physical staging locations differ for every tested default, microbatch, and custom staging identifier.
- **SC-003**: Permanent Python model locations remain based on the model alias in all permanent-write compatibility tests.
- **SC-004**: Physical staging cleanup leaves no staging relation after 100% of successful incremental test runs.
- **SC-005**: SQL incremental, Python temporary-view, new-target, and full-refresh compatibility tests preserve their established behavior.
- **SC-006**: Focused adapter unit and functional tests pass before the change is accepted.
- **SC-007**: Every test in which the staging resolver returns the target identifier fails before staging creation and leaves the permanent target unchanged.

## Assumptions

- The final staging relation identifier is the authoritative source for physical staging location naming.
- Supported physical staging submission methods and existing incremental cleanup behavior remain available.
- Microbatch identifiers may include a batch-specific suffix after the standard temporary suffix.
- Temporary-view submission methods do not require physical storage-location changes.
- Functional testing uses isolated, disposable storage and test credentials, never production locations or credentials.

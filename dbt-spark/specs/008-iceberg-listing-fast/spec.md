# Feature Specification: Iceberg Listing Fast Mode

**Feature Branch**: `[008-iceberg-listing-fast]`

**Created**: 2026-11-27

**Status**: Draft

**Input**: User description: "Create a specification for the existing dbt-spark iceberg_listing_fast behavior flag, based on dbt-spark/specs/spec-design-spark-flag-iceberg-listing-fast.md."

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Discover Iceberg relations efficiently (Priority: P1)

As a dbt user working with a Spark session connected to a confirmed Iceberg-only catalog, I want relation discovery to remain complete while avoiding unnecessary per-table work, so that schema discovery scales as my catalog grows.

**Why this priority**: This is the primary optimization and directly determines whether the feature provides faster, reliable catalog discovery.

**Independent Test**: With a local Spark session and a confirmed Iceberg-only catalog containing tables and persistent views, enable the fast listing behavior and verify that all persistent relations are returned once with correct names and types.

**Acceptance Scenarios**:

1. **Given** a local Spark session, Iceberg-only catalog, and both listing behaviors enabled, **When** dbt lists relations in a schema, **Then** every persistent table and persistent view is returned with its identifier and relation type.
2. **Given** a schema containing more than one hundred relations, **When** listing is requested, **Then** discovery completes successfully without a separate metadata lookup for each relation.
3. **Given** a persistent view that can also appear in table discovery output, **When** listing is requested, **Then** the view is returned once and is identified as a view.

---

### User Story 2 - Preserve existing listing behavior outside eligible catalogs (Priority: P1)

As a dbt maintainer, I want the optimization to apply only to confirmed Iceberg-only session catalogs, so that mixed-provider, custom, and remote catalogs keep their existing accurate discovery behavior.

**Why this priority**: Restricting the optimization prevents tables or views from being misclassified and preserves compatibility.

**Independent Test**: Exercise local, remote, mixed-provider, custom, and confirmed Iceberg-only catalogs and verify that only the last case uses fast discovery.

**Acceptance Scenarios**:

1. **Given** a catalog whose provider is mixed or unknown, **When** listing relations, **Then** dbt uses the established regular listing behavior.
2. **Given** a remote Spark connection or a custom catalog implementation, **When** listing relations, **Then** dbt does not infer that the catalog is Iceberg-only.
3. **Given** the fast behavior is disabled, **When** listing relations, **Then** dbt uses regular listing even for a confirmed Iceberg-only catalog.

---

### User Story 3 - Keep metadata and errors predictable (Priority: P2)

As a dbt user, I want column metadata to remain available on demand and listing failures to remain visible, so that disabling or falling back on discovery does not silently lose information.

**Why this priority**: Fast discovery must not trade complete metadata or actionable failures for speed.

**Independent Test**: Request relations and then columns for quoted identifiers and for schemas that do not exist, and verify metadata access and error behavior.

**Acceptance Scenarios**:

1. **Given** relation presentation metadata is empty, **When** column metadata is requested, **Then** dbt retrieves the actual columns through the existing metadata path.
2. **Given** a requested schema does not exist, **When** either namespace listing operation fails for that reason, **Then** dbt reports no relations for the schema.
3. **Given** listing fails because of permissions or unsupported view discovery, **When** the fast behavior is attempted, **Then** dbt reports the failure and does not silently substitute regular listing results.

---

### Edge Cases

- Temporary tables or views must not be returned as persistent relations.
- Persistent views must be classified as views, even if table discovery also reports them.
- Catalog configuration may change between discovery calls; the current catalog must be resolved for each detection when none is supplied.
- Repeated or concurrent discovery for the same Spark session and catalog must reuse one catalog classification result.
- Failed catalog detection must leave regular listing available and must allow a later retry.
- A confirmed catalog classification remains usable for the lifetime of the Spark session/catalog pair.
- Quoted identifiers and relation database/schema values must preserve the caller's relation identity and rendering policies.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The system MUST provide an Iceberg listing fast behavior setting that defaults to enabled.
- **FR-002**: The system MUST use fast listing only when fast listing and the existing V2 relation-listing behavior are both enabled.
- **FR-003**: The system MUST confirm Iceberg-only catalog status before fast listing is eligible.
- **FR-004**: The system MUST use catalog configuration when available and local Spark session state when the catalog configuration is absent.
- **FR-005**: The system MUST cache positive and negative catalog classification results for the same Spark session and catalog pair and serialize concurrent classification work for that pair.
- **FR-006**: The system MUST retain regular listing when catalog class information is unknown or classification fails, while allowing a later classification attempt.
- **FR-007**: The system MUST exclude temporary relations from fast-listing results.
- **FR-008**: The system MUST return persistent tables and persistent views as distinct relation types, with each persistent view returned only once.
- **FR-009**: The system MUST preserve the requested database/schema, identifier, quoting, and inclusion policies in returned relations.
- **FR-010**: The system MUST obtain column metadata only when requested and MUST not treat empty presentation metadata as proof that a relation has no columns.
- **FR-011**: The system MUST return an empty relation list for recognized missing-schema failures.
- **FR-012**: The system MUST propagate listing failures other than recognized missing-schema failures, including permission and unsupported view-discovery failures, without silently retrying through regular listing.
- **FR-013**: The system MUST NOT infer Iceberg-only status from model configuration or table format.
- **FR-014**: The system MUST NOT apply fast listing to mixed-provider, custom, or remote catalog connections.

### Key Entities *(include if feature involves data)*

- **Iceberg Listing Setting**: A behavior preference that enables or disables the optimization independently of the existing V2 listing preference.
- **Catalog Classification**: A cached determination that a Spark session/catalog pair is either confirmed Iceberg-only or not eligible.
- **Persistent Relation**: A table or view discovered in the requested namespace, distinguished from temporary relations and identified without repeated per-relation metadata lookup.
- **Relation Metadata**: Identifier, database/schema, relation type, and on-demand column or presentation details needed by dbt.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: At least 95 percent of relation-discovery checks in an Iceberg-only session catalog complete successfully with complete persistent table and view identities.
- **SC-002**: Discovery of a catalog containing 1,000 persistent relations requires no increase in relation-specific discovery operations as relation count increases.
- **SC-003**: Concurrent discovery requests for the same Spark session and catalog trigger a single catalog classification while each request receives usable listing results.
- **SC-004**: Mixed-provider, custom, remote, and disabled-optimization scenarios retain regular-listing results with no observable relation misclassification.
- **SC-005**: Users receive either complete relation metadata or a clear listing failure; no permissions or unsupported-view failure is converted into an empty successful result.
- **SC-006**: In live compatibility testing, persistent table and view identities match regular listing for database, schema, name, and relation type.

## Assumptions

- The existing V2 relation-listing behavior is independently configurable and remains the fallback gate.
- A catalog is eligible only when its catalog class is definitively Iceberg-only; no inference from model configuration is assumed.
- Spark session catalogs operate in a local session connection; remote connections are outside the optimization.
- Existing regular listing and on-demand column metadata mechanisms remain available as fallback and metadata paths.
- Missing-schema recognition is limited to errors that dbt can unambiguously identify as that condition.
- Live Spark Iceberg testing is optional and may require persistent-view support and an explicit test environment setting.
- Catalog classification may be cached for the lifetime of a session/catalog pair but is not guaranteed to detect later runtime class changes.

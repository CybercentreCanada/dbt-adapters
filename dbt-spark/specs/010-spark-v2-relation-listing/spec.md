# Feature Specification: Spark V2 Relation Listing

**Feature Branch**: `[010-spark-v2-relation-listing]`

**Created**: 2026-11-30

**Status**: Draft

**Input**: User description: "Create a specification for the existing dbt-spark use_v2_relation_listing behavior flag, based on dbt-spark/specs/spec-design-spark-flag-use-v2-relation-listing.md."

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Select reliable relation discovery (Priority: P1)

As a dbt user with a Spark catalog, I want dbt to use the preferred relation-discovery behavior consistently, so that schemas return complete and accurate table and view information across supported catalogs.

**Why this priority**: This is the primary behavior of the setting and determines whether relation discovery works for both modern and legacy Spark catalogs.

**Independent Test**: Configure the behavior setting with a listing catalog and verify that enabled and disabled configurations select their documented preferred discovery paths and return the same relation identities for supported catalogs.

**Acceptance Scenarios**:

1. **Given** table-only mode is inactive and V2 relation discovery is enabled, **When** dbt lists relations in a namespace, **Then** dbt prefers V2 discovery unless a separately enabled catalog optimization is eligible.
2. **Given** table-only mode is inactive and V2 relation discovery is disabled, **When** dbt lists relations in a namespace, **Then** dbt prefers V1 discovery and does not attempt fast-discovery eligibility detection in the top-level dispatcher.
3. **Given** V2 discovery is enabled and fast catalog discovery is eligible, **When** dbt lists relations, **Then** fast discovery is selected instead of regular V2 discovery.
4. **Given** table-only listing mode is active, **When** dbt lists relations, **Then** dbt uses the existing table-only describe path unless eligible fast discovery is enabled and V2 relation discovery is enabled.

---

### User Story 2 - Recover safely from unsupported discovery methods (Priority: P1)

As a dbt maintainer, I want unsupported discovery methods to fall back only when Spark reports a recognized compatibility condition, so that real operational failures remain visible.

**Why this priority**: Narrow fallback prevents permissions, malformed names, missing objects, and runtime failures from being disguised as successful empty results.

**Independent Test**: Supply recognized unsupported-operation responses and unrelated failures to mocked listing operations, then verify fallback direction and error propagation.

**Acceptance Scenarios**:

1. **Given** preferred V2 discovery reports a recognized unsupported-operation response, **When** listing is attempted, **Then** dbt attempts V1 discovery once and records a debug-level fallback.
2. **Given** preferred V1 discovery reports that V2 tables are unsupported by V1 discovery, **When** listing is attempted, **Then** dbt attempts regular V2 discovery.
3. **Given** a permission, malformed-name, or unrelated runtime failure occurs, **When** no recognized fallback condition matches, **Then** dbt propagates the failure.

---

### User Story 3 - Preserve namespace and relation identity (Priority: P1)

As a dbt user, I want missing objects and disappearing relations to be handled consistently while returned identities remain intact, so that discovery neither invents metadata nor loses unrelated relations.

**Why this priority**: Relation identity and error accuracy are essential for cache behavior, downstream operations, and user trust.

**Independent Test**: Exercise missing schemas, missing objects, disappearing relations, absent catalogs, and quoted identifiers, then compare returned identities and failures.

**Acceptance Scenarios**:

1. **Given** a recognized missing-schema or missing-object error occurs at a regular V1-first or V2-first wrapper boundary, **When** dbt lists relations, **Then** dbt returns an empty relation list; after a V1-to-V2 fallback, only a recognized missing-schema error is normalized at that fallback boundary.
2. **Given** a relation disappears while its metadata is being read, **When** listing continues, **Then** dbt omits that relation and preserves every other discovered relation.
3. **Given** an empty metadata result is returned for a relation row that exists, **When** dbt builds the relation, **Then** dbt reports an explicit failure instead of fabricating a relation.
4. **Given** a catalog is absent or an identifier contains quoted punctuation, **When** dbt builds and returns relations, **Then** database, schema, name, and quoting are preserved, and inclusion policies are preserved except that the returned identifier is included.
5. **Given** fast discovery encounters a recognized missing-schema error, **When** dbt lists relations, **Then** dbt returns an empty list; a missing-table/view error at that boundary propagates.

---

### Edge Cases

- Fast discovery must not be attempted when V2 relation discovery is disabled.
- Outside table-only mode, regular V2 discovery must be used when fast catalog discovery is disabled or catalog eligibility is unknown.
- In table-only mode, when eligible fast discovery is not selected, the existing table-only describe path returns only tables.
- At the table-only describe path's outer boundary, listing errors propagate; recognized missing relations during individual metadata retrieval are omitted.
- V1 discovery must remain available as fallback for modern V2 catalogs.
- V2 discovery must remain available as fallback for V1 discovery after the specific V2-table incompatibility response.
- A missing relation encountered during metadata retrieval must not invalidate successful discovery of sibling relations.
- An empty metadata result must not be interpreted as an empty relation or as evidence that a relation is missing.
- Catalog absence must not cause a catalog name to be rendered as a literal `"None"` value.
- Quoted punctuation and backticks must retain the caller's identifier and quoting policy; returned relations include their identifier.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The system MUST provide a V2 relation-listing behavior setting that defaults to enabled.
- **FR-002**: When V2 relation listing is enabled, fast catalog discovery MUST take precedence over regular V2 discovery only when fast discovery is enabled and the catalog is eligible.
- **FR-003**: Outside table-only mode, when V2 relation listing is enabled and fast discovery is unavailable or ineligible, the system MUST use regular V2 discovery.
- **FR-004**: When V2 relation listing is disabled outside table-only listing mode, the system MUST prefer V1 discovery and MUST bypass fast-catalog eligibility detection.
- **FR-005**: Regular V2 discovery MUST fall back to V1 discovery only for an unsupported-operation response recognized by the established compatibility conditions.
- **FR-006**: V1 discovery MUST fall back to regular V2 discovery only for the established V2-table incompatibility response.
- **FR-007**: A recognized fallback MUST be attempted once; a V2-to-V1 fallback MUST record fallback activity at debug level.
- **FR-008**: A permission, invalid-identifier, or unrelated runtime failure MUST propagate unless it exactly matches an established fallback or missing-object condition.
- **FR-009**: At regular V1-first and V2-first wrapper boundaries, recognized missing-schema and missing-table/view failures MUST return an empty list. At the V1-to-V2 fallback boundary and the fast-listing boundary, only recognized missing-schema failures MUST return an empty list; other failures propagate, subject to per-relation missing-object handling.
- **FR-010**: A relation that disappears while metadata is being read MUST be omitted without discarding other successfully discovered relations.
- **FR-011**: An empty metadata result for an existing discovered relation MUST cause an explicit failure.
- **FR-012**: Returned relations MUST preserve database/schema identity and the caller's quote and inclusion policies, except that identifier inclusion MUST be enabled.
- **FR-013**: Relation metadata rendering MUST not substitute an absent catalog name with a literal `"None"` value.
- **FR-014**: V1 and V2 discovery MUST remain listing mechanisms and MUST NOT change table-format version selection.

### Key Entities *(include if feature involves data)*

- **Relation-listing Behavior Setting**: A user-configurable preference that controls whether V2 or V1 relation discovery is preferred.
- **Fast Discovery Eligibility**: A catalog-specific condition that permits catalog-optimized discovery instead of regular V2 discovery.
- **Listing Result**: A set of relations for a namespace, including database/schema, identifier, relation type, and provider information.
- **Listing Failure**: A compatibility, missing-object, permission, invalid-name, or runtime outcome that determines fallback, empty-result, or propagation behavior.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: In test coverage of all setting and eligibility combinations, 100 percent select exactly one documented preferred discovery path.
- **SC-002**: Unsupported regular V2 discovery produces one V1 fallback attempt and one debug-level fallback record.
- **SC-003**: The specific V1 incompatibility response produces one regular V2 attempt; unrelated failures produce zero fallback attempts.
- **SC-004**: In 100 percent of covered boundary tests, recognized missing-schema and missing-table/view cases produce the path-specific result specified in FR-009.
- **SC-005**: When one relation disappears during metadata retrieval, every sibling relation is still returned in the same listing result.
- **SC-006**: Permission, malformed-name, and unrelated runtime failures are propagated in 100 percent of covered tests unless they match an established fallback or missing-object condition.
- **SC-007**: Live compatibility checks preserve database, schema, name, relation type, quoting, and inclusion behavior across absent-catalog and quoted-name scenarios.

## Assumptions

- The setting defaults to enabled unless an existing project or adapter configuration explicitly disables it.
- Fast catalog discovery is a separate optimization and remains subordinate to the V2 relation-listing setting.
- Recognized fallback conditions are limited to established compatibility response text and are not inferred from arbitrary exception types.
- Missing-object and missing-schema handling applies only to responses dbt can unambiguously recognize.
- Existing relation type, provider, quoting, and inclusion behavior remain the source of returned metadata.
- Live Spark or catalog testing may vary by engine, but recognized error conditions and returned identities remain contractually consistent.

## Verified Premises

- **VP-001**: The adapter registers `use_v2_relation_listing` with a default of enabled and dispatches V2-first, V1-first, or eligible fast catalog listing according to the behavior setting. Source: `src/dbt/adapters/spark/impl.py:95-114`, `src/dbt/adapters/spark/impl.py:559-598`.
- **VP-002**: Table-only listing mode uses the existing describe-based table listing path when eligible fast listing is unavailable, with test coverage confirming that disabling V2 listing does not enable fast listing. Source: `tests/unit/test_adapter.py:59-80`.

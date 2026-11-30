# Phase 0 Research: Spark V2 Relation Listing

## Decision: Preserve the existing flag and dispatch contract

**Decision**: Continue registering `use_v2_relation_listing` with a default of `true`. Dispatch fast eligible Iceberg listing before regular V2, regular V2 before V1 according to the flag, and V1-first when the flag is false.

**Rationale**: The behavior is already implemented and directly covered by unit tests. This feature specification defines the contract rather than a new product mechanism.

**Alternatives considered**:
- Replace the preference with engine auto-detection: rejected because this would remove explicit compatibility control and can infer behavior without a stable catalog signal.
- Make V1 and V2 absolute modes: rejected because established fallback behavior must remain available.

## Decision: Keep fallback recognition narrow

**Decision**: Regular V2 fallback applies only when a DbtRuntimeError message contains `"not supported"` case-insensitively or `"UNSUPPORTED_"` case-sensitively. V1 fallback applies when the message contains `"SHOW TABLE EXTENDED is not supported for v2 tables"` case-sensitively. Missing-object normalization remains path-specific as described in [the contract](./contracts/relation-listing-contract.md).

**Rationale**: Broad exception matching can turn permission or runtime failures into success or a misleading fallback.

**Alternatives considered**:
- Fall back on every runtime error: rejected because it hides operational failures.
- Fall back only on exception classes: rejected because engine diagnostics vary but the established messages identify the compatibility conditions.

## Decision: Preserve relation identity and metadata invariants

**Decision**: Build returned relations with the requested database/schema and quote policy, the requested include policy with identifier inclusion enabled, relation type/provider metadata, and explicit failures for empty DESCRIBE metadata.

**Rationale**: Existing relation rendering and catalog correctness requirements prohibit fabricated metadata and interpolation of a missing catalog as `"None"`.

**Alternatives considered**:
- Return an empty relation for empty DESCRIBE output: rejected because it fabricates metadata.
- Drop all results after one disappeared relation: rejected because surviving relations remain valid.

## Decision: Validate with focused unit tests and opt-in local Spark tests

**Decision**: Use dispatch, fallback, missing-object, disappearing-relation, empty-DESCRIBE, and quoting unit tests. Use the existing local Spark Iceberg functional suite only when explicitly enabled.

**Rationale**: Mock tests cover exact outcomes deterministically; live tests verify catalog-specific identities but require a local Spark environment.

**Alternatives considered**:
- Add a numeric performance test: rejected because regular V2 intentionally performs per-relation metadata lookup and the specification gives no numeric target.
- Expand remote integration coverage: rejected because the contract does not certify every remote Spark engine.

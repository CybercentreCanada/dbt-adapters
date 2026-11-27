# Phase 0: Research

## Decision: Preserve the existing shared partition parser

**Rationale:** The adapter already uses `PartitionProcessor` and
`relation_configs/partitions.py` for model and database partition normalization.
Reuse avoids divergent quoted-identifier and transform semantics.

**Alternatives considered:** Introduce a second SQL parser or normalize strings
with text-only rules. Rejected because both would lose quoted punctuation,
escaped backticks, transform arguments, and Spark identifier semantics.

## Decision: Keep metadata reads behind the behavior and format gates

**Rationale:** The method returns before metadata or normalization when
`check_partition_sync` is false or `file_format` is not exactly `"iceberg"`.
This fulfills opt-in behavior and the zero-read requirement.

**Alternatives considered:** Catalog-provider lookup or format fallback.
Rejected because the contract is based on the supplied format and explicitly
excludes default-format inference.

## Decision: Preserve incremental once-per-target metadata guarding

**Rationale:** Incremental materialization already invokes the check through
the existing `sync_metadata` branch and uses `claim_metadata_sync` for
microbatches. The check is not added to newly created or replaced targets.

**Alternatives considered:** Unconditional incremental checks or per-microbatch
checks. Rejected because they would duplicate metadata reads and inspect targets
outside the existing update branch.

## Decision: Pass raw format values to the streaming check

**Rationale:** The streaming macro should supply `config.get('file_format')`
without replacing null or omitted values with `"iceberg"`. Otherwise the
behavior method cannot distinguish an explicitly configured Iceberg format
from an assumed default.

**Alternatives considered:** Keep local streaming default inference and add a
separate call-site flag. Rejected as unnecessary complexity and inconsistent
with the supplied-format contract.

## Decision: Keep drift handling observational

**Rationale:** Drift warns or raises only; no macro or Python method evolves or
repairs partitioning.

**Alternatives considered:** Automatic partition evolution or table recreation.
Rejected by scope and because those operations change storage semantics.

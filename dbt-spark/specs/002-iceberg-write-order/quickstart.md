# Quickstart: Iceberg Write Order Validation

## Prerequisites

Run commands from the `dbt-spark` package directory.

The write-order live environment requires:

- Spark 4.1.4
- Iceberg Spark runtime 1.12.0 for Scala 2.13
- Java 17
- Python 3.12
- A writable local Iceberg Hadoop catalog
- Preconfigured Iceberg Spark SQL extensions
- No credential-bearing configuration committed to the repository

Optional:

```shell
export DBT_ICEBERG_JAR=/absolute/path/to/iceberg-spark-runtime.jar
```

## Unit and Parse Tests

For fast validation:

```shell
cd dbt-spark
hatch run write-order-tests:unit-tests
```

This covers parser normalization, invalid values, duplicate identifiers, runtime compatibility, metadata capture, and SQL/Python parse behavior.

## Live Certification Tests

Install the package in the detached write-order Hatch environment, then run:

```shell
cd dbt-spark
hatch run write-order-tests:pip install -e .
hatch run write-order-tests:test
```

The live group runs formats v2 and v3 and SQL/Python table and incremental scenarios. A skipped live test is not certification evidence.

## Minimum Validation Matrix

Verify:

1. New ordered table creation with the order established before data insertion.
2. New unordered table creation from omission and `[]`.
3. Repeat-run equivalence without an ALTER.
4. Existing-target direction, null-placement, or column-sequence changes.
5. Clearing an existing policy by omission and `[]`.
6. Full refresh and table replacement success and failure.
7. Incremental append, merge, and overwrite strategies.
8. Multiple microbatches for one target.
9. SQL and Python models.
10. Quoted and nested identifiers.
11. Invalid inputs and unsupported runtime/surface combinations.
12. Unknown, incomplete, redacted, and malformed metadata.
13. Replacement success with post-replacement synchronization failure.
14. Cleanup success and cleanup ownership mismatch.

## Verification

Use authoritative Iceberg metadata and operation sequencing as evidence. Do not use `SELECT` output order as a proxy for write policy.

For each ordered run, verify:

- The policy metadata matches the normalized desired policy.
- Initial and incremental write evidence follows the lifecycle contract.
- No redundant ALTER occurs for equivalent policies.
- Replacement or full-refresh policy is synchronized after the initial replacement write.
- Staging relations do not inherit target policy.

Before delivery, run:

```shell
hatch run code-quality
```

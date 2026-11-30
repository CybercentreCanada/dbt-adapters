# Quickstart: Validate Spark V2 Relation Listing

## Prerequisites

Run the following once from the repository root:

```bash
cd dbt-spark
hatch run setup
```

Run each command block below from the repository root. Use a normal Hatch environment for mocked unit tests. Live Spark Iceberg tests require the local-Spark setup documented in `hatch.toml`.

## Focused Unit Validation

Run dispatch, fallback, missing-object, and relation rendering coverage:

```bash
cd dbt-spark
hatch run unit-tests -- tests/unit/test_adapter.py tests/unit/test_session_correctness.py -n 0
```

## Local Spark Iceberg Validation

The local Spark Iceberg unit suite can verify session behavior and relation identities:

```bash
cd dbt-spark
hatch run local-spark-iceberg:unit-tests
```

Opt-in functional comparison requires the environment enabled in `hatch.toml`:

```bash
cd dbt-spark
hatch run local-spark-iceberg:functional-tests
```

## Code Quality

```bash
cd dbt-spark
hatch run code-quality
```

## Expected Outcomes

- V2 enabled: eligible fast listing is selected ahead of regular V2.
- Outside table-only mode, V2 enabled selects regular V2 for disabled or ineligible fast listing.
- Outside table-only mode, V2 disabled selects V1 and bypasses eligibility detection in the top-level dispatcher.
- In table-only mode, eligible fast listing requires both flags; otherwise the table-only describe path is used.
- Recognized V2 unsupported errors attempt V1 once and log debug fallback.
- The exact V1 unsupported-v2-tables error attempts regular V2 once.
- Permission, invalid-name, and unrelated runtime errors propagate.
- Missing-schema and missing-table/view errors follow the path-specific rules in [the contract](./contracts/relation-listing-contract.md).
- A disappeared relation is omitted while sibling relations remain.
- Empty DESCRIBE metadata raises an explicit error.
- Absence of a catalog and quoted identifiers preserve relation rendering policies.
- Live validation must exercise absent-catalog and quoted-name scenarios, including quote and include policies; if the available catalog cannot support a scenario, report it as unverified rather than passed.

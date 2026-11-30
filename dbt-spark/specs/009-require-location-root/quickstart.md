# Quickstart: Require Explicit Spark Storage Locations Validation

## Prerequisites

- Work from the `dbt-spark` module.
- Use the existing Hatch environment and adapter test dependencies.
- Do not use production credentials or storage locations.

## 1. Focused unit and caller matrix

```bash
hatch run unit-tests -- tests/unit/test_macros.py tests/unit/test_streaming_materialization.py tests/unit/test_write_order_parse.py -v
```

Expected outcomes:

- SQL and Python helpers fail with the model alias and both corrective options when the root is missing or null and enforcement is enabled.
- Both helpers omit location output when enforcement is disabled and the root is missing or null; configured roots remain authoritative under either flag value.
- Permanent locations use the model alias, while Python staging and write-order locations use the final relation identifier.
- Iceberg uses the table-property location output and non-Iceberg formats retain the writer-option output.
- Empty roots and trailing slashes retain direct-concatenation behavior.
- Table, seed, write-order, streaming, and model/seed project-config callers retain their shared-helper and inheritance behavior.

## 2. Local physical-staging integration

```bash
hatch run local-spark-iceberg:python -m pytest tests/functional/adapter/test_python_incremental_staging_location.py --profile local_spark_iceberg -n 0 -k test_existing_target_staging_preserves_locations_and_merges -v
```

The local Iceberg REST catalog must be available at `127.0.0.1:8181`.

Expected outcomes:

- Permanent Python locations remain alias-based.
- Physical Python staging locations follow the final staging relation identifier.
- Repeated incremental runs do not collide with the permanent location.
- Successful runs remove physical staging relations.
- Local catalog-managed fixtures continue to work by explicitly disabling `require_location_root`.

## 3. Quality gate

```bash
hatch run code-quality
```

Formatting, linting, and type checks must pass with no unrelated source changes.

See [data-model.md](./data-model.md) and [contracts/location-contract.md](./contracts/location-contract.md) for the detailed model and observable contract.

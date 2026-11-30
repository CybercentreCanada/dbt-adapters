# Location Configuration Contract

## Project Configuration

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

- `require_location_root` is optional and defaults to `true`.
- `location_root` is a model or seed resource config. It may be set directly on a resource or inherited from an applicable project subtree under `models:` or `seeds:` in `dbt_project.yml`.
- More-specific applicable model or seed configuration overrides an inherited project value according to dbt's normal config resolution; the adapter does not implement a separate precedence system.
- A supplied root remains effective when `require_location_root` is `false`.

## SQL Location Helper

**Input**: Permanent model alias, `location_root`, and `require_location_root`.

| Root state | Flag | Observable output |
| --- | --- | --- |
| Supplied string | Either | `location '<root>/<alias>'` |
| Missing or null | `true` | Compilation error |
| Missing or null | `false` | No location clause |

The error identifies the model alias and tells the user to configure `location_root` or disable `require_location_root`.

## Python Location Helper

**Input**: Permanent model alias, optional target relation or qualified relation name, `location_root`, `require_location_root`, and file format.

**Identifier rule**: Without a target relation, use the permanent model alias. With a target relation, use the final target identifier for derivation.

**Configured-root output**:

```python
target_location = "<root>/<identifier>"
```

- Iceberg: assign `writer.tableProperty("location", target_location)`.
- Other formats: assign `writer.option("location", target_location)`.

**Missing-root output**:

- Flag enabled: same actionable compilation failure as the SQL helper, naming the permanent model alias.
- Flag disabled: emit no target-location or writer assignment.

## Boundary Guarantees

The contract excludes global parse-time validation, blank-root or URI validation, slash normalization, storage probing, permission checks, authorization, directory creation, existing-table relocation, and data migration.

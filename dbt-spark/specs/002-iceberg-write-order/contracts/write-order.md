# Contract: dbt-Spark `write_order`

This is an internal adapter configuration contract, not a hosted API.

## Model Configuration

```python
write_order = [
    "customer_id",
    "`customer,id` DESC",
    "`a``b`.total ASC NULLS LAST",
]
```

Accepted forms:

| Configuration | Meaning |
|---|---|
| omitted | Desired unordered policy on supported targets |
| `[]` | Explicit desired unordered policy |
| nonempty list of strings | Desired ordered policy in list sequence |
| any other shape | Model-specific configuration error |

The public contract applies to SQL and Python models.

## Adapter Operations

Macro-accessible adapter operations must preserve these outcomes:

| Operation | Required outcome |
|---|---|
| validate configuration | Returns normalized desired order or raises before target mutation |
| enable feature | Enables only for supported Iceberg batch table/incremental surfaces |
| capture relation metadata | Stores ordered, unordered, or unknown state |
| synchronize relation | Emits no DDL for equivalent policy; emits ordered or unordered DDL when required |
| preflight schema | Validates ordering against an owned empty probe |
| materialize | Executes new-target or replacement lifecycle with ownership-safe cleanup |

## Executable SQL Contract

Ordered policy:

```sql
ALTER TABLE <target> WRITE ORDERED BY <explicitly rendered terms>
```

Clear policy:

```sql
ALTER TABLE <target> WRITE UNORDERED
```

Identifier terms must be validated and safely quoted. Unchecked configuration and DESCRIBE presentation text must not be spliced directly into executable SQL.

## Failure Contract

- Invalid input fails before target mutation.
- Unsupported explicit configuration fails actionably.
- Unknown metadata fails before target DML.
- New-target failure cleans only the operation-owned target.
- Replacement failure preserves the previous target.
- Post-replacement synchronization failure leaves the replacement in place and reports replacement success separately.
- Cleanup ownership must be verified through operation-owned metadata.

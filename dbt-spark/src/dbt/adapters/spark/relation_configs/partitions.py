"""Partition config for Spark Iceberg tables.

Compares model partition_by config against the existing table partition spec
obtained from SHOW CREATE TABLE output.
"""

import re
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple, TYPE_CHECKING
from collections.abc import Mapping, Sequence

import sqlglot
from sqlglot import exp
from sqlglot.dialects.spark import Spark
from sqlglot.tokens import TokenType

from dbt_common.exceptions import DbtRuntimeError
from dbt.adapters.spark.relation_configs.write_order import quote_identifier

if TYPE_CHECKING:
    import agate


class _SparkPartitionDialect(Spark):
    class Parser(Spark.Parser):
        # Spark emits OPTIONS in table DDL; SQLGlot's Spark property parser omits it.
        PROPERTY_PARSERS = {
            **Spark.Parser.PROPERTY_PARSERS,
            "OPTIONS": lambda self: self._parse_wrapped_properties(),
        }


@dataclass(frozen=True)
class PartitionExpression:
    transform: str
    column_parts: Tuple[str, ...]
    width: Optional[int] = None

    @property
    def column_sql(self) -> str:
        return ".".join(quote_identifier(part) for part in self.column_parts)

    @property
    def writer_column_sql(self) -> str:
        # DataFrameWriterV2 reparses UnresolvedAttribute.name for partition transforms.
        # That name quotes dotted components, but leaves other punctuation unescaped.
        # Encode each component for both parsing boundaries. SQL statements use
        # column_sql directly; this encoding is only for DataFrameWriterV2.
        return ".".join(
            quote_identifier(part.replace("`", "``") if "." in part else quote_identifier(part))
            for part in self.column_parts
        )

    def normalized(self, case_sensitive: bool) -> str:
        parts = (
            self.column_parts
            if case_sensitive
            else tuple(part.lower() for part in self.column_parts)
        )
        column = ".".join(
            part if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", part) else quote_identifier(part)
            for part in parts
        )
        if self.transform == "identity":
            return column
        if self.width is not None:
            return f"{self.transform}({self.width}, {column})"
        return f"{self.transform}({column})"

    def descriptor(self) -> Dict[str, Any]:
        return {
            "transform": self.transform,
            "column_parts": list(self.column_parts),
            "column_sql": self.column_sql,
            "writer_column_sql": self.writer_column_sql,
            "width": self.width,
        }


def _column_parts(expression: exp.Expression) -> Tuple[str, ...]:
    if isinstance(expression, exp.Identifier) and expression.name:
        return (expression.name,)
    if isinstance(expression, exp.Column):
        return tuple(part for component in expression.parts for part in _column_parts(component))
    if isinstance(expression, exp.Dot):
        return _column_parts(expression.this) + _column_parts(expression.expression)
    raise DbtRuntimeError(f"Invalid partition column reference: {expression}")


def _partition_expression(expression: exp.Expression) -> PartitionExpression:
    if isinstance(expression, (exp.Identifier, exp.Column, exp.Dot)):
        return PartitionExpression("identity", _column_parts(expression))
    if isinstance(expression, (exp.PartitionedByBucket, exp.PartitionByTruncate)):
        width = expression.expression
        if (
            not isinstance(width, exp.Literal)
            or width.is_string
            or not re.fullmatch(r"[1-9][0-9]*", width.this)
        ):
            raise DbtRuntimeError("Invalid partition transform width; expected a positive integer")
        name = "bucket" if isinstance(expression, exp.PartitionedByBucket) else "truncate"
        return PartitionExpression(name, _column_parts(expression.this), int(width.this))
    if isinstance(expression, exp.Anonymous):
        name = expression.name.lower()
        if name in ("years", "months", "days", "hours") and len(expression.expressions) == 1:
            return PartitionExpression(name, _column_parts(expression.expressions[0]))
    raise DbtRuntimeError(
        f"Invalid or unsupported partition expression: {expression}; supported transforms are years, months, days, hours, bucket, and truncate"
    )


def _parse_partition_expressions(show_create_output: str) -> List[PartitionExpression]:
    try:
        statements = sqlglot.parse(show_create_output, read=_SparkPartitionDialect)
        if len(statements) != 1 or not isinstance(statements[0], exp.Create):
            raise DbtRuntimeError("Invalid partition metadata; expected CREATE TABLE DDL")
        ddl = statements[0]
        if ddl.kind != "TABLE":
            raise DbtRuntimeError("Invalid partition metadata; expected CREATE TABLE DDL")
        clauses = list(ddl.find_all(exp.PartitionedByProperty))
        if not clauses:
            return []
        if len(clauses) != 1 or not clauses[0].this.expressions:
            raise DbtRuntimeError("Invalid partition metadata; expected non-empty PARTITIONED BY")
        tokens = sqlglot.Dialect.get_or_raise("spark").tokenize(show_create_output)
        if any(
            left.token_type == TokenType.COMMA and right.token_type == TokenType.R_PAREN
            for left, right in zip(tokens, tokens[1:])
        ):
            raise DbtRuntimeError("Invalid partition metadata; trailing comma")
        return [_partition_expression(expression) for expression in clauses[0].this.expressions]
    except sqlglot.errors.SqlglotError as exc:
        raise DbtRuntimeError(f"Unable to parse partition metadata: {exc}") from exc


def _parse_partition_spec(show_create_output: str, *, case_sensitive: bool = False) -> List[str]:
    return [
        expression.normalized(case_sensitive)
        for expression in _parse_partition_expressions(show_create_output)
    ]


def parse_partition_by(partition_by: Optional[object]) -> List[PartitionExpression]:
    if partition_by is None:
        return []
    values = [partition_by] if isinstance(partition_by, str) else partition_by
    if not isinstance(values, Sequence) or isinstance(values, (str, bytes, Mapping)):
        raise DbtRuntimeError("Invalid partition_by config; expected a string or list of strings")
    result = []
    for value in values:
        if not isinstance(value, str) or not value.strip():
            raise DbtRuntimeError("Invalid partition_by config; expected non-empty expressions")
        try:
            parsed = _parse_partition_expressions(
                f"CREATE TABLE __dbt_partition_check USING iceberg PARTITIONED BY (\n{value}\n)"
            )
        except DbtRuntimeError as exc:
            raise DbtRuntimeError(f"Invalid partition expression {value!r}: {exc}") from exc
        if len(parsed) != 1:
            raise DbtRuntimeError("Invalid partition_by config; expected one expression per entry")
        result.extend(parsed)
    return result


def validated_partition_spec(
    partition_by: Optional[object], file_format: str, writer: str, require_partition: bool
) -> List[PartitionExpression]:
    parsed = parse_partition_by(partition_by)
    if not parsed and require_partition:
        raise DbtRuntimeError(
            "dbt-spark 'microbatch' incremental strategy requires a non-empty partition_by config"
        )
    for expression in parsed:
        if expression.transform != "identity" and file_format.lower() != "iceberg":
            raise DbtRuntimeError(
                f"Partition transforms are supported only with file_format='iceberg'; got '{file_format}'"
            )
        if expression.transform == "truncate" and writer != "sql":
            raise DbtRuntimeError(
                f"The 'truncate' partition transform is not supported by the {writer} writer; Spark DataFrameWriterV2 supports only years, months, days, hours, and bucket transforms"
            )
    return parsed


def _normalize_model_partitions(
    partition_by: Optional[object], *, case_sensitive: bool = False
) -> List[str]:
    return [
        expression.normalized(case_sensitive) for expression in parse_partition_by(partition_by)
    ]


@dataclass(frozen=True)
class PartitionConfig:
    """Represents the partition spec of a table."""

    partition_columns: List[str] = field(default_factory=list)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, PartitionConfig):
            return NotImplemented
        return self.partition_columns == other.partition_columns

    def __hash__(self) -> int:
        return hash(tuple(self.partition_columns))


class PartitionProcessor:
    """Builds PartitionConfig from model config or SHOW CREATE TABLE output,
    and compares them to detect drift."""

    @classmethod
    def from_show_create_table(
        cls, results: "agate.Table", *, case_sensitive: bool = False
    ) -> PartitionConfig:
        """Parse SHOW CREATE TABLE output into a PartitionConfig.

        Args:
            results: agate.Table with the SHOW CREATE TABLE output (single row, single column).
        """
        if results is None or len(results.rows) != 1 or len(results.rows[0]) != 1:
            raise DbtRuntimeError(
                "Invalid partition metadata; expected one SHOW CREATE TABLE row and column"
            )

        # SHOW CREATE TABLE returns a single row with the full DDL
        ddl = results.rows[0][0]
        if not isinstance(ddl, str) or not ddl.strip():
            raise DbtRuntimeError("Invalid partition metadata; expected CREATE TABLE DDL")
        partitions = _parse_partition_spec(ddl, case_sensitive=case_sensitive)
        return PartitionConfig(partition_columns=partitions)

    @classmethod
    def from_model_config(
        cls, partition_by: Optional[object], *, case_sensitive: bool = False
    ) -> PartitionConfig:
        """Build config from the model's partition_by value.

        Args:
            partition_by: The raw partition_by config (str, list, or None).
        """
        return PartitionConfig(
            partition_columns=_normalize_model_partitions(
                partition_by, case_sensitive=case_sensitive
            )
        )

    @classmethod
    def is_out_of_sync(cls, desired: PartitionConfig, existing: PartitionConfig) -> bool:
        """Check if partitions are out of sync (order-sensitive comparison)."""
        return desired != existing

    @classmethod
    def describe_diff(cls, desired: PartitionConfig, existing: PartitionConfig) -> str:
        """Return a human-readable description of the partition difference."""
        return (
            f"Model partition_by config: {desired.partition_columns}\n"
            f"Existing table partitions: {existing.partition_columns}"
        )

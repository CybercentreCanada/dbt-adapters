import ast
import json
import textwrap
from unittest.mock import Mock

import pytest

from dbt.adapters.spark import SparkAdapter
from dbt_common.exceptions import CompilationError
from tests.unit.quote_rendering import macro_module


@pytest.mark.parametrize(
    "expression, expected",
    [
        ("`a``b`", "```a````b```"),
        ("`a.b`", "`a.b`"),
        ("a.b", "```a```.```b```"),
        ("days(`a,b`)", ("days", "```a,b```")),
        ("bucket(4, `a``b`)", ("bucket", 4, "```a````b```")),
    ],
)
def test_python_partition_reference_is_not_stripped(expression, expected):
    adapter = object.__new__(SparkAdapter)
    code = macro_module(
        "materializations/table.sql", {"partition_by": [expression]}, adapter=adapter
    ).python__partitionedBy_clause()
    writer = Mock()
    namespace = {
        "json": json,
        "writer": writer,
        "days": lambda value: ("days", value),
        "bucket": lambda width, value: ("bucket", width, value),
    }
    exec(compile(textwrap.dedent(code), "<partition>", "exec"), namespace)
    writer.partitionedBy.assert_called_once_with(expected)


@pytest.mark.parametrize(
    "expression", ["`unterminated", "bucket(0, id)", "days(a,b)", "id, other", "truncate(4, id)"]
)
def test_invalid_python_partition_fails_without_a_connection(monkeypatch, expression):
    adapter = object.__new__(SparkAdapter)
    monkeypatch.setattr(
        adapter, "execute", Mock(side_effect=AssertionError("No database access allowed"))
    )
    with pytest.raises(CompilationError, match="partition"):
        adapter.validate_partition_by([expression], "iceberg", "python", False, "table")
    adapter.execute.assert_not_called()

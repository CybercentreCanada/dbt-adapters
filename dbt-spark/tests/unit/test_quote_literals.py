import pytest

from dbt.adapters.spark.relation_configs.write_order import sql_string
from tests.unit.quote_cases import TEXT_VALUES
from tests.unit.quote_rendering import utility_macros, macro_module


@pytest.mark.parametrize("value", TEXT_VALUES)
def test_sql_fragment_and_full_literal_have_the_same_content(value):
    fragment = utility_macros()["spark__escape_single_quotes"](value)
    assert "'" + fragment + "'" == sql_string(value)


def test_set_and_unset_escape_property_keys():
    key, value = "owner's\\key", "backslash\\'quote"
    module = macro_module("relations/tblproperties.sql", {"file_format": "iceberg"})
    assert sql_string(key) in module.spark__apply_tblproperties("target", {key: value})
    assert sql_string(value) in module.spark__apply_tblproperties("target", {key: value})
    assert sql_string(key) in module.spark__unset_tblproperties("target", [key])

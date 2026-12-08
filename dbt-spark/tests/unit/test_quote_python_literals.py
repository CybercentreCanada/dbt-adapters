import pytest

from tests.unit.quote_cases import TEXT_VALUES
from tests.unit.quote_rendering import utility_macros, evaluate_expression


@pytest.mark.parametrize("value", TEXT_VALUES + [1, True, None])
def test_generated_python_string_preserves_exact_text(value):
    expression = utility_macros()["spark__python_string_literal"](value)
    assert evaluate_expression(expression) == str(value)


def test_astral_unicode_requires_json_roundtrip():
    import ast
    from jinja2 import Environment

    value = "café😀"
    direct_json = Environment().from_string("{{ value | tojson }}").render(value=value)
    assert ast.literal_eval(direct_json) != value
    assert evaluate_expression(utility_macros()["spark__python_string_literal"](value)) == value

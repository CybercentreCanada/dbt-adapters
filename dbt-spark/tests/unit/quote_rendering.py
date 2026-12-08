"""Use actual utility macros and observe generated Python arguments."""

import json
from pathlib import Path
from jinja2 import Environment

MACROS = Path(__file__).resolve().parents[2] / "src/dbt/include/spark/macros"


def utility_macros():
    env = Environment(extensions=["jinja2.ext.do"])
    context = {}
    for path in sorted((MACROS / "utils").glob("*.sql")):
        if path.name not in ("escape_single_quotes.sql", "python_string_literal.sql"):
            continue
        module = env.from_string(path.read_text()).make_module(context)
        context.update(
            {name: getattr(module, name) for name in dir(module) if name.startswith("spark__")}
        )
    return context


def evaluate_expression(expression):
    return eval(compile(expression, "<generated string>", "eval"), {"json": json})


class RecordingWriter:
    def __init__(self):
        self.calls = []

    def tableProperty(self, key, value):
        self.calls.append((key, value))
        return self

    option = tableProperty


def macro_module(relative_path, config=None, **extra):
    from types import SimpleNamespace

    from dbt.adapters.spark import SparkAdapter

    config = config or {}
    context = utility_macros()
    context.update(
        {
            "config": SimpleNamespace(
                get=lambda key, default=None, **kwargs: config.get(key, default)
            ),
            "validation": SimpleNamespace(any=lambda *args: None),
            "model": {"alias": "sample", "description": config.get("description", "")},
            "adapter": SimpleNamespace(
                behavior=SimpleNamespace(require_location_root=False),
                relation_identifier=object.__new__(SparkAdapter).relation_identifier,
                quote=lambda name: "`" + name.replace("`", "``") + "`",
            ),
            "spark__filtered_tblproperties": lambda properties: properties,
            "return": lambda value: value,
            "log": lambda *args, **kwargs: "",
            "statement": lambda *args, caller, **kwargs: caller(),
        }
    )
    context.update(extra)
    source = (MACROS / relative_path).read_text()
    import re

    # dbt returns mappings from this macro; plain Jinja renders them as text.
    source = re.sub(
        r"{%[-]?\s*macro spark__filtered_tblproperties\b.*?{%[-]?\s*endmacro\s*[-]?%}",
        "",
        source,
        flags=re.S,
    )
    source = re.sub(
        r"{%\s*materialization [^%]+%}", "{% macro materialization() %}", source
    ).replace("{% endmaterialization %}", "{% endmacro %}")
    return Environment(extensions=["jinja2.ext.do"]).from_string(source).make_module(context)


def assignment_value(code, name):
    import ast

    for node in ast.walk(ast.parse(code)):
        if isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == name for target in node.targets
        ):
            return eval(
                compile(ast.Expression(node.value), "<assignment>", "eval"), {"json": json}
            )
    raise AssertionError("No assignment for " + name)


def call_arguments(code, method, receiver=None):
    import ast
    import textwrap

    try:
        tree = ast.parse(textwrap.dedent(code))
    except SyntaxError:
        if all(line.strip().startswith("reader =") for line in code.splitlines() if line.strip()):
            tree = ast.parse("\n".join(line.strip() for line in code.splitlines()))
        else:
            tree = ast.parse("writer = (writer" + code + "\n)")
    result = []
    for node in ast.walk(tree):
        if (
            not isinstance(node, ast.Call)
            or not isinstance(node.func, ast.Attribute)
            or node.func.attr != method
        ):
            continue
        if receiver and (
            not isinstance(node.func.value, ast.Name) or node.func.value.id != receiver
        ):
            continue
        try:
            args = tuple(
                eval(compile(ast.Expression(arg), "<argument>", "eval"), {"json": json})
                for arg in node.args
            )
        except NameError:
            continue
        result.append((args, node.lineno))
    return sorted(result, key=lambda item: item[1])

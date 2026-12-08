from multiprocessing import get_context

import pytest

from dbt.adapters.spark import SparkAdapter, SparkColumn, SparkRelation


@pytest.mark.parametrize(
    "identifier,expected",
    [
        ("plain", "`plain`"),
        ("with space", "`with space`"),
        ("a`b", "`a``b`"),
        ('a"b', '`a"b`'),
        ("a` string, b string) --", "`a`` string, b string) --`"),
    ],
)
def test_embedded_backtick_is_escaped(target_http, identifier, expected):
    adapter = SparkAdapter(target_http, get_context("spawn"))
    assert adapter.quote(identifier) == expected
    assert SparkColumn(identifier, "string").quoted == expected
    relation = SparkRelation.create(schema="sch", identifier=identifier).quote(identifier=True)
    assert relation.render() == f"sch.{expected}"


from tests.unit.quote_cases import IDENTIFIERS
from dbt.adapters.base.relation import BaseRelation
from dbt.adapters.spark.relation_configs.write_order import quote_identifier


@pytest.mark.parametrize("name", IDENTIFIERS)
def test_all_identifier_paths_agree_and_preserve_raw_names(name):
    adapter = object.__new__(SparkAdapter)
    relation = SparkRelation.create(identifier=name).quote(identifier=True)
    assert (
        adapter.quote(name)
        == SparkColumn(name, "string").quoted
        == relation.render()
        == quote_identifier(name)
    )
    assert relation.identifier == name
    assert SparkRelation.quoted is BaseRelation.quoted
    assert relation.quote(identifier=False).render() == name

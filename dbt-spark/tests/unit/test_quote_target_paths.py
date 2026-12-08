from collections.abc import Mapping, Sequence

import pytest

from dbt.adapters.spark.relation_configs.partitions import parse_partition_by
from dbt_common.exceptions import DbtRuntimeError
from tests.unit.quote_rendering import macro_module, assignment_value


@pytest.mark.parametrize(
    "reference,identifier",
    [
        ("catalog.schema.`a.b`", "a.b"),
        ("`cat.name`.`schema`.`a``b.c`", "a`b.c"),
        ("catalog.schema.simple", "simple"),
        ("`a,b(😀)`", "a,b(😀)"),
    ],
)
def test_string_target_location_preserves_original_identifier(reference, identifier):
    module = macro_module("adapters.sql", {"location_root": "/mnt/root"})
    code = module.python__location_clause(reference)
    assert assignment_value(code, "target_location") == "/mnt/root/" + identifier


class MappingSequence(Mapping, Sequence):
    def __getitem__(self, key):
        return "id"

    def __iter__(self):
        return iter(["id"])

    def __len__(self):
        return 1


def test_partition_mapping_sequence_rejected():
    with pytest.raises(DbtRuntimeError, match="partition_by"):
        parse_partition_by(MappingSequence())


@pytest.mark.parametrize("reference", ["", "`broken", "id; other", "id alias", "a.b.c.d", "id()"])
def test_target_relation_rejects_non_relation_syntax(reference):
    from dbt.adapters.spark import SparkAdapter
    from dbt_common.exceptions import CompilationError

    with pytest.raises(CompilationError, match="target relation"):
        object.__new__(SparkAdapter).relation_identifier(reference)


def test_target_relation_helper_is_available_without_connections():
    from dbt.adapters.spark import SparkAdapter

    assert "relation_identifier" in SparkAdapter._available_
    assert object.__new__(SparkAdapter).relation_identifier("`a``b.c`") == "a`b.c"

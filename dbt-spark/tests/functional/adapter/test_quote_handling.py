import pytest
import yaml

from dbt.tests.util import run_dbt, relation_from_name, write_file
from dbt.adapters.spark.relation_configs.write_order import sql_string
from tests.unit.quote_cases import TEXT_VALUES
from tests.unit.quote_rendering import utility_macros, macro_module


class TestQuoteText:
    @pytest.fixture(scope="class")
    def models(self, local_session_profile):
        return {
            "text_model.sql": "{{ config(materialized='table', persist_docs={'relation': true, 'columns': true}) }} select 1 as id"
        }

    @pytest.mark.parametrize("value", TEXT_VALUES)
    def test_live_literal_roundtrip(self, project, value):
        fragment = utility_macros()["spark__escape_single_quotes"](value)
        with project.adapter.connection_named("literal_roundtrip"):
            _, result = project.adapter.execute("select '" + fragment + "' as value", fetch=True)
            assert result.rows[0][0] == value

    def test_docs_and_properties_create_update_remove(self, project):
        values = ["owner\\'s, records", 'say "hello" café😀', r"C:\new\table", "", "\n\t"]
        for value in values:
            schema = {
                "version": 2,
                "models": [
                    {
                        "name": "text_model",
                        "description": value,
                        "columns": [{"name": "id", "description": value}],
                    }
                ],
            }
            write_file(
                yaml.safe_dump(schema, allow_unicode=True),
                project.project_root,
                "models",
                "schema.yml",
            )
            run_dbt(["run"])
            relation = relation_from_name(project.adapter, "text_model")
            with project.adapter.connection_named("quote_metadata"):
                columns = project.adapter.get_columns_in_relation(relation)
                assert (columns[0].comment or "") == value
                _, metadata = project.adapter.execute(f"describe extended {relation}", fetch=True)
                assert [row[1] for row in metadata.rows if row[0] == "Comment"] == [value]
                key = "owner's\\key"
                module = macro_module("relations/tblproperties.sql", {"file_format": "iceberg"})
                project.adapter.execute(
                    module.spark__apply_tblproperties(
                        str(relation), {key: value, "unrelated": "keep"}
                    )
                )
                _, props = project.adapter.execute(f"show tblproperties {relation}", fetch=True)
                assert dict((row[0], row[1]) for row in props.rows)[key] == value
                project.adapter.execute(module.spark__unset_tblproperties(str(relation), [key]))
                _, props = project.adapter.execute(f"show tblproperties {relation}", fetch=True)
                actual = dict((row[0], row[1]) for row in props.rows)
                assert key not in actual and actual["unrelated"] == "keep"

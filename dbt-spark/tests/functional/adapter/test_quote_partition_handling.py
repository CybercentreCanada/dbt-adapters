import pytest

from dbt.tests.util import run_dbt, relation_from_name, write_file


class TestInvalidPartitionPreservesTarget:
    @pytest.fixture(scope="class")
    def models(self, local_session_profile):
        return {
            "events.sql": "{{ config(materialized='table', partition_by=['`a.b`']) }} select 1 as `a.b`"
        }

    def test_invalid_configuration_does_not_mutate_existing_target(self, project):
        run_dbt(["run"])
        relation = relation_from_name(project.adapter, "events")
        before = project.run_sql(f"show create table {relation}", fetch="one")[0]
        write_file(
            "{{ config(materialized='table', partition_by=['`unterminated'], pre_hook='create table should_not_exist using iceberg as select 1 as id') }} select 2 as `a.b`",
            project.project_root,
            "models",
            "events.sql",
        )
        run_dbt(["run"], expect_pass=False)
        assert project.run_sql(f"show create table {relation}", fetch="one")[0] == before
        assert project.run_sql(f"select `a.b` from {relation}", fetch="one")[0] == 1
        with project.adapter.connection_named("invalid_partition_check"):
            schema = relation.without_identifier()
            assert "should_not_exist" not in {
                item.identifier for item in project.adapter.list_relations_without_caching(schema)
            }

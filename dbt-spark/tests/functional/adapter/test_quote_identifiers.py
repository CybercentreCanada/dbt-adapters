import pytest

from tests.unit.quote_cases import IDENTIFIERS


class TestQuotedIdentifiers:
    @pytest.fixture(scope="class")
    def models(self, local_session_profile):
        return {}

    @pytest.mark.parametrize("name", IDENTIFIERS)
    def test_live_name_and_column_roundtrip(self, project, name):
        adapter = project.adapter
        relation = adapter.Relation.create(
            database="iceberg", schema=project.test_schema, identifier="quoted_" + name
        ).quote(database=True, schema=True, identifier=True)
        with adapter.connection_named("quoted_identifiers"):
            adapter.execute(
                f"create or replace view {relation} as select 1 as {adapter.quote(name)}"
            )
            try:
                _, result = adapter.execute(
                    f"select {adapter.quote(name)} from {relation}", fetch=True
                )
                assert result.column_names == (name,)
                assert [tuple(row) for row in result.rows] == [(1,)]
                listed = adapter.list_relations_without_caching(relation.without_identifier())
                assert relation.identifier in {item.identifier for item in listed}
            finally:
                adapter.execute(f"drop view {relation}")

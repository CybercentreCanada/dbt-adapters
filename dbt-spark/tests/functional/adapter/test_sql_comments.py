import pytest

from dbt.tests.util import relation_from_name, run_dbt


class BaseSqlModelComments:
    query_template = "{query}"

    @pytest.fixture(scope="class")
    def commented_query(self):
        incremental_filter = """{% if is_incremental() %}
where not exists (select 1 from {{ this }} where id = 1)
{% endif %}"""
        query = "select 1 as id, 'first, second' as label\n" + incremental_filter
        return self.query_template.replace("{query}", query).replace(
            "{incremental_filter}", incremental_filter
        )

    @pytest.fixture(scope="class")
    def models(self, commented_query):
        models = {}
        materializations = ("table", "view", "incremental", "ephemeral")
        for materialization in materializations:
            config = "{{ config(materialized='" + materialization + "'"
            if materialization == "incremental":
                config += ", incremental_strategy='append'"
            models[f"commented_{materialization}.sql"] = config + ") }}\n" + commented_query
        models["report.sql"] = "{{ config(materialized='view') }}\n" + "\nunion all\n".join(
            "select '" + kind + "' as kind, id, label from {{ ref('commented_" + kind + "') }}"
            for kind in materializations
        )
        models["control.sql"] = "{{ config(materialized='view') }}\n" + "\nunion all\n".join(
            f"select '{kind}' as kind, 1 as id, 'first, second' as label"
            for kind in materializations
        )
        return models

    def test_comments_preserve_model_results_on_initial_and_incremental_runs(self, project):
        expected = [
            (kind, 1, "first, second") for kind in ("ephemeral", "incremental", "table", "view")
        ]
        for _ in range(2):
            results = run_dbt(["run"])
            assert len(results) == 5  # The ephemeral model is compiled into report.
            report = relation_from_name(project.adapter, "report")
            with project.adapter.connection_named("sql_comment_results"):
                _, rows = project.adapter.execute(
                    f"select kind, id, label from {report} order by kind", fetch=True
                )
            assert rows.column_names == ("kind", "id", "label")
            control = relation_from_name(project.adapter, "control")
            with project.adapter.connection_named("sql_comment_control"):
                _, control_rows = project.adapter.execute(
                    f"select kind, id, label from {control} order by kind", fetch=True
                )
            assert control_rows.column_names == rows.column_names
            assert (
                [tuple(row) for row in rows.rows]
                == [tuple(row) for row in control_rows.rows]
                == expected
            )


class TestLineCommentApostrophe(BaseSqlModelComments):
    query_template = "-- customer's order\n{query}"


class TestLineCommentCommas(BaseSqlModelComments):
    query_template = "-- first, second, third\n{query}"


class TestLineCommentApostropheAndComma(BaseSqlModelComments):
    query_template = "-- customer's order, don't split this\n{query}"


class TestMultilineBlockComment(BaseSqlModelComments):
    query_template = "/* customer's order,\n don't interpret ' or , as SQL */\n{query}"


class TestTrailingLineCommentWithoutNewline(BaseSqlModelComments):
    query_template = "{query} -- customer's order, don't split this"


class TestCommentsBetweenProjections(BaseSqlModelComments):
    query_template = (
        "select 1 /* customer's order, don't split this */ as id,\n"
        "-- customer's label, with punctuation\n"
        "'first, second' as label\n{incremental_filter}"
    )

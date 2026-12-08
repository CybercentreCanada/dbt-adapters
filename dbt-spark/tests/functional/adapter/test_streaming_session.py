from copy import deepcopy
import shutil

import pytest

from dbt.adapters.spark.session import get_spark_session
from dbt.tests.util import run_dbt
from tests.functional.fixtures.profiles import local_spark_iceberg_target


@pytest.fixture(scope="class")
def dbt_profile_target(local_session_profile, tmp_path_factory):
    profile = deepcopy(local_spark_iceberg_target())
    settings = profile["server_side_parameters"]
    settings["spark.sql.catalog.iceberg.type"] = "hadoop"
    del settings["spark.sql.catalog.iceberg.uri"]
    del settings["spark.sql.catalog.iceberg.rest.auth.type"]
    settings["spark.sql.catalog.iceberg.warehouse"] = tmp_path_factory.mktemp(
        "streaming-warehouse"
    ).as_uri()
    return profile


class TestStreamingSession:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "input.sql": "select cast(1 as bigint) as id",
            "sql_stream.sql": "select * from {{ ref('input') }}",
            "python_stream.py": (
                "def model(dbt, spark):\n"
                "    dbt.config(materialized='streaming')\n"
                "    return spark.readStream.format('rate').load().selectExpr('value as id')\n"
            ),
        }

    @pytest.fixture(scope="class")
    def project_config_update(self, local_session_profile, tmp_path_factory):
        checkpoints = tmp_path_factory.mktemp("streaming-checkpoints")
        stream_config = {
            "+materialized": "streaming",
            "+submission_method": "spark_session_based_cluster",
            "+checkpoint_basedir": str(checkpoints),
            "+await_termination": False,
            "+trigger": "10 seconds",
            "+tblproperties": {"custom.quote": 'say "hello" café😀\\path'},
        }
        try:
            yield {
                "models": {
                    "test": {
                        "input": {"+materialized": "table"},
                        "sql_stream": stream_config,
                        "python_stream": stream_config,
                    },
                }
            }
        finally:
            shutil.rmtree(checkpoints)

    @pytest.fixture(scope="class")
    def stream_session(self, project):
        spark = get_spark_session(project.adapter.config.credentials.server_side_parameters)
        names = {
            f"iceberg.{project.test_schema}.{name}" for name in ("sql_stream", "python_stream")
        }
        try:
            yield spark, names
        finally:
            for query in spark.streams.active:
                if query.name in names:
                    query.stop()
                    query.awaitTermination(10)

    def test_sql_and_python_streams_start_through_dbt(self, project, stream_session):
        spark, names = stream_session
        assert len(run_dbt(["run"])) == 3
        for name in names:
            properties = dict(
                (row[0], row[1]) for row in spark.sql(f"show tblproperties {name}").collect()
            )
            assert properties["custom.quote"] == 'say "hello" café😀\\path'
            assert len([query for query in spark.streams.active if query.name == name]) == 1
            assert [
                (field.name, field.dataType.simpleString()) for field in spark.table(name).schema
            ] == [("id", "bigint")]

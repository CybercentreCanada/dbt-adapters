"""Every version of a versioned hourly microbatch model must be partitioned by hours(event_time)."""

import pytest

from dbt.adapters.spark.relation_configs.partitions import PartitionProcessor
from dbt.artifacts.schemas.results import RunStatus
from dbt.tests.util import relation_from_name, run_dbt

MODEL_NAME = "microbatch_hourly_versioned"
VERSIONS = (1, 2)
EXPECTED_PARTITIONS = ["hours(event_time)"]
EXPECTED_HOURLY_COUNTS = {0: 2, 1: 2}
WINDOW = [
    "--event-time-start",
    "2020-01-01T00:00:00",
    "--event-time-end",
    "2020-01-01T02:00:00",
]

_input_model_sql = """
{{ config(materialized='table', event_time='event_time') }}
select 1 as id, cast('2020-01-01 00:15:00' as timestamp) as event_time
union all
select 2 as id, cast('2020-01-01 00:45:00' as timestamp) as event_time
union all
select 3 as id, cast('2020-01-01 01:10:00' as timestamp) as event_time
union all
select 4 as id, cast('2020-01-01 01:50:00' as timestamp) as event_time
union all
select 5 as id, cast('2020-01-01 02:30:00' as timestamp) as event_time
"""

_select_by_version = {
    1: "select id, event_time from {{ ref('input_model') }}\n",
    2: "select id, event_time, id * 10 as extra_col from {{ ref('input_model') }}\n",
}

_v2_columns_yml = """
        columns:
          - include: all
          - name: extra_col"""


def _microbatch_config_yml(concurrent: bool, indent: str) -> str:
    lines = [
        "config:",
        "  materialized: incremental",
        "  incremental_strategy: microbatch",
        "  event_time: event_time",
        "  batch_size: hour",
        "  begin: '2020-01-01 00:00:00'",
        "  partition_by: ['hours(event_time)']",
        "  file_format: iceberg",
        f"  concurrent_batches: {str(concurrent).lower()}",
    ]
    return "\n".join(indent + line for line in lines)


def _microbatch_config_sql(concurrent: bool) -> str:
    return f"""{{{{ config(
    materialized='incremental',
    incremental_strategy='microbatch',
    event_time='event_time',
    batch_size='hour',
    begin=modules.datetime.datetime(2020, 1, 1, 0, 0, 0),
    partition_by=['hours(event_time)'],
    file_format='iceberg',
    concurrent_batches={str(concurrent).lower()}
) }}}}
"""


def _schema_yml_model_level(concurrent: bool) -> str:
    return f"""
models:
  - name: {MODEL_NAME}
    latest_version: 2
{_microbatch_config_yml(concurrent, "    ")}
    columns:
      - name: id
      - name: event_time
    versions:
      - v: 1
      - v: 2{_v2_columns_yml}
"""


def _schema_yml_version_level(concurrent: bool) -> str:
    version_config = _microbatch_config_yml(concurrent, "        ")
    return f"""
models:
  - name: {MODEL_NAME}
    latest_version: 2
    columns:
      - name: id
      - name: event_time
    versions:
      - v: 1
{version_config}
      - v: 2
{version_config}{_v2_columns_yml}
"""


_schema_yml_versions_only = f"""
models:
  - name: {MODEL_NAME}
    latest_version: 2
    columns:
      - name: id
      - name: event_time
    versions:
      - v: 1
      - v: 2{_v2_columns_yml}
"""


def _version_sql_with_config(version: int, concurrent: bool) -> str:
    return _microbatch_config_sql(concurrent) + _select_by_version[version]


def _models(schema_yml: str, version_sql) -> dict:
    models = {"input_model.sql": _input_model_sql, "schema.yml": schema_yml}
    for version in VERSIONS:
        models[f"{MODEL_NAME}_v{version}.sql"] = version_sql(version)
    return models


def _partition_fields(project, relation) -> list:
    with project.adapter.connection_named("_test"):
        _, table = project.adapter.execute(f"show create table {relation}", fetch=True)
    return PartitionProcessor.from_show_create_table(table).partition_columns


def _hourly_counts(project, relation) -> dict:
    rows = project.run_sql(
        f"select hour(event_time), count(*) from {relation} group by 1", fetch="all"
    )
    return {int(hour): int(count) for hour, count in rows}


class BaseMicrobatchVersionedHourly:
    style = ""
    mode = ""

    def _build(self):
        return run_dbt(["run", *WINDOW])

    def _assert_version(self, project, results, version, phase):
        label = f"[{self.style}/{self.mode}] v{version} after {phase}"
        name = f"{MODEL_NAME}_v{version}"

        matching = [
            r for r in results if r.node.name == MODEL_NAME and str(r.node.version) == str(version)
        ]
        assert len(matching) == 1, f"{label}: expected one result, got {len(matching)}"
        result = matching[0]
        assert result.status == RunStatus.Success, f"{label}: {result.message}"
        assert len(result.batch_results.successful) == 2, f"{label}: {result.batch_results}"
        assert result.batch_results.failed == [], f"{label}: {result.batch_results}"

        relation = relation_from_name(project.adapter, name)
        partitions = _partition_fields(project, relation)
        assert (
            partitions == EXPECTED_PARTITIONS
        ), f"{label}: expected partition fields {EXPECTED_PARTITIONS}, got {partitions}"

        counts = _hourly_counts(project, relation)
        assert (
            counts == EXPECTED_HOURLY_COUNTS
        ), f"{label}: expected per-hour counts {EXPECTED_HOURLY_COUNTS}, got {counts}"

    def test_all_versions_partitioned_by_hour(self, project):
        for phase in ("build 1", "build 2"):
            results = self._build()
            for version in VERSIONS:
                self._assert_version(project, results, version, phase)


class TestMicrobatchVersionedHourlyModelYamlSequential(BaseMicrobatchVersionedHourly):
    style, mode = "model_yaml", "sequential"

    @pytest.fixture(scope="class")
    def models(self, local_session_profile):
        return _models(_schema_yml_model_level(False), _select_by_version.get)


class TestMicrobatchVersionedHourlyModelYamlConcurrent(BaseMicrobatchVersionedHourly):
    style, mode = "model_yaml", "concurrent"

    @pytest.fixture(scope="class")
    def models(self, local_session_profile):
        return _models(_schema_yml_model_level(True), _select_by_version.get)


class TestMicrobatchVersionedHourlyVersionYamlSequential(BaseMicrobatchVersionedHourly):
    style, mode = "version_yaml", "sequential"

    @pytest.fixture(scope="class")
    def models(self, local_session_profile):
        return _models(_schema_yml_version_level(False), _select_by_version.get)


class TestMicrobatchVersionedHourlyVersionYamlConcurrent(BaseMicrobatchVersionedHourly):
    style, mode = "version_yaml", "concurrent"

    @pytest.fixture(scope="class")
    def models(self, local_session_profile):
        return _models(_schema_yml_version_level(True), _select_by_version.get)


class TestMicrobatchVersionedHourlySqlConfigSequential(BaseMicrobatchVersionedHourly):
    style, mode = "sql_config", "sequential"

    @pytest.fixture(scope="class")
    def models(self, local_session_profile):
        return _models(
            _schema_yml_versions_only, lambda version: _version_sql_with_config(version, False)
        )


class TestMicrobatchVersionedHourlySqlConfigConcurrent(BaseMicrobatchVersionedHourly):
    style, mode = "sql_config", "concurrent"

    @pytest.fixture(scope="class")
    def models(self, local_session_profile):
        return _models(
            _schema_yml_versions_only, lambda version: _version_sql_with_config(version, True)
        )

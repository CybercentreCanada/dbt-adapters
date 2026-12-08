from dbt.adapters.spark import SparkAdapter
from tests.unit.quote_rendering import macro_module
from tests.unit.quote_rendering import utility_macros

"""Opt-in local Spark tests for streaming and batch materializations."""

import os
import re
import shutil
import subprocess
import time
import uuid
import warnings
from pathlib import Path

import pytest
from jinja2 import Environment
from pyspark.sql import SparkSession


pytestmark = pytest.mark.skipif(
    os.environ.get("DBT_RUN_LOCAL_SPARK_TESTS") != "1",
    reason="Run with hatch run local-spark-tests:test",
)

STREAMING_TEMPLATE = (
    Path(__file__).parents[2] / "src/dbt/include/spark/macros/materializations/streaming.sql"
)
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0"


class _Config:
    def __init__(self, values):
        self.values = values

    def get(self, key, default=None, **kwargs):
        return self.values.get(key, default)


class _BehaviorFlag:
    no_warn = False


class _Dbt:
    def __init__(self, ref):
        self.ref = ref


def _java_major_version() -> int:
    java_version = subprocess.run(
        ["java", "--version"], capture_output=True, check=True, text=True
    ).stdout
    match = re.search(r"(?:openjdk|java) (\d+)", java_version)
    if match is None:
        raise RuntimeError(f"Unable to determine Java version: {java_version}")
    return int(match.group(1))


def _jinja_source() -> str:
    source = STREAMING_TEMPLATE.read_text().replace(
        "{% materialization streaming, adapter='spark', supported_languages=['sql', 'python'] %}",
        "{% macro streaming() %}",
    )
    return source.replace("{% endmaterialization %}", "{% endmacro %}")


def _render_streaming_model(
    target_name: str,
    checkpoint_basedir: Path,
    partition_by: list[str] | None = None,
    source_name: str | None = None,
) -> str:
    template = Environment(extensions=["jinja2.ext.do"]).from_string(_jinja_source())
    template.globals.update(utility_macros())
    template.globals.update(
        {
            "config": _Config(
                {
                    "file_format": "iceberg",
                    "checkpoint_basedir": str(checkpoint_basedir),
                    "partition_by": partition_by,
                    "trigger": "1 second",
                    "stream_options": None,
                    "read_stream_options": {},
                    "write_stream_options": {},
                }
            ),
            "adapter": type(
                "Adapter",
                (),
                {"behavior": type("Behavior", (), {"await_termination": _BehaviorFlag()})()},
            )(),
            "env_var": lambda _, default: default,
            "model": type(
                "Model",
                (),
                {"refs": [{"name": "source"}] if source_name else [], "sources": []},
            )(),
            "ref": lambda *args, **kwargs: source_name,
            "exceptions": type(
                "Exceptions",
                (),
                {
                    "raise_compiler_error": staticmethod(
                        lambda message: (_ for _ in ()).throw(ValueError(message))
                    )
                },
            )(),
            "location_clause": lambda: "",
            "python__partitionedBy_clause": lambda: macro_module(
                "materializations/table.sql",
                {"partition_by": partition_by},
                adapter=object.__new__(SparkAdapter),
            ).python__partitionedBy_clause(),
            "python__location_clause": lambda: "",
            "python__tblproperties_clause": lambda: "",
            "return": lambda value: value,
            "spark__escape_single_quotes": lambda value: value.replace("'", "\\'"),
            "spark__stream_options_clause": lambda: "",
        }
    )
    compiled_code = """def model(dbt, spark):
    return spark.readStream.format(\"rate\").option(\"rowsPerSecond\", 10).load()
"""
    if partition_by == ["`value,col`"]:
        compiled_code = compiled_code.replace(
            ".load()", '.load().selectExpr("timestamp", "value as `value,col`")'
        )
    if source_name:
        return template.module.sql_stream_table(f"select * from {source_name}", target_name, False)
    return template.module.py_stream_table(compiled_code, target_name, False)


@pytest.mark.parametrize("partition_by", [None, ["days(timestamp)"]])
def test_streaming_materialization_live_template_renders_without_location_root(
    tmp_path, partition_by
):
    rendered = _render_streaming_model(
        "test_catalog.default.streaming_test", tmp_path, partition_by
    )

    compile(rendered, "streaming_model.py", "exec")

    assert 'writer = writer.option("path",' not in rendered
    assert '.split("\'")' not in rendered
    if partition_by:
        assert "        writer = writer.partitionedBy(days(" in rendered


def _wait_for_rows(spark: SparkSession, target_name: str, timeout_seconds: int = 30) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        try:
            if spark.table(target_name).limit(1).count() == 1:
                return
        except Exception:
            pass
        time.sleep(0.2)
    pytest.fail(f"No rows were committed to {target_name} within {timeout_seconds} seconds")


def _table_partition_spec(spark: SparkSession, target_name: str) -> list[str]:
    ddl = spark.sql(f"SHOW CREATE TABLE {target_name}").first()[0]
    match = re.search(
        r"PARTITIONED\s+BY\s*\((.+?)\)\s*(?:TBLPROPERTIES|LOCATION|OPTIONS|COMMENT|$)",
        ddl,
        re.IGNORECASE | re.DOTALL,
    )
    if match is None:
        return []

    partitions = []
    depth = 0
    current = []
    for character in match.group(1).strip():
        if character == "(":
            depth += 1
        elif character == ")":
            depth -= 1
        if character == "," and depth == 0:
            partitions.append("".join(current))
            current = []
        else:
            current.append(character)
    if current:
        partitions.append("".join(current))

    return [
        re.sub(r"\s+", " ", partition.replace("`", "")).strip().lower() for partition in partitions
    ]


@pytest.fixture
def spark(tmp_path):
    java_major_version = _java_major_version()
    if java_major_version not in {11, 17}:
        pytest.skip("Local Spark tests require Java 11 or 17; " f"found Java {java_major_version}")

    warehouse = tmp_path / "warehouse"
    session = (
        SparkSession.builder.master("local[*]")
        .appName("dbt-spark-streaming-materialization-tests")
        .config("spark.driver.memory", "1g")
        .config("spark.driver.cores", "1")
        .config("spark.driver.maxResultSize", "1G")
        .config("spark.cores.max", "4")
        .config("spark.executor.cores", "4")
        .config("spark.executor.memory", "1g")
        .config("spark.jars.packages", ICEBERG_PACKAGE)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.test_catalog", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.test_catalog.type", "hadoop")
        .config("spark.sql.catalog.test_catalog.warehouse", warehouse.as_uri())
        .config("spark.sql.defaultCatalog", "test_catalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    yield session
    for query in session.streams.active:
        query.stop()
        query.awaitTermination(10)
    session.stop()


def test_streaming_materialization_starts_and_reuses_local_iceberg_stream(spark, tmp_path):
    target_name = f"test_catalog.default.streaming_{uuid.uuid4().hex}"
    rendered = _render_streaming_model(target_name, tmp_path / "checkpoints")
    namespace = {"dbtObj": _Dbt, "spark": spark}

    exec(compile(rendered, "streaming_model.py", "exec"), namespace)

    active_query = next(query for query in spark.streams.active if query.name == target_name)
    _wait_for_rows(spark, target_name)

    exec(compile(rendered, "streaming_model.py", "exec"), namespace)

    reused_query = next(query for query in spark.streams.active if query.name == target_name)
    assert reused_query.id == active_query.id

    active_query.stop()
    assert active_query.awaitTermination(10)


def test_sql_streaming_materialization_starts_local_iceberg_stream(spark, tmp_path):
    source_name = f"test_catalog.default.source_{uuid.uuid4().hex}"
    target_name = f"test_catalog.default.streaming_{uuid.uuid4().hex}"
    try:
        spark.range(1).writeTo(source_name).using("iceberg").create()
        rendered = _render_streaming_model(
            target_name, tmp_path / "checkpoints", source_name=source_name
        )
        exec(compile(rendered, "sql_streaming_model.py", "exec"), {"spark": spark})

        active = [query for query in spark.streams.active if query.name == target_name]
        assert len(active) == 1
        assert spark.table(target_name).schema == spark.table(source_name).schema
    finally:
        for query in spark.streams.active:
            if query.name == target_name:
                query.stop()
                query.awaitTermination(10)
        spark.sql(f"DROP TABLE IF EXISTS {target_name}")
        spark.sql(f"DROP TABLE IF EXISTS {source_name}")
        checkpoint_dir = tmp_path / "checkpoints"
        if checkpoint_dir.exists():
            shutil.rmtree(checkpoint_dir)


def test_streaming_materialization_creates_partitioned_local_iceberg_stream(spark, tmp_path):
    target_name = f"test_catalog.default.streaming_{uuid.uuid4().hex}"
    rendered = _render_streaming_model(
        target_name, tmp_path / "checkpoints", partition_by=["days(timestamp)"]
    )
    namespace = {"dbtObj": _Dbt, "spark": spark}

    assert "writer = writer.partitionedBy(days(" in rendered

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        exec(compile(rendered, "streaming_partitioned_model.py", "exec"), namespace)
    active_query = next(query for query in spark.streams.active if query.name == target_name)
    try:
        assert not [
            warning
            for warning in caught
            if "Deprecated in 4.0.0, use partitioning." in str(warning.message)
        ]
        _wait_for_rows(spark, target_name)
        assert _table_partition_spec(spark, target_name) == ["days(timestamp)"]
    finally:
        active_query.stop()
        active_query.awaitTermination(10)


@pytest.mark.parametrize(
    "partitions, expected_spec",
    [
        (["region"], [("region", "identity")]),
        (["years(timestamp)"], [("timestamp", "year")]),
        (["months(timestamp)"], [("timestamp", "month")]),
        (["days(timestamp)"], [("timestamp", "day")]),
        (["hours(timestamp)"], [("timestamp", "hour")]),
        (["bucket(4, id)"], [("id", "bucket[4]")]),
        (
            ["region", "hours(timestamp)", "bucket(4, id)"],
            [("region", "identity"), ("timestamp", "hour"), ("id", "bucket[4]")],
        ),
        (["`a``b`"], [("a`b", "identity")]),
        (["`a.b`"], [("a.b", "identity")]),
        (["a.b"], [("a.b", "identity")]),
        (["`a(b)`"], [("a(b)", "identity")]),
        (["days(`date,point`)"], [("date,point", "day")]),
        (["`a``b.c`"], [("a`b.c", "identity")]),
        (["`a,b`"], [("a,b", "identity")]),
        (["`MiXeD`"], [("MiXeD", "identity")]),
        (["`café😀`"], [("café😀", "identity")]),
    ],
)
@pytest.mark.parametrize("managed", [False, True])
def test_python_batch_materialization_creates_partitioned_table(
    spark, partitions, expected_spec, managed
):
    source = (
        STREAMING_TEMPLATE.with_name("table.sql")
        .read_text()
        .replace(
            "{% materialization table, adapter = 'spark', supported_languages=['sql', 'python'] %}",
            "{% macro table() %}",
        )
        .replace("{% endmaterialization %}", "{% endmacro %}")
    )
    template = Environment(extensions=["jinja2.ext.do"]).from_string(source)
    template.globals.update(utility_macros())
    template.globals.update(
        {
            "config": _Config(
                {
                    "partition_by": partitions,
                    "tblproperties": {"custom.quote": 'say "hello" café😀\\path'},
                    "write_order": [],
                }
            ),
            "adapter": type(
                "Adapter",
                (),
                {
                    "write_order_python_code": staticmethod(
                        lambda: (
                            STREAMING_TEMPLATE.parents[4]
                            / "adapters/spark/relation_configs/write_order.py"
                        ).read_text()
                    ),
                    "python_partition_spec": staticmethod(
                        lambda value: object.__new__(SparkAdapter).python_partition_spec(value)
                    ),
                },
            )(),
            "model": type("Model", (), {"config": {"write_order": []}})(),
            "validation": type("Validation", (), {"any": {(list, str): None}})(),
            "basestring": str,
            "python__location_clause": lambda target_relation=None: "",
            "spark__filtered_tblproperties": lambda props: props,
        }
    )
    target_name = f"test_catalog.default.batch_partitioned_{uuid.uuid4().hex}"
    relation = type(
        "Relation", (), {"quote": lambda self, **kwargs: self, "__str__": lambda self: target_name}
    )()
    rendered = template.module.py_write_table("", relation, False, managed)
    dotted_field = (
        "named_struct('b', 'nested') as a" if partitions == ["a.b"] else "'quoted' as `a.b`"
    )
    df = spark.sql(
        "select 'west' as region, 1 as id, timestamp '2026-10-23 12:00:00' as timestamp, "
        "'quoted' as `a``b`, 'quoted' as `a(b)`, timestamp '2026-10-23 12:00:00' as `date,point`, "
        "'quoted' as `a``b.c`, 'quoted' as `a,b`, 'quoted' as `MiXeD`, 'quoted' as `café😀`, "
        + dotted_field
    )
    try:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            exec(
                compile(rendered, "batch_partitioned_model.py", "exec"),
                {"dbtObj": _Dbt, "spark": spark, "model": lambda dbt, spark: df},
            )
        assert not [
            warning
            for warning in caught
            if "Deprecated in 4.0.0, use partitioning." in str(warning.message)
        ]
        assert spark.table(target_name).count() == 1
        assert (
            dict(
                (row[0], row[1])
                for row in spark.sql(f"show tblproperties {target_name}").collect()
            )["custom.quote"]
            == 'say "hello" café😀\\path'
        )
        table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            spark._jsparkSession, target_name
        )
        assert [
            (table.schema().findColumnName(field.sourceId()), str(field.transform()))
            for field in table.spec().fields()
        ] == expected_spec
        if partitions == ["a.b"]:
            assert table.schema().findField(table.spec().fields()[0].sourceId()).name() == "b"
        elif partitions == ["`a.b`"]:
            assert table.schema().findField(table.spec().fields()[0].sourceId()).name() == "a.b"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {target_name}")


def test_streaming_partition_preserves_quoted_comma_column(spark, tmp_path):
    target = f"test_catalog.default.quoted_stream_{uuid.uuid4().hex}"
    rendered = _render_streaming_model(
        target, tmp_path / "checkpoint", partition_by=["`value,col`"]
    )
    exec(compile(rendered, "quoted_stream.py", "exec"), {"spark": spark, "dbtObj": _Dbt})
    active = next(query for query in spark.streams.active if query.name == target)
    try:
        _wait_for_rows(spark, target)
        table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            spark._jsparkSession, target
        )
        field = table.spec().fields()[0]
        assert table.schema().findField(field.sourceId()).name() == "value,col"
        assert str(field.transform()) == "identity"
    finally:
        active.stop()
        active.awaitTermination(10)
        spark.sql(f"drop table if exists {target}")

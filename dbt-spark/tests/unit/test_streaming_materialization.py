import json
from tests.unit.quote_rendering import call_arguments
from tests.unit.quote_rendering import utility_macros

"""Unit tests for the Spark Python streaming materialization template."""

from pathlib import Path
import sys
from types import SimpleNamespace
from unittest import mock
import warnings

import pytest
from jinja2 import Environment

from dbt.adapters.spark.sql_rewrite import rewrite_streaming_sql

STREAMING_TEMPLATE = (
    Path(__file__).parents[2] / "src/dbt/include/spark/macros/materializations/streaming.sql"
)


def _source() -> str:
    return STREAMING_TEMPLATE.read_text()


def _jinja_source() -> str:
    source = _source().replace(
        "{% materialization streaming, adapter='spark', supported_languages=['sql', 'python'] %}",
        "{% macro streaming() %}",
    )
    return source.replace("{% endmaterialization %}", "{% endmacro %}")


class _CompilerError(Exception):
    pass


def _raise_compiler_error(message):
    raise _CompilerError(message)


def _write_stream_options(config):
    environment = Environment(extensions=["jinja2.ext.do"])
    template = environment.from_string(_jinja_source())
    template.globals.update(utility_macros())
    template.globals.update(
        {
            "config": type(
                "Config", (), {"get": lambda _, key, default=None: config.get(key, default)}
            )(),
            "exceptions": type(
                "Exceptions", (), {"raise_compiler_error": staticmethod(_raise_compiler_error)}
            )(),
            "return": lambda value: value,
            "spark__escape_single_quotes": lambda value: value.replace("'", "\\'"),
        }
    )
    return template.module.spark__write_stream_options_clause()


def _read_stream_options(config):
    environment = Environment(extensions=["jinja2.ext.do"])
    template = environment.from_string(_jinja_source())
    template.globals.update(utility_macros())
    template.globals.update(
        {
            "config": type(
                "Config", (), {"get": lambda _, key, default=None: config.get(key, default)}
            )(),
            "exceptions": type(
                "Exceptions", (), {"raise_compiler_error": staticmethod(_raise_compiler_error)}
            )(),
            "return": lambda value: value,
            "spark__escape_single_quotes": lambda value: value.replace("'", "\\'"),
        }
    )
    return template.module.spark__read_stream_options_clause("reader")


def _materialization(config, language="python", old_relation=None, compiled_code=None):
    template = Environment(extensions=["jinja2.ext.do"]).from_string(_jinja_source())
    events = mock.Mock()
    events.run_hooks.return_value = ""
    events.statement.return_value = ""
    relation = "analytics.stream"
    config = {"read_stream_options": {}, "write_stream_options": {}, **config}
    template.globals.update(utility_macros())
    template.globals.update(
        {
            "config": type(
                "Config", (), {"get": lambda _, key, default=None: config.get(key, default)}
            )(),
            "model": {"language": language, "alias": "stream", "refs": [], "sources": []},
            "schema": "analytics",
            "database": None,
            "api": SimpleNamespace(Relation=SimpleNamespace(create=lambda **kwargs: relation)),
            "adapter": SimpleNamespace(
                get_relation=lambda **kwargs: old_relation,
                check_partition_sync=events.check_partition_sync,
                behavior=SimpleNamespace(await_termination=SimpleNamespace(no_warn=False)),
            ),
            "exceptions": SimpleNamespace(raise_compiler_error=_raise_compiler_error),
            "dbt_spark_validate_partition_by": mock.Mock(),
            "pre_hooks": ["pre"],
            "post_hooks": ["post"],
            "run_hooks": events.run_hooks,
            "sync_tblproperties": events.sync_tblproperties,
            "statement": lambda name, language, caller: events.statement(name, language, caller()),
            "compiled_code": compiled_code or "def model(dbt, spark):\n    return None",
            "env_var": lambda _, default: default,
            "python__partitionedBy_clause": lambda: "",
            "python__location_clause": lambda: "",
            "python__tblproperties_clause": lambda: "",
            "spark__escape_single_quotes": lambda value: value.replace("'", "\\'"),
            "should_revoke": lambda *args, **kwargs: False,
            "apply_grants": events.apply_grants,
            "persist_docs": events.persist_docs,
            "persist_constraints": events.persist_constraints,
            "return": lambda value: value,
        }
    )
    return template.module.streaming, events


def _render_stream_table(
    macro_name: str,
    await_termination: bool = False,
    location_root: str | None = None,
    partition_by: list[str] | None = None,
    tblproperties: dict[str, str] | None = None,
    read_stream_options: dict[str, str] | None = None,
    target_exists: bool = False,
    require_location_root: bool = False,
    config_overrides: dict | None = None,
    env_values: dict | None = None,
    compiled_code_override: str | None = None,
    refs: list | None = None,
    sources: list | None = None,
) -> str:
    render_config = {
        "location_root": location_root,
        "partition_by": partition_by,
        "read_stream_options": read_stream_options or {},
        "stream_options": None,
        "tblproperties": tblproperties,
        "write_stream_options": {},
    }
    render_config.update(config_overrides or {})
    environment = Environment(extensions=["jinja2.ext.do"])
    template = environment.from_string(_jinja_source())

    def python_location_clause():
        if location_root is None:
            if require_location_root:
                raise _CompilerError("location_root is required")
            return ""
        return (
            'target_location = "' + location_root + '/stream"\n'
            'writer = writer.tableProperty("location", target_location)'
        )

    template.globals.update(utility_macros())
    template.globals.update(
        {
            "config": type(
                "Config", (), {"get": lambda _, key, default=None: render_config.get(key, default)}
            )(),
            "adapter": type(
                "Adapter",
                (),
                {
                    "behavior": type(
                        "Behavior",
                        (),
                        {
                            "await_termination": type(
                                "BehaviorFlag", (), {"no_warn": await_termination}
                            )()
                        },
                    )()
                },
            )(),
            "env_var": lambda name, default: (env_values or {}).get(name, default),
            "location_clause": lambda: "",
            "model": type("Model", (), {"refs": refs or [], "sources": sources or []})(),
            "ref": lambda name, **kwargs: f"analytics.{name}",
            "source": lambda schema, name: f"{schema}.{name}",
            "python__partitionedBy_clause": lambda: (
                '  writer = writer.partitionedBy(days("ingest_loaded_by"))'
                if partition_by == ["days(ingest_loaded_by)"]
                else ""
            ),
            "python__location_clause": python_location_clause,
            "python__tblproperties_clause": lambda: (
                '  writer = writer.tableProperty("owner", "analytics")'
                if tblproperties == {"owner": "analytics"}
                else ""
            ),
            "return": lambda value: value,
            "spark__escape_single_quotes": lambda value: value.replace("'", "\\'"),
        }
    )
    macro = getattr(template.module, macro_name)
    compiled_code = compiled_code_override or (
        "def model(dbt, spark):\n    return spark.readStream.table('source')"
        if macro_name == "py_stream_table"
        else "select 1"
    )
    return macro(compiled_code, "analytics.stream", target_exists)


def test_streaming_materialization_template_parses():
    Environment(extensions=["jinja2.ext.do"]).parse(_jinja_source())


def test_streaming_materialization_is_local_session_only():
    source = _source()

    assert "supported_languages=['sql', 'python']" in source
    assert "submission_method='spark_session_based_cluster'" in source
    assert "statement('main', language=execution_language)" in source
    assert "sql_stream_table(compiled_code, target_relation" in source


@pytest.mark.parametrize("language", ["sql", "python"])
@pytest.mark.parametrize("submission_method", [None, "job_cluster"])
def test_streaming_materialization_rejects_submission_before_hooks(language, submission_method):
    materialize, events = _materialization({"submission_method": submission_method}, language)

    with pytest.raises(_CompilerError, match="spark_session_based_cluster"):
        materialize()

    events.run_hooks.assert_not_called()
    events.statement.assert_not_called()


@pytest.mark.parametrize("language", ["sql", "python"])
@pytest.mark.parametrize("old_relation", [None, "analytics.stream"])
@pytest.mark.parametrize(
    "invalid",
    [
        {"read_stream_options": {"unknown": "1"}},
        {"read_stream_options": ["invalid"]},
        {"read_stream_options": {1: "1"}},
        {"read_stream_options": {"startSnapshotId": 1}},
        {"read_stream_options": {"streamingSkipDeleteSnapshots": "yes"}},
        {"write_stream_options": {"fanout-enabled": True}},
        {"write_stream_options": ["invalid"]},
        {"write_stream_options": {1: "invalid"}},
        {"write_stream_options": {"unknown": "1"}},
        {"stream_options": {}},
        {"file_format": "delta", "write_stream_options": {"fanout-enabled": "true"}},
    ],
)
def test_invalid_stream_options_fail_before_side_effects(language, old_relation, invalid):
    materialize, events = _materialization(
        {"submission_method": "spark_session_based_cluster", **invalid}, language, old_relation
    )

    with pytest.raises(_CompilerError):
        materialize()

    events.run_hooks.assert_not_called()
    events.check_partition_sync.assert_not_called()
    events.sync_tblproperties.assert_not_called()
    events.statement.assert_not_called()


def test_empty_write_stream_options_are_accepted_for_non_iceberg_sink():
    assert (
        _write_stream_options({"file_format": "delta", "write_stream_options": {}}).strip() == ""
    )


def test_write_stream_options_preserve_arbitrary_strings():
    option = 'snapshot-property.a"\\b'
    value = 'quoted "value" and \\ path\nnext line'
    rendered = _write_stream_options({"write_stream_options": {option: value}})
    writer = mock.MagicMock()
    exec("writer" + rendered, {"writer": writer, "json": json})
    writer.option.assert_called_once_with(option, value)


@pytest.mark.parametrize("macro_name", ["py_stream_table", "sql_stream_table"])
@pytest.mark.parametrize("output_type", ["non_dataframe", "batch"])
def test_streaming_materialization_rejects_invalid_output(macro_name, output_type):
    dataframe_type = type("DataFrame", (), {})
    output = object() if output_type == "non_dataframe" else dataframe_type()
    if output_type == "batch":
        output.isStreaming = False
    pyspark = SimpleNamespace(
        sql=SimpleNamespace(dataframe=SimpleNamespace(DataFrame=dataframe_type))
    )
    spark = mock.MagicMock()
    spark.streams.active = []
    spark.readStream.table.return_value = output
    spark.sql.return_value = output

    with mock.patch.dict(sys.modules, {"pyspark": pyspark}):
        with pytest.raises(TypeError, match="supported type|streaming PySpark DataFrame"):
            exec(
                compile(_render_stream_table(macro_name), f"{macro_name}.py", "exec"),
                {"spark": spark, "dbtObj": mock.Mock()},
            )
    spark.createDataFrame.assert_not_called()


@pytest.mark.parametrize("macro_name", ["py_stream_table", "sql_stream_table"])
def test_missing_target_is_created_with_schema_before_start(macro_name):
    dataframe_type = type("DataFrame", (), {})
    df = dataframe_type()
    df.isStreaming = True
    df.schema = mock.sentinel.schema
    df.writeStream = mock.MagicMock()
    spark = mock.MagicMock()
    spark.streams.active = []
    spark.readStream.table.return_value = df
    spark.sql.return_value = df
    target_writer = spark.createDataFrame.return_value.writeTo.return_value.using.return_value
    target_writer.tableProperty.return_value = target_writer
    events = mock.Mock()
    events.attach_mock(target_writer, "target")
    events.attach_mock(df.writeStream, "stream")
    functions = SimpleNamespace(
        **{name: mock.Mock() for name in ("years", "months", "days", "hours", "bucket")}
    )
    pyspark = SimpleNamespace(
        sql=SimpleNamespace(
            dataframe=SimpleNamespace(DataFrame=dataframe_type), functions=functions
        )
    )
    with mock.patch.dict(sys.modules, {"pyspark": pyspark, "pyspark.sql": pyspark.sql}):
        exec(
            compile(
                _render_stream_table(macro_name, location_root="/mnt/root"),
                f"{macro_name}.py",
                "exec",
            ),
            {"spark": spark, "dbtObj": mock.Mock()},
        )
    spark.createDataFrame.assert_called_once_with([], df.schema)
    spark.createDataFrame.return_value.writeTo.assert_called_once_with("analytics.stream")
    spark.createDataFrame.return_value.writeTo.return_value.using.assert_called_once_with(
        "iceberg"
    )
    target_writer.tableProperty.assert_called_once_with("location", "/mnt/root/stream")
    assert events.mock_calls.index(mock.call.target.create()) < events.mock_calls.index(
        mock.call.stream.queryName("analytics.stream")
    )


def test_streaming_materialization_reuses_active_query_before_model_execution():
    source = _source()

    active_query_guard = source.index("active_query = next(")
    model_execution = source.index("df = model(dbt, spark)")

    assert active_query_guard < model_execution
    assert "skipping startup" in source
    assert "Changed write_stream_options and read_stream_options" in source


@pytest.mark.parametrize("macro_name", ["py_stream_table", "sql_stream_table"])
def test_reuse_reports_code_and_options_require_external_restart(macro_name, capsys):
    query = mock.Mock()
    query.name = "analytics.stream"
    spark = mock.MagicMock()
    spark.streams.active = [query]
    with mock.patch.dict(sys.modules, {"pyspark": SimpleNamespace()}):
        exec(
            compile(_render_stream_table(macro_name), f"{macro_name}.py", "exec"), {"spark": spark}
        )
    message = capsys.readouterr().out
    assert "model code" in message
    assert "read_stream_options" in message
    assert "write_stream_options" in message
    assert "restart" in message
    spark.readStream.table.assert_not_called()
    spark.sql.assert_not_called()
    spark.createDataFrame.assert_not_called()
    query.stop.assert_not_called()


@pytest.mark.parametrize("macro_name", ["py_stream_table", "sql_stream_table"])
def test_external_stop_allows_restart_with_same_checkpoint(macro_name):
    dataframe_type = type("DataFrame", (), {})
    df = dataframe_type()
    df.isStreaming = True
    df.writeStream = mock.MagicMock()
    query = mock.Mock()
    query.name = "analytics.stream"
    writer = df.writeStream.queryName.return_value.option.return_value.trigger.return_value
    writer.toTable.return_value = query
    spark = mock.MagicMock()
    spark.streams.active = []
    spark.readStream.table.return_value = df
    spark.sql.return_value = df
    pyspark = SimpleNamespace(
        sql=SimpleNamespace(dataframe=SimpleNamespace(DataFrame=dataframe_type))
    )
    rendered = _render_stream_table(
        macro_name,
        location_root="/mnt/root",
        target_exists=True,
        config_overrides={"checkpoint_basedir": "/checkpoints"},
    )
    with mock.patch.dict(sys.modules, {"pyspark": pyspark}):
        exec(compile(rendered, "stream.py", "exec"), {"spark": spark, "dbtObj": mock.Mock()})
        spark.streams.active = [query]
        exec(compile(rendered, "stream.py", "exec"), {"spark": spark, "dbtObj": mock.Mock()})
        writer.toTable.assert_called_once_with("analytics.stream")
        query.stop.assert_not_called()
        query.stop()
        spark.streams.active = []
        exec(compile(rendered, "stream.py", "exec"), {"spark": spark, "dbtObj": mock.Mock()})
    assert writer.toTable.call_count == 2
    spark.createDataFrame.assert_not_called()
    target_writer = spark.createDataFrame.return_value.writeTo.return_value.using.return_value
    target_writer.tableProperty.assert_not_called()
    assert df.writeStream.queryName.return_value.option.call_args_list == [
        mock.call("checkpointLocation", "/checkpoints/analytics.stream"),
        mock.call("checkpointLocation", "/checkpoints/analytics.stream"),
    ]
    query.stop.assert_called_once_with()


def test_streaming_materialization_creates_v2_sink_and_syncs_metadata():
    source = _source()

    assert "spark.createDataFrame([], {{ dataframe }}.schema).writeTo(target_name)" in source
    assert "spark__python_string_literal(config.get('file_format') or 'iceberg')" in source
    assert "python__partitionedBy_clause" in source
    assert "python__tblproperties_clause" in source
    assert "adapter.check_partition_sync" in source
    assert "sync_tblproperties" in source
    assert "persist_docs(target_relation, model)" in source


@pytest.mark.parametrize("language", ["sql", "python"])
@pytest.mark.parametrize("active", [False, True])
@pytest.mark.parametrize(
    "file_format,expected_format",
    [(None, None), ("iceberg", "iceberg"), ("delta", "delta")],
)
def test_existing_target_metadata_is_synchronized(language, active, file_format, expected_format):
    dataframe_type = type("DataFrame", (), {})
    df = dataframe_type()
    df.isStreaming = True
    df.writeStream = mock.MagicMock()
    spark = mock.MagicMock()
    query = mock.Mock()
    query.name = "analytics.stream"
    spark.streams.active = [query] if active else []
    spark.readStream.table.return_value = df
    spark.sql.return_value = df
    config = {
        "submission_method": "spark_session_based_cluster",
        "tblproperties": {"owner": "team"},
    }
    if file_format is not None:
        config["file_format"] = file_format
    materialize, events = _materialization(
        config,
        language,
        old_relation="analytics.stream",
        compiled_code=(
            "select 1"
            if language == "sql"
            else "def model(dbt, spark):\n    return spark.readStream.table('source')"
        ),
    )

    def execute_statement(name, language, code):
        exec(compile(code, "stream.py", "exec"), {"spark": spark, "dbtObj": mock.Mock()})
        return ""

    events.statement.side_effect = execute_statement
    pyspark = SimpleNamespace(
        sql=SimpleNamespace(dataframe=SimpleNamespace(DataFrame=dataframe_type))
    )
    with mock.patch.dict(sys.modules, {"pyspark": pyspark}):
        materialize()
    assert df.writeStream.queryName.call_count == int(not active)
    names = [call[0] for call in events.mock_calls]
    assert names == [
        "run_hooks",
        "check_partition_sync",
        "sync_tblproperties",
        "statement",
        "apply_grants",
        "persist_docs",
        "persist_constraints",
        "run_hooks",
    ]
    events.check_partition_sync.assert_called_once_with("analytics.stream", expected_format, None)
    events.sync_tblproperties.assert_called_once_with("analytics.stream", {"owner": "team"})


@pytest.mark.parametrize(
    "operation",
    [
        "check_partition_sync",
        "sync_tblproperties",
        "apply_grants",
        "persist_docs",
        "persist_constraints",
    ],
)
def test_existing_target_metadata_errors_propagate(operation):
    materialize, events = _materialization(
        {"submission_method": "spark_session_based_cluster"}, old_relation="analytics.stream"
    )
    getattr(events, operation).side_effect = RuntimeError("metadata failed")
    with pytest.raises(RuntimeError, match="metadata failed"):
        materialize()
    assert events.run_hooks.call_count == 1


@pytest.mark.parametrize("macro_name", ["py_stream_table", "sql_stream_table"])
@pytest.mark.parametrize("await_termination", [False, True])
def test_streaming_materialization_preserves_runtime_dataframe_name(macro_name, await_termination):
    rendered = _render_stream_table(macro_name, await_termination)

    compile(rendered, f"{macro_name}.py", "exec")

    assert "isinstance(df, pyspark.sql.dataframe.DataFrame)" in rendered
    assert "spark.createDataFrame([], df.schema)" in rendered
    assert "df.writeStream" in rendered
    assert f"if {await_termination}:" in rendered
    assert "BehaviorFlag" not in rendered


@pytest.mark.parametrize("macro_name", ["py_stream_table", "sql_stream_table"])
def test_streaming_materialization_uses_python_location_property(macro_name):
    rendered = _render_stream_table(macro_name, location_root="/mnt/root")

    compile(rendered, f"{macro_name}.py", "exec")

    assert 'target_location = "/mnt/root/stream"' in rendered
    assert 'writer = writer.tableProperty("location", target_location)' in rendered
    assert 'writer = writer.option("path",' not in rendered
    assert '.split("\'")' not in rendered


@pytest.mark.parametrize("macro_name", ["py_stream_table", "sql_stream_table"])
def test_streaming_materialization_requires_location_for_new_targets(macro_name):
    with pytest.raises(_CompilerError, match="location_root is required"):
        _render_stream_table(macro_name, require_location_root=True)


@pytest.mark.parametrize("macro_name", ["py_stream_table", "sql_stream_table"])
def test_streaming_materialization_quotes_partition_transform_columns(macro_name):
    rendered = _render_stream_table(macro_name, partition_by=["days(ingest_loaded_by)"])

    compile(rendered, f"{macro_name}.py", "exec")

    assert 'writer = writer.partitionedBy(days("ingest_loaded_by"))' in rendered
    assert "days(ingest_loaded_by)" not in rendered


@pytest.mark.parametrize("macro_name", ["py_stream_table", "sql_stream_table"])
@pytest.mark.parametrize("modern", [False, True])
@pytest.mark.parametrize("target_exists, active", [(False, False), (True, False), (True, True)])
def test_streaming_partition_function_compatibility(macro_name, modern, target_exists, active):
    names = ("years", "months", "days", "hours", "bucket")
    functions = SimpleNamespace(**{name: mock.Mock(return_value=name) for name in names})
    if modern:
        functions.partitioning = SimpleNamespace(
            **{name: mock.Mock(return_value=name) for name in names}
        )
        for name in names:
            getattr(functions, name).side_effect = AssertionError(
                f"Deprecated {name} helper called"
            )
    selected = functions.partitioning if modern else functions
    dataframe_type = type("DataFrame", (), {})
    df = dataframe_type()
    df.schema = mock.sentinel.schema
    df.isStreaming = True
    df.writeStream = mock.MagicMock()
    query = mock.Mock(name="query")
    query.name = "analytics.stream"
    spark = mock.MagicMock()
    spark.streams.active = [query] if active else []
    spark.readStream.table.return_value = df
    spark.sql.return_value = df
    pyspark = SimpleNamespace(
        sql=SimpleNamespace(
            dataframe=SimpleNamespace(DataFrame=dataframe_type), functions=functions
        )
    )
    rendered = _render_stream_table(
        macro_name, partition_by=["days(ingest_loaded_by)"], target_exists=target_exists
    )
    namespace = {"spark": spark, "dbtObj": mock.Mock()}
    with mock.patch.dict(
        sys.modules,
        {
            "pyspark": pyspark,
            "pyspark.sql": pyspark.sql,
            "pyspark.sql.functions": functions,
        },
    ):
        with warnings.catch_warnings():
            warnings.simplefilter("error", FutureWarning)
            exec(compile(rendered, f"{macro_name}.py", "exec"), namespace)
    if not target_exists and not active:
        selected.days.assert_called_once_with("ingest_loaded_by")
        for name in names:
            assert namespace[name] is getattr(selected, name)
        spark.createDataFrame.assert_called_once_with([], df.schema)
    else:
        spark.createDataFrame.assert_not_called()
        for name in names:
            getattr(selected, name).assert_not_called()
    if modern:
        for name in names:
            getattr(functions, name).assert_not_called()
    if active:
        spark.readStream.table.assert_not_called()
        spark.sql.assert_not_called()


@pytest.mark.parametrize("macro_name", ["py_stream_table", "sql_stream_table"])
def test_streaming_materialization_indents_shared_writer_helpers(macro_name):
    rendered = _render_stream_table(
        macro_name,
        partition_by=["days(ingest_loaded_by)"],
        tblproperties={"owner": "analytics"},
    )

    compile(rendered, f"{macro_name}.py", "exec")

    assert '        writer = writer.partitionedBy(days("ingest_loaded_by"))' in rendered
    assert '        writer = writer.tableProperty("owner", "analytics")' in rendered


@pytest.mark.parametrize("macro_name", ["py_stream_table", "sql_stream_table"])
def test_streaming_materialization_applies_read_stream_options_before_table(macro_name):
    rendered = _render_stream_table(macro_name, read_stream_options={"startSnapshotId": "12345"})

    compile(rendered, f"{macro_name}.py", "exec")

    option = next(
        line.strip() for line in rendered.splitlines() if "reader = reader.option(" in line
    )
    assert call_arguments(rendered, "option", "reader")[0][0] == ("startSnapshotId", "12345")
    table = "reader.table("
    assert option in rendered
    assert rendered.index(option) < rendered.index(table)


def test_python_managed_reads_apply_options_but_direct_reads_do_not():
    dataframe_type = type("DataFrame", (), {})
    df = dataframe_type()
    df.isStreaming = True
    df.writeStream = mock.MagicMock()
    spark = mock.MagicMock()
    spark.streams.active = []
    reader = spark.readStream
    reader.option.return_value.table.return_value = df
    reader.format.return_value.load.return_value = df

    def dbt_obj(loader):
        return SimpleNamespace(
            ref=lambda name: loader(name),
            source=lambda schema, name: loader(f"{schema}.{name}"),
        )

    code = (
        "def model(dbt, spark):\n"
        "    dbt.ref('events')\n"
        "    dbt.source('raw', 'clicks')\n"
        "    return spark.readStream.format('rate').load()\n"
    )
    rendered = _render_stream_table(
        "py_stream_table",
        read_stream_options={"startSnapshotId": "123"},
        target_exists=True,
        compiled_code_override=code,
    )
    pyspark = SimpleNamespace(
        sql=SimpleNamespace(dataframe=SimpleNamespace(DataFrame=dataframe_type))
    )
    with mock.patch.dict(sys.modules, {"pyspark": pyspark}):
        exec(compile(rendered, "python_stream.py", "exec"), {"spark": spark, "dbtObj": dbt_obj})
    assert reader.option.call_args_list == [mock.call("startSnapshotId", "123")] * 2
    assert reader.option.return_value.table.call_args_list == [
        mock.call("events"),
        mock.call("raw.clicks"),
    ]
    reader.format.assert_called_once_with("rate")
    reader.format.return_value.option.assert_not_called()


def test_sql_refs_and_sources_are_loaded_and_rewritten():
    dataframe_type = type("DataFrame", (), {})
    df = dataframe_type()
    df.isStreaming = True
    df.writeStream = mock.MagicMock()
    spark = mock.MagicMock()
    spark.streams.active = []
    spark.sql.return_value = df
    rendered = _render_stream_table(
        "sql_stream_table",
        target_exists=True,
        refs=[{"name": "events"}],
        sources=[["raw", "clicks"]],
        compiled_code_override="select * from analytics.events e join raw.clicks c on e.id = c.id",
    )
    pyspark = SimpleNamespace(
        sql=SimpleNamespace(dataframe=SimpleNamespace(DataFrame=dataframe_type))
    )
    with mock.patch.dict(sys.modules, {"pyspark": pyspark}):
        exec(compile(rendered, "sql_stream.py", "exec"), {"spark": spark})
    assert spark.readStream.table.call_args_list == [
        mock.call("analytics.events"),
        mock.call("raw.clicks"),
    ]
    sql = spark.sql.call_args.args[0]
    assert "FROM __dbt_stream_input_0 AS e" in sql
    assert "JOIN __dbt_stream_input_1 AS c" in sql


@pytest.mark.parametrize(
    ("macro_name", "reader_indent"),
    [("py_stream_table", "        "), ("sql_stream_table", "        ")],
)
def test_streaming_materialization_renders_read_stream_options_on_separate_lines(
    macro_name, reader_indent
):
    read_stream_options = {
        "split-size": "8388608",
        "streaming-skip-delete-snapshots": "true",
        "startingVersion": "latest",
    }
    rendered = _render_stream_table(macro_name, read_stream_options=read_stream_options)

    compile(rendered, f"{macro_name}.py", "exec")

    calls = call_arguments(rendered, "option", "reader")
    assert [args for args, _ in calls] == list(read_stream_options.items())
    assert len({line for _, line in calls}) == len(read_stream_options)
    assert all(
        rendered.splitlines()[line - 1].startswith(reader_indent + "reader =") for _, line in calls
    )


def test_streaming_materialization_only_waits_when_configured():
    source = _source()

    assert "adapter.behavior.await_termination.no_warn" in source
    assert "if {{ await_termination }}:" in source
    assert "active_query.awaitTermination()" in source


@pytest.mark.parametrize("macro_name", ["py_stream_table", "sql_stream_table"])
@pytest.mark.parametrize("active", [False, True])
@pytest.mark.parametrize(
    "flag, override, expected",
    [(False, None, False), (True, None, True), (True, False, False), (False, True, True)],
)
def test_streaming_wait_precedence(macro_name, active, flag, override, expected):
    query = mock.Mock()
    query.name = "analytics.stream"
    dataframe_type = type("DataFrame", (), {})
    df = dataframe_type()
    df.isStreaming = True
    df.writeStream = mock.MagicMock()
    df.writeStream.queryName.return_value.option.return_value.trigger.return_value.toTable.return_value = (
        query
    )
    spark = mock.MagicMock()
    spark.streams.active = [query] if active else []
    spark.readStream.table.return_value = df
    spark.sql.return_value = df
    pyspark = SimpleNamespace(
        sql=SimpleNamespace(dataframe=SimpleNamespace(DataFrame=dataframe_type))
    )
    rendered = _render_stream_table(
        macro_name,
        await_termination=flag,
        target_exists=True,
        config_overrides={"await_termination": override},
    )
    with mock.patch.dict(sys.modules, {"pyspark": pyspark}):
        exec(
            compile(rendered, f"{macro_name}.py", "exec"), {"spark": spark, "dbtObj": mock.Mock()}
        )
    assert query.awaitTermination.call_count == int(expected)


@pytest.mark.parametrize("macro_name", ["py_stream_table", "sql_stream_table"])
@pytest.mark.parametrize(
    "overrides, env_values, checkpoint, trigger",
    [
        ({}, {}, "tmp/dbt-streaming-checkpoints", "60 seconds"),
        (
            {},
            {"DBT_STREAMING_CHECKPOINT_BASEDIR": "/env", "DBT_STREAMING_TRIGGER": "5 seconds"},
            "/env",
            "5 seconds",
        ),
        (
            {"checkpoint_basedir": "/model", "trigger": "1 second"},
            {"DBT_STREAMING_CHECKPOINT_BASEDIR": "/env", "DBT_STREAMING_TRIGGER": "5 seconds"},
            "/model",
            "1 second",
        ),
    ],
)
def test_streaming_checkpoint_and_trigger_precedence(
    macro_name, overrides, env_values, checkpoint, trigger
):
    dataframe_type = type("DataFrame", (), {})
    df = dataframe_type()
    df.isStreaming = True
    df.writeStream = mock.MagicMock()
    spark = mock.MagicMock()
    spark.streams.active = []
    spark.readStream.table.return_value = df
    spark.sql.return_value = df
    pyspark = SimpleNamespace(
        sql=SimpleNamespace(dataframe=SimpleNamespace(DataFrame=dataframe_type))
    )
    rendered = _render_stream_table(
        macro_name, target_exists=True, config_overrides=overrides, env_values=env_values
    )
    with mock.patch.dict(sys.modules, {"pyspark": pyspark}):
        exec(
            compile(rendered, f"{macro_name}.py", "exec"), {"spark": spark, "dbtObj": mock.Mock()}
        )
    df.writeStream.queryName.assert_called_once_with("analytics.stream")
    named = df.writeStream.queryName.return_value
    named.option.assert_called_once_with("checkpointLocation", f"{checkpoint}/analytics.stream")
    named.option.return_value.trigger.assert_called_once_with(processingTime=trigger)


def test_write_stream_options_render_on_data_stream_writer():
    rendered = _write_stream_options(
        {
            "file_format": "iceberg",
            "write_stream_options": {
                "fanout-enabled": "true",
                "check-nullability": "true",
                "check-ordering": "false",
                "snapshot-property.app-id": "my_supervisor_v1",
            },
        }
    )

    assert ("fanout-enabled", "true") in [args for args, _ in call_arguments(rendered, "option")]
    assert ("check-nullability", "true") in [
        args for args, _ in call_arguments(rendered, "option")
    ]
    assert ("check-ordering", "false") in [args for args, _ in call_arguments(rendered, "option")]
    assert ("snapshot-property.app-id", "my_supervisor_v1") in [
        args for args, _ in call_arguments(rendered, "option")
    ]
    writer_start = _source().index("{{ dataframe }}.writeStream")
    assert _source().index("spark__write_stream_options_clause", writer_start) > writer_start


@pytest.mark.parametrize(
    "config, message",
    [
        ({"file_format": "delta", "write_stream_options": {"fanout-enabled": "true"}}, "iceberg"),
        ({"file_format": "iceberg", "write_stream_options": ["fanout-enabled"]}, "dictionary"),
        ({"file_format": "iceberg", "write_stream_options": {"fanout-enabled": True}}, "true"),
        (
            {"file_format": "iceberg", "write_stream_options": {"snapshot-property.": "value"}},
            "Unsupported",
        ),
        ({"file_format": "iceberg", "write_stream_options": {"unknown": "value"}}, "Unsupported"),
        ({"file_format": "iceberg", "write_stream_options": {1: "value"}}, "keys must be strings"),
    ],
)
def test_write_stream_options_reject_invalid_configuration(config, message):
    with pytest.raises(_CompilerError, match=message):
        _write_stream_options(config)


def test_stream_options_requires_renamed_configuration():
    with pytest.raises(_CompilerError, match="write_stream_options"):
        _write_stream_options({"stream_options": {"fanout-enabled": "true"}})


def test_read_stream_options_render_on_data_stream_reader():
    rendered = _read_stream_options(
        {
            "read_stream_options": {
                "stream-from-timestamp": "1628000000000",
                "startSnapshotId": "12345",
                "startingVersion": "latest",
                "streamingSkipDeleteSnapshots": "true",
                "streaming-max-rows-per-micro-batch": "500",
            }
        }
    )

    assert ("stream-from-timestamp", "1628000000000") in [
        args for args, _ in call_arguments(rendered, "option", "reader")
    ]
    assert ("startSnapshotId", "12345") in [
        args for args, _ in call_arguments(rendered, "option", "reader")
    ]
    assert ("startingVersion", "latest") in [
        args for args, _ in call_arguments(rendered, "option", "reader")
    ]
    assert ("streamingSkipDeleteSnapshots", "true") in [
        args for args, _ in call_arguments(rendered, "option", "reader")
    ]
    assert ("streaming-max-rows-per-micro-batch", "500") in [
        args for args, _ in call_arguments(rendered, "option", "reader")
    ]


@pytest.mark.parametrize(
    "config, message",
    [
        ({"read_stream_options": ["startSnapshotId"]}, "dictionary"),
        ({"read_stream_options": {"unknown": "1"}}, "Unsupported"),
        ({"read_stream_options": {1: "1"}}, "keys must be strings"),
        ({"read_stream_options": {"start-snapshot-id": 1}}, "string value"),
        ({"read_stream_options": {"start-snapshot-id": "latest"}}, "numeric"),
        ({"read_stream_options": {"startingVersion": "invalid"}}, "latest"),
        ({"read_stream_options": {"streaming-skip-delete-snapshots": "yes"}}, "true"),
    ],
)
def test_read_stream_options_reject_invalid_configuration(config, message):
    with pytest.raises(_CompilerError, match=message):
        _read_stream_options(config)


def test_rewrite_streaming_sql_replaces_only_table_references():
    sql = """
        -- analytics.events must stay in this comment
        select event_id, 'analytics.events' as source_name
        from analytics.events as events
        join raw.clicks as clicks on events.event_id = clicks.event_id
    """

    rewritten = rewrite_streaming_sql(
        sql,
        {
            "analytics.events": "__dbt_stream_input_0",
            "raw.clicks": "__dbt_stream_input_1",
        },
    )

    assert "FROM __dbt_stream_input_0 AS events" in rewritten
    assert "JOIN __dbt_stream_input_1 AS clicks" in rewritten
    assert "'analytics.events' AS source_name" in rewritten
    assert "analytics.events must stay in this comment" in rewritten


def test_rewrite_streaming_sql_rejects_unmatched_input():
    with pytest.raises(RuntimeError, match="did not reference"):
        rewrite_streaming_sql("select * from analytics.events", {"raw.clicks": "input"})


def test_rewrite_streaming_sql_reports_parse_error():
    with pytest.raises(RuntimeError, match="Unable to parse SQL streaming model"):
        rewrite_streaming_sql("select * from (", {"raw.clicks": "input"})


def test_rewrite_streaming_sql_preserves_ctes_and_quoted_relation_aliases():
    rewritten = rewrite_streaming_sql(
        """
        with events as (
            select * from `analytics`.`raw events` as source_events
        )
        select * from events
        """,
        {"`analytics`.`raw events`": "__dbt_stream_input_0"},
    )

    assert "WITH events AS (SELECT * FROM __dbt_stream_input_0 AS source_events)" in rewritten
    assert "SELECT * FROM events" in rewritten


def test_streaming_creation_options_preserve_quoted_text():
    from tests.unit.quote_rendering import macro_module

    value = 'say "hello" café😀'
    module = macro_module(
        "materializations/streaming.sql",
        {
            "options": {'custom"key': value},
            "file_format": "iceberg",
            "read_stream_options": {},
            "write_stream_options": {},
        },
        python__partitionedBy_clause=lambda: "",
        python__location_clause=lambda: "",
        python__tblproperties_clause=lambda: "",
        env_var=lambda name, default: default,
    )
    rendered = module.start_stream("df", False)
    compile(rendered, "<stream>", "exec")

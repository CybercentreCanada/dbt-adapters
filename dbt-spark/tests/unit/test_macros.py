from tests.unit.quote_rendering import assignment_value
import unittest
from unittest import mock
import re
import sys
import warnings
from pathlib import Path
from types import SimpleNamespace
from jinja2 import Environment, FileSystemLoader


class TestSparkMacros(unittest.TestCase):
    def setUp(self):
        self.jinja_env = Environment(
            loader=FileSystemLoader("src/dbt/include/spark/macros"),
            extensions=[
                "jinja2.ext.do",
            ],
        )

        self.config = {}
        from tests.unit.quote_rendering import utility_macros

        self.default_context = {
            "validation": mock.Mock(),
            "model": mock.Mock(),
            "exceptions": mock.Mock(),
            "config": mock.Mock(),
            "adapter": mock.Mock(),
            "return": lambda r: r,
            "spark__filtered_tblproperties": lambda props: props if props else None,
            "spark__escape_single_quotes": lambda expr: expr,
        }
        self.default_context.update(utility_macros())
        from dbt.adapters.spark import SparkAdapter

        self.default_context["adapter"].python_partition_spec = object.__new__(
            SparkAdapter
        ).python_partition_spec
        self.default_context["adapter"].relation_identifier = object.__new__(
            SparkAdapter
        ).relation_identifier
        self.default_context["config"].get = lambda key, default=None, **kwargs: self.config.get(
            key, default
        )
        self.default_context["adapter"].behavior.require_location_root = False
        self.default_context["adapter"].quote = lambda name: "`" + name.replace("`", "``") + "`"

    def __get_template(self, template_filename):
        return self.jinja_env.get_template(template_filename, globals=self.default_context)

    def __run_macro(self, template, name, temporary, relation, sql):
        self.default_context["model"].alias = relation

        def dispatch(macro_name, macro_namespace=None, packages=None):
            return getattr(template.module, f"spark__{macro_name}")

        self.default_context["adapter"].dispatch = dispatch

        value = getattr(template.module, name)(temporary, relation, sql)
        return re.sub(r"\s\s+", " ", value)

    def __render_location_clause(
        self,
        language,
        *,
        root_present=False,
        location_root=None,
        require_location_root=False,
        model_alias="my_table",
        file_format="iceberg",
        target_relation=None,
    ):
        if root_present:
            self.config["location_root"] = location_root
        else:
            self.config.pop("location_root", None)
        self.config["file_format"] = file_format
        self.default_context["adapter"].behavior.require_location_root = require_location_root
        self.default_context["model"] = {"alias": model_alias}

        def raise_compiler_error(message):
            raise RuntimeError(message)

        self.default_context["exceptions"].raise_compiler_error.side_effect = raise_compiler_error
        template = self.__get_template("adapters.sql")
        if language == "sql":
            return template.module.spark__location_clause().strip()
        if language == "python":
            return template.module.python__location_clause(target_relation).strip()
        raise ValueError(f"Unsupported location helper language: {language}")

    def test_macros_load(self):
        self.jinja_env.get_template("adapters.sql")

    def test_table_rejects_streaming_only_options(self):
        source = (
            Path("src/dbt/include/spark/macros/materializations/table.sql")
            .read_text()
            .replace(
                "{% materialization table, adapter = 'spark', supported_languages=['sql', 'python'] %}",
                "{% macro table() %}",
            )
            .replace("{% endmaterialization %}", "{% endmacro %}")
        )
        environment = Environment(extensions=["jinja2.ext.do"])
        template = environment.from_string(source)

        def raise_compiler_error(message):
            raise ValueError(message)

        template.globals.update(
            {
                "config": type(
                    "Config",
                    (),
                    {
                        "get": lambda _, key, default=None, **kwargs: (
                            {"fanout-enabled": "true"}
                            if key == "write_stream_options"
                            else default
                        )
                    },
                )(),
                "exceptions": type(
                    "Exceptions", (), {"raise_compiler_error": staticmethod(raise_compiler_error)}
                )(),
                "spark__validate_streaming_options_config": lambda materialization: raise_compiler_error(
                    "'write_stream_options' is only supported for materialized='streaming'; "
                    f"remove it from this {materialization} model."
                ),
            }
        )

        with self.assertRaisesRegex(ValueError, "materialized='streaming'"):
            template.module.table()

    def test_clone_rejects_streaming_only_options_before_noop(self):
        source = (
            Path("src/dbt/include/spark/macros/materializations/clone.sql")
            .read_text()
            .replace(
                "{%- materialization clone, adapter='spark' -%}",
                "{% macro clone() %}",
            )
            .replace("{%- endmaterialization -%}", "{% endmacro %}")
        )
        template = Environment(extensions=["jinja2.ext.do"]).from_string(source)
        self.config["read_stream_options"] = {}
        self.default_context["exceptions"].raise_compiler_error.side_effect = lambda message: (
            _ for _ in ()
        ).throw(ValueError(message))
        guard = self.__get_template("adapters.sql").module.spark__validate_streaming_options_config
        template.globals.update(
            {"spark__validate_streaming_options_config": guard, "defer_relation": None}
        )
        with self.assertRaisesRegex(ValueError, "materialized='streaming'"):
            template.module.clone()

    def test_seed_and_function_reject_streaming_only_options(self):
        guard = self.__get_template("adapters.sql").module.spark__validate_streaming_options_config
        self.config["write_stream_options"] = {}
        self.default_context["exceptions"].raise_compiler_error.side_effect = lambda message: (
            _ for _ in ()
        ).throw(ValueError(message))
        seed = self.jinja_env.get_template(
            "materializations/seed.sql",
            globals={"spark__validate_streaming_options_config": guard},
        )
        source = (
            Path("src/dbt/include/spark/macros/materializations/functions.sql")
            .read_text()
            .replace(
                "{% materialization function, adapter='spark', supported_languages=['sql', 'python'] %}",
                "{% macro function() %}",
            )
            .replace("{% endmaterialization %}", "{% endmacro %}")
        )
        function = Environment(extensions=["jinja2.ext.do"]).from_string(source)
        function.globals.update(
            {
                "spark__validate_streaming_options_config": guard,
                "adapter": SimpleNamespace(type=lambda: "spark"),
            }
        )
        for name, macro, args in (
            ("seed reset", seed.module.spark__reset_csv_table, ({}, False, None, None)),
            ("seed create", seed.module.spark__create_csv_table, ({}, None)),
            ("seed load", seed.module.spark__load_csv_rows, ({}, None)),
            ("function", function.module.function, ()),
        ):
            with (
                self.subTest(name=name),
                self.assertRaisesRegex(ValueError, "materialized='streaming'"),
            ):
                macro(*args)

    def test_macros_create_table_as(self):
        template = self.__get_template("adapters.sql")
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()

        self.assertEqual(sql, "create or replace table my_table using iceberg as select 1")

    def test_macros_create_table_as_file_format(self):
        template = self.__get_template("adapters.sql")

        self.config["file_format"] = "delta"
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(sql, "create or replace table my_table using delta as select 1")

        self.config["file_format"] = "hudi"
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(sql, "create table my_table using hudi as select 1")

    def test_macros_create_table_as_options(self):
        template = self.__get_template("adapters.sql")

        self.config["file_format"] = "delta"
        self.config["options"] = {"compression": "gzip"}
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(
            sql,
            "create or replace table my_table using delta options (`compression` 'gzip' ) as select 1",
        )

        self.config["file_format"] = "hudi"
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(
            sql, "create table my_table using hudi options (`compression` 'gzip' ) as select 1"
        )

    def test_macros_create_table_as_hudi_options(self):
        template = self.__get_template("adapters.sql")

        self.config["file_format"] = "hudi"
        self.config["unique_key"] = "id"
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1 as id"
        ).strip()
        self.assertEqual(
            sql, "create table my_table using hudi options (`primaryKey` 'id' ) as select 1 as id"
        )

        self.config["file_format"] = "hudi"
        self.config["unique_key"] = "id"
        self.config["options"] = {"primaryKey": "id"}
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1 as id"
        ).strip()
        self.assertEqual(
            sql, "create table my_table using hudi options (`primaryKey` 'id' ) as select 1 as id"
        )

        self.config["file_format"] = "hudi"
        self.config["unique_key"] = "uuid"
        self.config["options"] = {"primaryKey": "id"}
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1 as id"
        )
        self.assertIn("mock.raise_compiler_error()", sql)

    def test_macros_create_table_as_partition(self):
        template = self.__get_template("adapters.sql")

        self.config["partition_by"] = "partition_1"
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(
            sql,
            "create or replace table my_table using iceberg partitioned by (partition_1) as select 1",
        )

    def test_macros_create_table_as_partitions(self):
        template = self.__get_template("adapters.sql")

        self.config["partition_by"] = ["partition_1", "truncate(4, region_code)"]
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(
            sql,
            "create or replace table my_table using iceberg partitioned by (partition_1,truncate(4, region_code)) as select 1",
        )

    def test_macros_create_table_as_cluster(self):
        template = self.__get_template("adapters.sql")

        self.config["clustered_by"] = "cluster_1"
        self.config["buckets"] = "1"
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(
            sql,
            "create or replace table my_table using iceberg clustered by (cluster_1) into 1 buckets as select 1",
        )

    def test_macros_create_table_as_clusters(self):
        template = self.__get_template("adapters.sql")

        self.config["clustered_by"] = ["cluster_1", "cluster_2"]
        self.config["buckets"] = "1"
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(
            sql,
            "create or replace table my_table using iceberg clustered by (cluster_1,cluster_2) into 1 buckets as select 1",
        )

    def test_macros_create_table_as_location(self):
        template = self.__get_template("adapters.sql")

        self.config["location_root"] = "/mnt/root"
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(
            sql,
            "create or replace table my_table using iceberg location '/mnt/root/my_table' as select 1",
        )

    def test_location_clause_preserves_configured_roots_under_both_flag_values(self):
        roots = {
            "/mnt/root": "/mnt/root/my_table",
            "": "/my_table",
            "/mnt/root/": "/mnt/root//my_table",
        }
        for language in ("sql", "python"):
            for require_location_root in (False, True):
                for location_root, expected in roots.items():
                    with self.subTest(
                        language=language,
                        require_location_root=require_location_root,
                        location_root=location_root,
                    ):
                        rendered = self.__render_location_clause(
                            language,
                            root_present=True,
                            location_root=location_root,
                            require_location_root=require_location_root,
                        )
                        if language == "sql":
                            self.assertEqual(rendered, f"location '{expected}'")
                        else:
                            self.assertEqual(
                                assignment_value(rendered, "target_location"), f"{expected}"
                            )

    def test_python_location_clause(self):
        template = self.__get_template("adapters.sql")

        self.config["location_root"] = "/mnt/root"
        self.default_context["model"].alias = "my_table"
        python = template.module.python__location_clause()

        self.assertEqual(assignment_value(python, "target_location"), "/mnt/root/my_table")
        self.assertIn('writer = writer.tableProperty("location", target_location)', python)
        staging_relation = SimpleNamespace(identifier="my_table__dbt_tmp")
        staging = template.module.python__location_clause(staging_relation)
        self.assertEqual(
            assignment_value(staging, "target_location"), "/mnt/root/my_table__dbt_tmp"
        )
        microbatch_relation = SimpleNamespace(identifier="my_table__dbt_tmp_batch_1")
        microbatch = template.module.python__location_clause(microbatch_relation)
        self.assertEqual(
            assignment_value(microbatch, "target_location"), "/mnt/root/my_table__dbt_tmp_batch_1"
        )
        staging_by_name = template.module.python__location_clause(
            "catalog.schema.my_table__dbt_tmp"
        )
        self.assertEqual(
            assignment_value(staging_by_name, "target_location"), "/mnt/root/my_table__dbt_tmp"
        )
        custom_staging_relation = SimpleNamespace(identifier="custom_staging_table")
        custom_staging = template.module.python__location_clause(custom_staging_relation)
        self.assertEqual(
            assignment_value(custom_staging, "target_location"), "/mnt/root/custom_staging_table"
        )

    def test_python_location_clause_preserves_non_iceberg_option(self):
        self.config["location_root"] = "/mnt/root"
        self.default_context["model"].alias = "my_table"
        template = self.__get_template("adapters.sql")
        for file_format in ("delta", "parquet", "hudi"):
            self.config["file_format"] = file_format
            python = template.module.python__location_clause()
            self.assertIn('writer = writer.option("location", target_location)', python)
            self.assertNotIn('writer.tableProperty("location"', python)
        self.config["file_format"] = "iceberg"
        python = template.module.python__location_clause()
        self.assertIn('writer = writer.tableProperty("location", target_location)', python)
        self.config["location_root"] = None
        self.assertEqual(template.module.python__location_clause().strip(), "")

    def test_python_location_clause_requires_location_root_when_enabled(self):
        for root_present in (False, True):
            with self.subTest(root_present=root_present):
                with self.assertRaises(RuntimeError) as error:
                    self.__render_location_clause(
                        "python",
                        root_present=root_present,
                        location_root=None,
                        require_location_root=True,
                        model_alias="orders",
                    )

                self.assertIn("model 'orders'", str(error.exception))
                self.assertIn("Set location_root in your model config", str(error.exception))
                self.assertIn("disable the require_location_root flag", str(error.exception))

    def test_sql_location_clause_requires_location_root_when_enabled(self):
        for root_present in (False, True):
            with self.subTest(root_present=root_present):
                with self.assertRaises(RuntimeError) as error:
                    self.__render_location_clause(
                        "sql",
                        root_present=root_present,
                        location_root=None,
                        require_location_root=True,
                        model_alias="orders",
                    )

                self.assertIn("model 'orders'", str(error.exception))
                self.assertIn("Set location_root in your model config", str(error.exception))
                self.assertIn("disable the require_location_root flag", str(error.exception))

    def test_location_clauses_omit_missing_or_null_root_when_disabled(self):
        for language in ("sql", "python"):
            for root_present in (False, True):
                with self.subTest(language=language, root_present=root_present):
                    rendered = self.__render_location_clause(
                        language,
                        root_present=root_present,
                        location_root=None,
                        require_location_root=False,
                    )
                    self.assertEqual(rendered, "")

    def test_sql_table_and_seed_creation_use_location_helper(self):
        self.config["file_format"] = "iceberg"
        self.config["contract"] = SimpleNamespace(enforced=False)
        self.default_context["model"] = {"alias": "orders"}
        self.default_context["adapter"].behavior.require_location_root = True

        def raise_compiler_error(message):
            raise RuntimeError(message)

        self.default_context["exceptions"].raise_compiler_error.side_effect = raise_compiler_error
        adapters = self.__get_template("adapters.sql")
        self.default_context["adapter"].dispatch.side_effect = (
            lambda name, *_args, **_kwargs: getattr(adapters.module, f"spark__{name}")
        )
        with self.assertRaisesRegex(RuntimeError, "location_root is required"):
            adapters.module.spark__create_table_as(False, "orders", "select 1")

        temporary = adapters.module.spark__create_table_as(True, "orders", "select 1")
        self.assertIn("create or replace temporary view orders", temporary)
        self.assertNotIn("location", temporary)

        self.default_context.update(
            {
                "location_clause": lambda: adapters.module.spark__location_clause(),
                "file_format_clause": lambda: "using iceberg",
                "partition_cols": lambda **_kwargs: "",
                "clustered_cols": lambda **_kwargs: "",
                "comment_clause": lambda: "",
                "spark__validate_streaming_options_config": lambda *_args: None,
                "dbt_spark_validate_partition_by": lambda *_args: None,
                "statement": mock.MagicMock(return_value=mock.MagicMock()),
                "this": SimpleNamespace(render=lambda: "orders"),
            }
        )
        self.default_context["adapter"].convert_type.return_value = "integer"
        self.default_context["adapter"].quote_seed_column.side_effect = lambda name, _quote: name
        seed = self.__get_template("materializations/seed.sql")
        model = {"config": {"column_types": {}, "quote_columns": False}}
        agate_table = SimpleNamespace(column_names=["id"])
        with self.assertRaisesRegex(RuntimeError, "location_root is required"):
            seed.module.spark__create_csv_table(model, agate_table)

    def test_write_order_uses_location_helper_and_final_python_identifier(self):
        self.config["contract"] = SimpleNamespace(enforced=False)
        self.config["location_root"] = "/mnt/root"
        self.default_context["model"] = {"alias": "orders", "config": {}}
        self.default_context["adapter"].behavior.require_location_root = True

        def raise_compiler_error(message):
            raise RuntimeError(message)

        self.default_context["exceptions"].raise_compiler_error.side_effect = raise_compiler_error
        self.default_context.update(
            {
                "file_format_clause": lambda: "",
                "options_clause": lambda: "",
                "partition_cols": lambda **_kwargs: "",
                "clustered_cols": lambda **_kwargs: "",
                "comment_clause": lambda: "",
                "store_result": lambda *_args, **_kwargs: None,
                "write": lambda _sql: None,
            }
        )
        adapters = self.__get_template("adapters.sql")
        self.default_context["location_clause"] = lambda: adapters.module.spark__location_clause()
        write_order = self.__get_template("relations/write_order.sql")
        self.default_context["adapter"].materialize_write_order_sql = mock.Mock()
        write_order.module.spark__materialize_write_order_sql("orders", "select 1", False)
        location = self.default_context["adapter"].materialize_write_order_sql.call_args.args[3]
        self.assertEqual(location.strip(), "location '/mnt/root/orders'")

        python = adapters.module.python__location_clause(
            SimpleNamespace(identifier="orders__dbt_write_order")
        )
        self.assertEqual(
            assignment_value(python, "target_location"), "/mnt/root/orders__dbt_write_order"
        )

        self.config.pop("location_root")
        with self.assertRaisesRegex(RuntimeError, "location_root is required"):
            write_order.module.spark__materialize_write_order_sql("orders", "select 1", False)
        self.default_context["adapter"].behavior.require_location_root = False
        write_order.module.spark__materialize_write_order_sql("orders", "select 1", False)
        location = self.default_context["adapter"].materialize_write_order_sql.call_args.args[3]
        self.assertEqual(location.strip(), "")

    def test_python_table_writer_enforces_location_before_runtime_branch(self):
        adapters = self.__get_template("adapters.sql")
        self.default_context["model"] = {"alias": "orders"}
        self.default_context["python__location_clause"] = (
            lambda relation=None: adapters.module.python__location_clause(relation)
        )
        self.default_context["adapter"].behavior.require_location_root = True
        self.config.pop("location_root", None)

        def raise_compiler_error(message):
            raise RuntimeError(message)

        self.default_context["exceptions"].raise_compiler_error.side_effect = raise_compiler_error
        table = self.__get_python_table_template()

        with self.assertRaisesRegex(RuntimeError, "location_root is required"):
            table.module.py_write_table(
                "def model(dbt, spark): pass", "catalog.schema.orders", True
            )

        self.config["location_root"] = "/mnt/root"
        rendered = table.module.py_write_table(
            "def model(dbt, spark): pass", "catalog.schema.orders", True
        )
        self.assertIn("if True:", rendered)
        self.assertEqual(assignment_value(rendered, "target_location"), "/mnt/root/orders")

    def __get_python_table_template(self):
        source = (
            Path("src/dbt/include/spark/macros/materializations/table.sql")
            .read_text()
            .replace(
                "{% materialization table, adapter = 'spark', supported_languages=['sql', 'python'] %}",
                "{% macro table() %}",
            )
            .replace("{% endmaterialization %}", "{% endmacro %}")
        )
        return self.jinja_env.from_string(source, globals=self.default_context)

    def test_python_partitioned_by_clause_quotes_transform_columns(self):
        template = self.__get_python_table_template()
        self.config["partition_by"] = [
            "region",
            "days(ingest_loaded_by)",
            "months(`created_at`)",
            "bucket(16, user_id)",
        ]
        python = template.module.python__partitionedBy_clause()

        import json
        import textwrap

        writer = mock.Mock()
        namespace = {
            "json": json,
            "writer": writer,
            "days": lambda value: ("days", value),
            "months": lambda value: ("months", value),
            "bucket": lambda width, value: ("bucket", width, value),
        }
        exec(compile(textwrap.dedent(python), "<partitions>", "exec"), namespace)
        writer.partitionedBy.assert_called_once_with(
            "```region```",
            ("days", "```ingest_loaded_by```"),
            ("months", "```created_at```"),
            ("bucket", 16, "```user_id```"),
        )

    def test_python_table_partition_functions(self):
        self.default_context["python__location_clause"] = lambda *_: ""
        transforms = {
            "years": ("```created_at```",),
            "months": ("```created_at```",),
            "days": ("```created_at```",),
            "hours": ("```ingest_loaded_by```",),
            "bucket": (16, "```user_id```"),
        }
        partitions = [
            "region",
            "years(created_at)",
            "months(`created_at`)",
            "days(created_at)",
            "hours(ingest_loaded_by)",
            "bucket(16, user_id)",
        ]
        for modern in (True, False):
            for temporary in (True, False):
                for partition_by in (partitions, "hours(ingest_loaded_by)", None):
                    with self.subTest(
                        modern=modern, temporary=temporary, partition_by=partition_by
                    ):
                        functions = SimpleNamespace(
                            **{
                                name: mock.Mock(return_value=f"{name}_expression")
                                for name in transforms
                            }
                        )
                        if modern:
                            functions.partitioning = SimpleNamespace(
                                **{
                                    name: mock.Mock(return_value=f"{name}_expression")
                                    for name in transforms
                                }
                            )
                            for name in transforms:
                                getattr(functions, name).side_effect = AssertionError(
                                    f"Deprecated {name} helper called"
                                )
                        selected = functions.partitioning if modern else functions
                        dataframe_type = type("DataFrame", (), {})
                        df = dataframe_type()
                        df.createOrReplaceTempView = mock.Mock()
                        writer = mock.Mock()
                        writer.using.return_value = writer
                        writer.option.return_value = writer
                        writer.partitionedBy.return_value = writer
                        df.writeTo = mock.Mock(return_value=writer)
                        spark = mock.Mock()
                        pyspark = SimpleNamespace(
                            sql=SimpleNamespace(
                                dataframe=SimpleNamespace(DataFrame=dataframe_type),
                                functions=functions,
                            )
                        )
                        self.config["partition_by"] = partition_by
                        rendered = self.__get_python_table_template().module.py_write_table(
                            "", "catalog.schema.target", temporary
                        )
                        modules = {
                            "pyspark": pyspark,
                            "pyspark.sql": pyspark.sql,
                            "pyspark.sql.functions": functions,
                            "pyspark.pandas": None,
                            "pandas": None,
                            "databricks.koalas": None,
                        }
                        with mock.patch.dict(sys.modules, modules):
                            with warnings.catch_warnings():
                                warnings.simplefilter("error", FutureWarning)
                                exec(
                                    compile(rendered, "python_table.py", "exec"),
                                    {
                                        "spark": spark,
                                        "dbtObj": mock.Mock(),
                                        "model": mock.Mock(return_value=df),
                                    },
                                )
                        if temporary:
                            df.createOrReplaceTempView.assert_called_once_with(
                                "catalog.schema.target"
                            )
                            df.writeTo.assert_not_called()
                        else:
                            df.writeTo.assert_called_once_with("catalog.schema.target")
                            writer.create.assert_called_once_with()
                            df.createOrReplaceTempView.assert_not_called()
                        expected = (
                            list(transforms)
                            if partition_by == partitions
                            else ["hours"] if partition_by else []
                        )
                        for name, args in transforms.items():
                            helper = getattr(selected, name)
                            if not temporary and name in expected:
                                helper.assert_called_once_with(*args)
                            else:
                                helper.assert_not_called()
                            if modern:
                                getattr(functions, name).assert_not_called()
                        if not temporary and expected:
                            expressions = [f"{name}_expression" for name in expected]
                            if partition_by == partitions:
                                expressions.insert(0, "```region```")
                            writer.partitionedBy.assert_called_once_with(*expressions)
                        else:
                            writer.partitionedBy.assert_not_called()

    def test_python_table_accepts_empty_spark_dataframe(self):
        self.default_context["python__location_clause"] = lambda *_: ""
        dataframe_type = type("DataFrame", (), {})
        dataframe = dataframe_type()
        dataframe.schema = [("id", "int")]
        dataframe.createOrReplaceTempView = mock.Mock()
        pyspark = SimpleNamespace(
            sql=SimpleNamespace(
                dataframe=SimpleNamespace(DataFrame=dataframe_type),
                functions=SimpleNamespace(),
            )
        )
        rendered = self.__get_python_table_template().module.py_write_table(
            "", "catalog.schema.empty_result", True
        )
        modules = {
            "pyspark": pyspark,
            "pyspark.sql": pyspark.sql,
            "pyspark.sql.functions": pyspark.sql.functions,
            "pyspark.pandas": None,
            "pandas": None,
            "databricks.koalas": None,
        }

        with mock.patch.dict(sys.modules, modules):
            exec(
                compile(rendered, "python_table_empty.py", "exec"),
                {
                    "spark": mock.Mock(),
                    "dbtObj": mock.Mock(),
                    "model": mock.Mock(return_value=dataframe),
                },
            )

        dataframe.createOrReplaceTempView.assert_called_once_with("catalog.schema.empty_result")

    def test_python_table_converts_supported_pandas_dataframe(self):
        self.default_context["python__location_clause"] = lambda *_: ""
        dataframe_type = type("DataFrame", (), {})
        pandas_dataframe_type = type("PandasDataFrame", (), {})
        pandas_dataframe = pandas_dataframe_type()
        spark_dataframe = dataframe_type()
        spark_dataframe.createOrReplaceTempView = mock.Mock()
        spark = mock.Mock()
        spark.createDataFrame.return_value = spark_dataframe
        pandas = SimpleNamespace(
            core=SimpleNamespace(frame=SimpleNamespace(DataFrame=pandas_dataframe_type))
        )
        pyspark = SimpleNamespace(
            sql=SimpleNamespace(
                dataframe=SimpleNamespace(DataFrame=dataframe_type),
                functions=SimpleNamespace(),
            )
        )
        rendered = self.__get_python_table_template().module.py_write_table(
            "", "catalog.schema.pandas_result", True
        )
        modules = {
            "pyspark": pyspark,
            "pyspark.sql": pyspark.sql,
            "pyspark.sql.functions": pyspark.sql.functions,
            "pyspark.pandas": None,
            "pandas": pandas,
            "databricks.koalas": None,
        }

        with mock.patch.dict(sys.modules, modules):
            exec(
                compile(rendered, "python_table_pandas.py", "exec"),
                {
                    "spark": spark,
                    "dbtObj": mock.Mock(),
                    "model": mock.Mock(return_value=pandas_dataframe),
                },
            )

        spark.createDataFrame.assert_called_once_with(pandas_dataframe)
        spark_dataframe.createOrReplaceTempView.assert_called_once_with(
            "catalog.schema.pandas_result"
        )

    def test_python_table_rejects_unsupported_model_results(self):
        self.default_context["python__location_clause"] = lambda *_: ""
        dataframe_type = type("DataFrame", (), {})
        pyspark = SimpleNamespace(
            sql=SimpleNamespace(
                dataframe=SimpleNamespace(DataFrame=dataframe_type),
                functions=SimpleNamespace(),
            )
        )
        rendered = self.__get_python_table_template().module.py_write_table(
            "", "catalog.schema.invalid_result", True
        )
        modules = {
            "pyspark": pyspark,
            "pyspark.sql": pyspark.sql,
            "pyspark.sql.functions": pyspark.sql.functions,
            "pyspark.pandas": None,
            "pandas": None,
            "databricks.koalas": None,
        }

        for result in (None, 1, {"id": 1}, [1]):
            with self.subTest(result=result), mock.patch.dict(sys.modules, modules):
                with self.assertRaisesRegex(
                    Exception, "is not a supported type for dbt Python materialization"
                ):
                    exec(
                        compile(rendered, "python_table_unsupported.py", "exec"),
                        {
                            "spark": mock.Mock(),
                            "dbtObj": mock.Mock(),
                            "model": mock.Mock(return_value=result),
                        },
                    )

    def test_macros_create_table_as_comment(self):
        template = self.__get_template("adapters.sql")

        self.config["persist_docs"] = {"relation": True}
        self.default_context["model"].description = "Description Test"
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(
            sql,
            "create or replace table my_table using iceberg comment 'Description Test' as select 1",
        )

    def test_macros_create_table_as_all(self):
        template = self.__get_template("adapters.sql")

        self.config["file_format"] = "delta"
        self.config["location_root"] = "/mnt/root"
        self.config["partition_by"] = ["partition_1", "partition_2"]
        self.config["clustered_by"] = ["cluster_1", "cluster_2"]
        self.config["buckets"] = "1"
        self.config["persist_docs"] = {"relation": True}
        self.default_context["model"].description = "Description Test"

        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(
            sql,
            "create or replace table my_table using delta partitioned by (partition_1,partition_2) clustered by (cluster_1,cluster_2) into 1 buckets location '/mnt/root/my_table' comment 'Description Test' as select 1",
        )

        self.config["file_format"] = "hudi"
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(
            sql,
            "create table my_table using hudi partitioned by (partition_1,partition_2) clustered by (cluster_1,cluster_2) into 1 buckets location '/mnt/root/my_table' comment 'Description Test' as select 1",
        )

    def test_macros_alter_column_type_quotes_column_name(self):
        statements = []

        def statement(*args, caller=None, **kwargs):
            statements.append(caller())
            return ""

        self.default_context["statement"] = statement
        self.default_context["adapter"].quote = lambda identifier: f"<quoted {identifier}>"
        template = self.__get_template("adapters.sql")

        template.module.spark__alter_column_type("my_table", "a`b", "string")

        self.assertEqual(
            re.sub(r"\s\s+", " ", statements[0]).strip(),
            "alter table my_table alter column <quoted a`b> type string;",
        )


def test_actual_sql_description_and_location_escape_backslashes():
    from tests.unit.quote_rendering import macro_module
    from dbt.adapters.spark.relation_configs.write_order import sql_string

    value = "owner\\'s records"
    module = macro_module(
        "adapters.sql",
        {"persist_docs": {"relation": True}, "description": value, "location_root": value},
    )
    assert sql_string(value) in module.spark__comment_clause()
    assert sql_string(value + "/sample") in module.spark__location_clause()


def test_python_properties_preserve_quotes_unicode_and_scalar_conversion():
    from tests.unit.quote_rendering import macro_module, RecordingWriter
    import json

    properties = {"owner\"'s": 'say "hello" café😀', "numeric": 42, "boolean": True}
    module = macro_module(
        "materializations/table.sql", {"file_format": "iceberg", "tblproperties": properties}
    )
    writer = RecordingWriter()
    exec(
        compile(
            __import__("textwrap").dedent(module.python__tblproperties_clause()),
            "<properties>",
            "exec",
        ),
        {"writer": writer, "json": json},
    )
    assert writer.calls == [(key, str(value)) for key, value in properties.items()]

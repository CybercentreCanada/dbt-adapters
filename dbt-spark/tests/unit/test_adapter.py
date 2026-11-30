import unittest
import agate
import pytest
from concurrent.futures import ThreadPoolExecutor
from multiprocessing import get_context
from types import SimpleNamespace
from unittest import mock

from dbt_common.exceptions import DbtRuntimeError
from agate import Row
from pyhive import hive
from dbt.adapters.spark import SparkAdapter, SparkColumn, SparkRelation
from dbt.adapters.spark.connections import build_ssl_transport, SparkConnectionMethod
from dbt.adapters.contracts.relation import RelationType
from dbt.adapters.spark.impl import (
    DESCRIBE_TABLE_EXTENDED_MACRO_NAME,
    LIST_RELATIONS_MACRO_NAME,
    LIST_RELATIONS_SHOW_TABLES_MACRO_NAME,
    SCHEMA_NOT_FOUND_MESSAGES,
    TABLE_OR_VIEW_NOT_FOUND_MESSAGES,
)
from .utils import config_from_parts_or_dicts

ENFORCED_SPARK_CONFIG = {"spark.sql.ansi.enabled": "false"}


# CCCS regression coverage for the two-query Iceberg listing and session-scoped detection.
@pytest.fixture
def listing_adapter(target_http):
    return SparkAdapter(target_http, get_context("spawn"))


@pytest.mark.parametrize(
    "flags,eligible,expected",
    [
        ({}, True, "_list_relations_fast"),
        ({}, False, "_list_relations_v2_first"),
        ({}, None, "_list_relations_v2_first"),
        ({"iceberg_listing_fast": False}, True, "_list_relations_v2_first"),
        ({"iceberg_listing_fast": False}, False, "_list_relations_v2_first"),
        ({"iceberg_listing_fast": False}, None, "_list_relations_v2_first"),
        ({"use_v2_relation_listing": False}, True, "_list_relations_v1_first"),
        ({"use_v2_relation_listing": False}, False, "_list_relations_v1_first"),
        ({"use_v2_relation_listing": False}, None, "_list_relations_v1_first"),
        (
            {"iceberg_listing_fast": False, "use_v2_relation_listing": False},
            True,
            "_list_relations_v1_first",
        ),
        (
            {"iceberg_listing_fast": False, "use_v2_relation_listing": False},
            False,
            "_list_relations_v1_first",
        ),
        (
            {"iceberg_listing_fast": False, "use_v2_relation_listing": False},
            None,
            "_list_relations_v1_first",
        ),
    ],
)
def test_iceberg_listing_dispatch(target_http, flags, eligible, expected):
    with mock.patch.object(target_http, "flags", flags, create=True):
        adapter = SparkAdapter(target_http, get_context("spawn"))
    relation = adapter.Relation.create(database="polaris", schema="analytics")
    with (
        mock.patch.object(adapter, "_catalog_is_iceberg_only", return_value=eligible) as detect,
        mock.patch.object(adapter, "_list_relations_fast", return_value=[]) as fast,
        mock.patch.object(adapter, "_list_relations_v2_first", return_value=[]) as v2,
        mock.patch.object(adapter, "_list_relations_v1_first", return_value=[]) as v1,
    ):
        assert adapter.list_relations_without_caching(relation) == []
    for name, method in zip(
        ("_list_relations_fast", "_list_relations_v2_first", "_list_relations_v1_first"),
        (fast, v2, v1),
    ):
        assert method.call_count == int(name == expected)
    assert detect.call_count == int(all(flags.values()))
    assert bool(adapter.behavior.iceberg_listing_fast) == flags.get("iceberg_listing_fast", True)


@pytest.mark.parametrize(
    "flags",
    [
        {"iceberg_listing_fast": True, "use_v2_relation_listing": True},
        {"iceberg_listing_fast": True, "use_v2_relation_listing": False},
        {"iceberg_listing_fast": False, "use_v2_relation_listing": True},
        {"iceberg_listing_fast": False, "use_v2_relation_listing": False},
    ],
)
@pytest.mark.parametrize("eligible", [True, False, None])
def test_table_only_fast_listing_requires_v2_flag(target_http, flags, eligible):
    with mock.patch.object(target_http, "flags", flags, create=True):
        adapter = SparkAdapter(target_http, get_context("spawn"))
    relation = adapter.Relation.create(database="polaris", schema="analytics")
    with (
        mock.patch.object(
            SparkAdapter, "_table_only_mode", new_callable=mock.PropertyMock, return_value=True
        ),
        mock.patch.object(adapter, "_catalog_is_iceberg_only", return_value=eligible) as detect,
        mock.patch.object(adapter, "_list_relations_fast", return_value=[]) as fast,
        mock.patch.object(adapter, "_list_relations_using_describe", return_value=[]) as regular,
    ):
        adapter.list_relations_without_caching(relation)
    expected_fast = bool(
        flags["use_v2_relation_listing"] and flags["iceberg_listing_fast"] and eligible
    )
    assert fast.call_count == int(expected_fast)
    assert regular.call_count == int(not expected_fast)
    assert detect.call_count == int(all(flags.values()))


def test_table_only_regular_listing_excludes_views(target_http):
    adapter = SparkAdapter(target_http, get_context("spawn"))
    schema = adapter.Relation.create(database="catalog", schema="analytics")
    table = schema.incorporate(path={"identifier": "orders"}, type=RelationType.Table)
    view = schema.incorporate(path={"identifier": "report"}, type=RelationType.View)
    with (
        mock.patch.object(
            SparkAdapter, "_table_only_mode", new_callable=mock.PropertyMock, return_value=True
        ),
        mock.patch.object(adapter, "_catalog_is_iceberg_only", return_value=False),
        mock.patch.object(adapter, "_list_relations_using_describe", return_value=[table, view]),
    ):
        assert adapter.list_relations_without_caching(schema) == [table]


def test_listing_preference_preserves_iceberg_provider(target_http):
    v1_rows = agate.Table(
        [("analytics", "orders", False, "Type: TABLE\nProvider: iceberg\n")],
        ["database", "name", "temporary", "information"],
    )
    v2_rows = agate.Table([("analytics", "orders", False)], ["database", "name", "temporary"])

    def execute_macro(name, **kwargs):
        if name == LIST_RELATIONS_MACRO_NAME:
            return v1_rows
        if name == LIST_RELATIONS_SHOW_TABLES_MACRO_NAME:
            return v2_rows
        assert name == DESCRIBE_TABLE_EXTENDED_MACRO_NAME
        return [("Type", "TABLE", None), ("Provider", "iceberg", None)]

    results = []
    for prefer_v2 in (False, True):
        flags = {"use_v2_relation_listing": prefer_v2, "iceberg_listing_fast": False}
        with mock.patch.object(target_http, "flags", flags, create=True):
            adapter = SparkAdapter(target_http, get_context("spawn"))
        schema = adapter.Relation.create(database="catalog", schema="analytics")
        with (
            mock.patch.object(adapter, "_catalog_is_iceberg_only", return_value=False),
            mock.patch.object(adapter, "execute_macro", side_effect=execute_macro),
        ):
            results.append(adapter.list_relations_without_caching(schema))
    for relations in results:
        assert len(relations) == 1
        assert relations[0].identifier == "orders"
        assert relations[0].is_table and relations[0].is_iceberg
        assert "Provider: iceberg" in relations[0].information


@pytest.mark.parametrize(
    "model_config,expected_submission",
    [
        ({}, "all_purpose_cluster"),
        (
            {"submission_method": "spark_session_based_cluster"},
            "spark_session_based_cluster",
        ),
    ],
)
def test_python_submission_selection_is_independent_of_session_connection(
    target_http, model_config, expected_submission
):
    adapter = SparkAdapter(target_http, get_context("spawn"))
    helper = mock.Mock()
    helpers = {
        "all_purpose_cluster": mock.Mock(return_value=helper),
        "spark_session_based_cluster": mock.Mock(return_value=helper),
    }
    response = SimpleNamespace(_message="OK")

    with (
        mock.patch.object(adapter.config.credentials, "method", SparkConnectionMethod.SESSION),
        mock.patch.object(
            SparkAdapter,
            "python_submission_helpers",
            new_callable=mock.PropertyMock,
            return_value=helpers,
        ),
        mock.patch.object(
            adapter, "generate_python_submission_response", return_value=response
        ) as generate_response,
        mock.patch.object(
            adapter.connections,
            "get_thread_connection",
            return_value=SimpleNamespace(name="python-submission-test"),
        ),
    ):
        assert adapter.config.credentials.method == SparkConnectionMethod.SESSION
        assert adapter.default_python_submission_method == "all_purpose_cluster"
        assert adapter.submit_python_job({"config": model_config}, "compiled model") is response

    helpers[expected_submission].assert_called_once_with(
        {"config": model_config}, target_http.credentials
    )
    helper.submit.assert_called_once_with("compiled model")
    generate_response.assert_called_once_with(helper.submit.return_value)


@pytest.mark.parametrize("table_count", [0, 1, 1000])
def test_fast_listing_constant_query_count(listing_adapter, table_count):
    relation = listing_adapter.Relation.create(database="polaris", schema="parent.child")
    tables = [("parent.child", f"table_{index}", False) for index in range(table_count)]
    with (
        mock.patch.object(
            listing_adapter, "execute", side_effect=[(None, tables), (None, [])]
        ) as sql,
        mock.patch.object(listing_adapter, "execute_macro") as macro,
    ):
        result = listing_adapter._list_relations_fast(relation)
    assert len(result) == table_count
    assert [r.identifier for r in result] == [row[1] for row in tables]
    assert all(r.is_table and r.is_iceberg for r in result)
    assert all(
        r.database == "polaris"
        and r.schema == "parent.child"
        and r.information == ""
        and not r.is_delta
        and not r.is_hudi
        for r in result
    )
    assert sql.call_args_list == [
        mock.call(f"show tables in {relation} like '*'", fetch=True),
        mock.call(f"show views in {relation} like '*'", fetch=True),
    ]
    macro.assert_not_called()


def test_fast_listing_excludes_temporary_relations_and_deduplicates_views(listing_adapter):
    relation = listing_adapter.Relation.create(database="polaris", schema="analytics")
    tables = [("analytics", "orders", False), ("analytics", "report", False), ("", "temp", True)]
    views = [
        ("analytics", "report", False),
        ("analytics", "other_view", False),
        ("", "orders", True),
        ("", "temp", True),
    ]
    with mock.patch.object(
        listing_adapter, "execute", side_effect=[(None, tables), (None, views)]
    ):
        result = listing_adapter._list_relations_fast(relation)
    assert [(r.identifier, r.type, r.is_iceberg) for r in result] == [
        ("orders", RelationType.Table, True),
        ("report", RelationType.View, False),
        ("other_view", RelationType.View, False),
    ]
    assert all(r.database == "polaris" and r.schema == "analytics" for r in result)


@pytest.mark.parametrize("statement", [0, 1])
@pytest.mark.parametrize("message", [*SCHEMA_NOT_FOUND_MESSAGES, "Permission denied"])
def test_fast_listing_errors(listing_adapter, statement, message):
    effects = [(None, [])] * statement + [DbtRuntimeError(message)]
    relation = listing_adapter.Relation.create(database="polaris", schema="analytics")
    with mock.patch.object(listing_adapter, "execute", side_effect=effects):
        if message in SCHEMA_NOT_FOUND_MESSAGES:
            assert listing_adapter._list_relations_fast(relation) == []
        else:
            with pytest.raises(DbtRuntimeError, match="Permission denied"):
                listing_adapter._list_relations_fast(relation)


@pytest.fixture
def session_listing_adapter(listing_adapter):
    with mock.patch.object(
        listing_adapter.config.credentials, "method", SparkConnectionMethod.SESSION
    ):
        yield listing_adapter


@pytest.mark.parametrize(
    "catalog_class,expected",
    [
        ("org.apache.iceberg.spark.SparkCatalog", True),
        ("org.apache.iceberg.spark.SparkSessionCatalog", False),
        ("custom.SparkCatalog", False),
    ],
)
def test_catalog_detection_caches_positive_and_negative(
    session_listing_adapter, catalog_class, expected
):
    spark = mock.Mock()
    spark.conf.get.return_value = catalog_class
    with mock.patch(
        "dbt.adapters.spark.session.get_spark_session", return_value=spark
    ) as get_session:
        for _ in range(3):
            assert session_listing_adapter._catalog_is_iceberg_only("polaris") == expected
    spark.conf.get.assert_called_once_with("spark.sql.catalog.polaris", None)
    spark._jsparkSession.sessionState.assert_not_called()
    get_session.assert_called_with(
        session_listing_adapter.config.credentials.server_side_parameters
    )


def test_catalog_detection_concurrent_cache_misses(session_listing_adapter):
    import time

    spark = mock.Mock()

    def get_config(*args):
        time.sleep(0.01)
        return "org.apache.iceberg.spark.SparkCatalog"

    spark.conf.get.side_effect = get_config
    with mock.patch("dbt.adapters.spark.session.get_spark_session", return_value=spark):
        with ThreadPoolExecutor(max_workers=8) as pool:
            assert all(
                pool.map(session_listing_adapter._catalog_is_iceberg_only, ["polaris"] * 16)
            )
    spark.conf.get.assert_called_once_with("spark.sql.catalog.polaris", None)


def test_catalog_detection_current_catalog_is_not_cached(session_listing_adapter):
    spark = mock.Mock()
    spark.catalog.currentCatalog.side_effect = ["polaris", "other"]
    spark.conf.get.side_effect = [
        "org.apache.iceberg.spark.SparkCatalog",
        "org.apache.iceberg.spark.SparkSessionCatalog",
    ]
    with mock.patch("dbt.adapters.spark.session.get_spark_session", return_value=spark):
        assert session_listing_adapter._catalog_is_iceberg_only(None)
        assert not session_listing_adapter._catalog_is_iceberg_only(None)
    assert spark.conf.get.call_args_list == [
        mock.call("spark.sql.catalog.polaris", None),
        mock.call("spark.sql.catalog.other", None),
    ]


def test_catalog_detection_jvm_fallback(session_listing_adapter):
    spark = mock.Mock()
    spark.conf.get.return_value = None
    catalog = spark._jsparkSession.sessionState().catalogManager().catalog.return_value
    catalog.getClass().getName.return_value = "org.apache.iceberg.spark.SparkCatalog"
    with mock.patch("dbt.adapters.spark.session.get_spark_session", return_value=spark):
        assert session_listing_adapter._catalog_is_iceberg_only("polaris")
        assert session_listing_adapter._catalog_is_iceberg_only("polaris")
    spark._jsparkSession.sessionState().catalogManager().catalog.assert_called_once_with("polaris")


@pytest.mark.parametrize("failure", ["session", "config", "jvm", "unknown"])
def test_catalog_detection_failure_is_logged_and_retried(session_listing_adapter, failure):
    spark = mock.Mock()
    spark.conf.get.return_value = "org.apache.iceberg.spark.SparkCatalog"
    if failure == "config":
        spark.conf.get.side_effect = RuntimeError("Configuration unavailable")
    elif failure in ("jvm", "unknown"):
        spark.conf.get.return_value = None
        if failure == "jvm":
            spark._jsparkSession.sessionState.side_effect = RuntimeError("JVM unavailable")
        else:
            spark._jsparkSession.sessionState().catalogManager().catalog().getClass().getName.return_value = (
                None
            )
    with (
        mock.patch(
            "dbt.adapters.spark.session.get_spark_session", return_value=spark
        ) as get_session,
        mock.patch("dbt.adapters.spark.impl.logger.debug") as log,
    ):
        if failure == "session":
            get_session.side_effect = RuntimeError("Session unavailable")
        assert not session_listing_adapter._catalog_is_iceberg_only("polaris")
        assert session_listing_adapter._catalog_class_cache == {}
        log.assert_called_once()
        get_session.side_effect = None
        spark.conf.get.side_effect = None
        spark.conf.get.return_value = "org.apache.iceberg.spark.SparkCatalog"
        assert session_listing_adapter._catalog_is_iceberg_only("polaris")


def test_catalog_detection_cache_isolation(session_listing_adapter):
    iceberg = mock.Mock()
    iceberg.conf.get.return_value = "org.apache.iceberg.spark.SparkCatalog"
    mixed = mock.Mock()
    mixed.conf.get.return_value = "org.apache.iceberg.spark.SparkSessionCatalog"
    other_adapter = SparkAdapter(session_listing_adapter.config, get_context("spawn"))
    with mock.patch(
        "dbt.adapters.spark.session.get_spark_session",
        side_effect=[iceberg, mixed, iceberg, iceberg],
    ):
        assert session_listing_adapter._catalog_is_iceberg_only("polaris")
        assert not session_listing_adapter._catalog_is_iceberg_only("polaris")
        assert session_listing_adapter._catalog_is_iceberg_only("polaris")
        iceberg.conf.get.return_value = "org.apache.iceberg.spark.SparkSessionCatalog"
        assert not other_adapter._catalog_is_iceberg_only("polaris")
    assert iceberg.conf.get.call_count == 2
    mixed.conf.get.assert_called_once()


@pytest.mark.parametrize("method", ["http", "thrift", "odbc"])
def test_catalog_detection_remote_does_not_acquire_session(listing_adapter, method):
    real_import = __import__

    def forbid_local_spark(name, *args, **kwargs):
        assert not name.startswith(("pyspark", "py4j", "dbt.adapters.spark.session"))
        return real_import(name, *args, **kwargs)

    with (
        mock.patch.object(listing_adapter.config.credentials, "method", method),
        mock.patch("builtins.__import__", side_effect=forbid_local_spark),
    ):
        assert not listing_adapter._catalog_is_iceberg_only("polaris")


def test_catalog_detection_does_not_swallow_programming_errors(session_listing_adapter):
    with mock.patch("dbt.adapters.spark.session.get_spark_session", side_effect=TypeError("bug")):
        with pytest.raises(TypeError, match="bug"):
            session_listing_adapter._catalog_is_iceberg_only("polaris")


def test_configured_session_helper_and_cursor():
    from dbt.adapters.spark.session import Cursor, get_spark_session

    parameters = {"spark.sql.catalog.polaris": "org.apache.iceberg.spark.SparkCatalog"}
    with mock.patch("dbt.adapters.spark.session.SparkSession") as session:
        builder = session.builder
        builder.config.return_value = builder
        assert get_spark_session(parameters) is builder.getOrCreate.return_value
        builder.config.assert_called_once_with(
            "spark.sql.catalog.polaris", "org.apache.iceberg.spark.SparkCatalog"
        )
    with mock.patch("dbt.adapters.spark.session.get_spark_session") as acquire:
        cursor = Cursor(server_side_parameters=parameters)
        cursor.execute("select 1")
        acquire.assert_called_once_with(parameters)
        acquire.return_value.sql.assert_called_once_with("select 1")


@pytest.mark.parametrize("relation_type", [RelationType.Table, RelationType.View])
def test_fast_listing_metadata_is_fetched_when_requested(listing_adapter, relation_type):
    schema = listing_adapter.Relation.create(database="polaris", schema="analytics")
    rows = [("analytics", "orders", False)]
    with mock.patch.object(
        listing_adapter,
        "execute",
        side_effect=[(None, rows), (None, rows if relation_type == RelationType.View else [])],
    ):
        relation = listing_adapter._list_relations_fast(schema)[0]
    column = SparkColumn(column="id", dtype="int")
    with mock.patch.object(
        listing_adapter, "get_columns_in_relation", return_value=[column]
    ) as describe:
        metadata = list(listing_adapter._get_columns_for_catalog(relation))
    describe.assert_called_once_with(relation)
    assert len(metadata) == 1
    assert metadata[0]["table_database"] == "polaris"
    assert all(row["column_name"] == "id" and row["column_type"] == "int" for row in metadata)


class TestSparkAdapter(unittest.TestCase):
    @pytest.fixture(autouse=True)
    def set_up_fixtures(
        self,
        target_http,
        target_odbc_with_extra_conn,
        target_thrift,
        target_thrift_kerberos,
        target_odbc_sql_endpoint,
        target_odbc_cluster,
        target_use_ssl_thrift,
        target_use_ssl_thrift_no_user,
        base_project_cfg,
    ):
        self.base_project_cfg = base_project_cfg
        self.target_http = target_http
        self.target_use_ssl_thrift_no_user = target_use_ssl_thrift_no_user
        self.target_odbc_with_extra_conn = target_odbc_with_extra_conn
        self.target_odbc_sql_endpoint = target_odbc_sql_endpoint
        self.target_odbc_cluster = target_odbc_cluster
        self.target_thrift = target_thrift
        self.target_thrift_kerberos = target_thrift_kerberos
        self.target_use_ssl_thrift = target_use_ssl_thrift

    def test_http_connection(self):
        adapter = SparkAdapter(self.target_http, get_context("spawn"))

        def hive_http_connect(thrift_transport, configuration):
            self.assertEqual(thrift_transport.scheme, "https")
            self.assertEqual(thrift_transport.port, 443)
            self.assertEqual(thrift_transport.host, "myorg.sparkhost.com")
            self.assertEqual(
                thrift_transport.path, "/sql/protocolv1/o/0123456789/01234-23423-coffeetime"
            )
            self.assertEqual(configuration["spark.driver.memory"], "4g")

        # with mock.patch.object(hive, 'connect', new=hive_http_connect):
        with mock.patch("dbt.adapters.spark.connections.hive.connect", new=hive_http_connect):
            connection = adapter.acquire_connection("dummy")
            connection.handle  # trigger lazy-load

            self.assertEqual(connection.state, "open")
            self.assertIsNotNone(connection.handle)
            self.assertEqual(connection.credentials.cluster, "01234-23423-coffeetime")
            self.assertEqual(connection.credentials.token, "abc123")
            self.assertEqual(connection.credentials.schema, "analytics")
            self.assertIsNone(connection.credentials.database)

    def test_thrift_connection(self):
        config = self.target_thrift
        adapter = SparkAdapter(config, get_context("spawn"))

        def hive_thrift_connect(
            host, port, username, auth, kerberos_service_name, password, configuration
        ):
            self.assertEqual(host, "myorg.sparkhost.com")
            self.assertEqual(port, 10001)
            self.assertEqual(username, "dbt")
            self.assertIsNone(auth)
            self.assertIsNone(kerberos_service_name)
            self.assertIsNone(password)
            self.assertDictEqual(configuration, ENFORCED_SPARK_CONFIG)

        with mock.patch.object(hive, "connect", new=hive_thrift_connect):
            connection = adapter.acquire_connection("dummy")
            connection.handle  # trigger lazy-load

            self.assertEqual(connection.state, "open")
            self.assertIsNotNone(connection.handle)
            self.assertEqual(connection.credentials.schema, "analytics")
            self.assertIsNone(connection.credentials.database)

    def test_thrift_ssl_connection(self):
        adapter = SparkAdapter(self.target_use_ssl_thrift, get_context("spawn"))

        def hive_thrift_connect(thrift_transport, configuration):
            self.assertIsNotNone(thrift_transport)
            transport = thrift_transport._trans
            self.assertEqual(transport.host, "myorg.sparkhost.com")
            self.assertEqual(transport.port, 10001)
            self.assertDictEqual(configuration, ENFORCED_SPARK_CONFIG)

        with mock.patch.object(hive, "connect", new=hive_thrift_connect):
            connection = adapter.acquire_connection("dummy")
            connection.handle  # trigger lazy-load

            self.assertEqual(connection.state, "open")
            self.assertIsNotNone(connection.handle)
            self.assertEqual(connection.credentials.schema, "analytics")
            self.assertIsNone(connection.credentials.database)

    def test_build_ssl_transport_defaults_sasl_credentials(self):
        """build_ssl_transport should default username to 'dbt' when not set so
        puresasl PLAIN mechanism does not raise SASLError for missing username."""
        captured = {}

        def mock_sasl_client(host, mechanism, username, password):
            captured["username"] = username
            captured["password"] = password
            return mock.MagicMock()

        with mock.patch(
            "dbt.adapters.spark.connections.TSSLSocket", return_value=mock.MagicMock()
        ):
            with mock.patch("dbt.adapters.spark.connections.thrift_sasl") as mock_thrift_sasl:
                with mock.patch(
                    "dbt.adapters.spark.connections.SASLClient", side_effect=mock_sasl_client
                ):
                    build_ssl_transport(
                        host="localhost",
                        port=10000,
                        username=None,
                        auth="NONE",
                        kerberos_service_name=None,
                        password=None,
                    )
                    # sasl_factory is the first arg passed to TSaslClientTransport
                    sasl_factory = mock_thrift_sasl.TSaslClientTransport.call_args[0][0]
                    sasl_factory()  # invoke to trigger SASLClient instantiation

        self.assertEqual(captured["username"], "dbt")
        self.assertEqual(captured["password"], "x")

    def test_thrift_connection_kerberos(self):
        adapter = SparkAdapter(self.target_thrift_kerberos, get_context("spawn"))

        def hive_thrift_connect(
            host, port, username, auth, kerberos_service_name, password, configuration
        ):
            self.assertEqual(host, "myorg.sparkhost.com")
            self.assertEqual(port, 10001)
            self.assertEqual(username, "dbt")
            self.assertEqual(auth, "KERBEROS")
            self.assertEqual(kerberos_service_name, "hive")
            self.assertIsNone(password)
            self.assertDictEqual(configuration, ENFORCED_SPARK_CONFIG)

        with mock.patch.object(hive, "connect", new=hive_thrift_connect):
            connection = adapter.acquire_connection("dummy")
            connection.handle  # trigger lazy-load

            self.assertEqual(connection.state, "open")
            self.assertIsNotNone(connection.handle)
            self.assertEqual(connection.credentials.schema, "analytics")
            self.assertIsNone(connection.credentials.database)

    def test_odbc_cluster_connection(self):
        adapter = SparkAdapter(self.target_odbc_cluster, get_context("spawn"))

        def pyodbc_connect(connection_str, autocommit):
            self.assertTrue(autocommit)
            self.assertIn("driver=simba;", connection_str.lower())
            self.assertIn("port=443;", connection_str.lower())
            self.assertIn("host=myorg.sparkhost.com;", connection_str.lower())
            self.assertIn(
                "httppath=/sql/protocolv1/o/0123456789/01234-23423-coffeetime;",
                connection_str.lower(),
            )  # noqa

        with mock.patch(
            "dbt.adapters.spark.connections.pyodbc.connect", new=pyodbc_connect
        ):  # noqa
            connection = adapter.acquire_connection("dummy")
            connection.handle  # trigger lazy-load

            self.assertEqual(connection.state, "open")
            self.assertIsNotNone(connection.handle)
            self.assertEqual(connection.credentials.cluster, "01234-23423-coffeetime")
            self.assertEqual(connection.credentials.token, "abc123")
            self.assertEqual(connection.credentials.schema, "analytics")
            self.assertIsNone(connection.credentials.database)

    def test_odbc_endpoint_connection(self):
        adapter = SparkAdapter(self.target_odbc_sql_endpoint, get_context("spawn"))

        def pyodbc_connect(connection_str, autocommit):
            self.assertTrue(autocommit)
            self.assertIn("driver=simba;", connection_str.lower())
            self.assertIn("port=443;", connection_str.lower())
            self.assertIn("host=myorg.sparkhost.com;", connection_str.lower())
            self.assertIn(
                "httppath=/sql/1.0/endpoints/012342342393920a;", connection_str.lower()
            )  # noqa

        with mock.patch(
            "dbt.adapters.spark.connections.pyodbc.connect", new=pyodbc_connect
        ):  # noqa
            connection = adapter.acquire_connection("dummy")
            connection.handle  # trigger lazy-load

            self.assertEqual(connection.state, "open")
            self.assertIsNotNone(connection.handle)
            self.assertEqual(connection.credentials.endpoint, "012342342393920a")
            self.assertEqual(connection.credentials.token, "abc123")
            self.assertEqual(connection.credentials.schema, "analytics")
            self.assertIsNone(connection.credentials.database)

    def test_odbc_with_extra_connection_string(self):
        adapter = SparkAdapter(self.target_odbc_with_extra_conn, get_context("spawn"))

        def pyodbc_connect(connection_str, autocommit):
            self.assertTrue(autocommit)
            self.assertIn("driver=simba;", connection_str.lower())
            self.assertIn("port=443;", connection_str.lower())
            self.assertIn("host=myorg.sparkhost.com;", connection_str.lower())
            self.assertIn("someExtraValues", connection_str)

        with mock.patch(
            "dbt.adapters.spark.connections.pyodbc.connect", new=pyodbc_connect
        ):  # noqa
            connection = adapter.acquire_connection("dummy")
            connection.handle  # trigger lazy-load

            self.assertEqual(connection.state, "open")
            self.assertIsNotNone(connection.handle)
            self.assertIsNone(connection.credentials.database)

    def test_parse_relation(self):
        self.maxDiff = None
        rel_type = SparkRelation.get_relation_type.Table

        relation = SparkRelation.create(
            schema="default_schema", identifier="mytable", type=rel_type
        )
        assert relation.database is None

        # Mimics the output of Spark with a DESCRIBE TABLE EXTENDED
        plain_rows = [
            ("col1", "decimal(22,0)", None),
            ("col2", "string", None),
            ("dt", "date", None),
            ("struct_col", "struct<struct_inner_col:string>", None),
            ("# Partition Information", "data_type", None),
            ("# col_name", "data_type", None),
            ("dt", "date", None),
            (None, None, None),
            ("# Detailed Table Information", None, None),
            ("Database", None, None),
            ("Owner", "root", None),
            ("Created Time", "Wed Feb 04 18:15:00 UTC 1815", None),
            ("Last Access", "Wed May 20 19:25:00 UTC 1925", None),
            ("Type", "MANAGED", None),
            ("Provider", "delta", None),
            ("Location", "/mnt/vo", None),
            ("Serde Library", "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe", None),
            ("InputFormat", "org.apache.hadoop.mapred.SequenceFileInputFormat", None),
            ("OutputFormat", "org.apache.hadoop.hive.ql.io.HiveSequenceFileOutputFormat", None),
            ("Partition Provider", "Catalog", None),
        ]

        input_cols = [Row(keys=["col_name", "data_type", "comment"], values=r) for r in plain_rows]

        rows = SparkAdapter(self.target_http, get_context("spawn")).parse_describe_extended(
            relation, input_cols
        )
        self.assertEqual(len(rows), 4)
        self.assertEqual(
            rows[0].to_column_dict(omit_none=False),
            {
                "table_database": None,
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "table_owner": "root",
                "column": "col1",
                "column_index": 0,
                "dtype": "decimal(22,0)",
                "numeric_scale": None,
                "numeric_precision": None,
                "char_size": None,
                "comment": None,
            },
        )

        self.assertEqual(
            rows[1].to_column_dict(omit_none=False),
            {
                "table_database": None,
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "table_owner": "root",
                "column": "col2",
                "column_index": 1,
                "dtype": "string",
                "numeric_scale": None,
                "numeric_precision": None,
                "char_size": None,
                "comment": None,
            },
        )

        self.assertEqual(
            rows[2].to_column_dict(omit_none=False),
            {
                "table_database": None,
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "table_owner": "root",
                "column": "dt",
                "column_index": 2,
                "dtype": "date",
                "numeric_scale": None,
                "numeric_precision": None,
                "char_size": None,
                "comment": None,
            },
        )

        self.assertEqual(
            rows[3].to_column_dict(omit_none=False),
            {
                "table_database": None,
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "table_owner": "root",
                "column": "struct_col",
                "column_index": 3,
                "dtype": "struct<struct_inner_col:string>",
                "numeric_scale": None,
                "numeric_precision": None,
                "char_size": None,
                "comment": None,
            },
        )

    def test_parse_relation_with_integer_owner(self):
        self.maxDiff = None
        rel_type = SparkRelation.get_relation_type.Table

        relation = SparkRelation.create(
            schema="default_schema", identifier="mytable", type=rel_type
        )
        assert relation.database is None

        # Mimics the output of Spark with a DESCRIBE TABLE EXTENDED
        plain_rows = [
            ("col1", "decimal(22,0)", None),
            ("# Detailed Table Information", None, None),
            ("Owner", 1234, None),
        ]

        input_cols = [Row(keys=["col_name", "data_type", "comment"], values=r) for r in plain_rows]

        rows = SparkAdapter(self.target_http, get_context("spawn")).parse_describe_extended(
            relation, input_cols
        )

        self.assertEqual(rows[0].to_column_dict().get("table_owner"), "1234")

    def test_parse_relation_with_statistics(self):
        self.maxDiff = None
        rel_type = SparkRelation.get_relation_type.Table

        relation = SparkRelation.create(
            schema="default_schema", identifier="mytable", type=rel_type
        )
        assert relation.database is None

        # Mimics the output of Spark with a DESCRIBE TABLE EXTENDED
        plain_rows = [
            ("col1", "decimal(22,0)", None),
            ("# Partition Information", "data_type", None),
            (None, None, None),
            ("# Detailed Table Information", None, None),
            ("Database", None, None),
            ("Owner", "root", None),
            ("Created Time", "Wed Feb 04 18:15:00 UTC 1815", None),
            ("Last Access", "Wed May 20 19:25:00 UTC 1925", None),
            ("Statistics", "1109049927 bytes, 14093476 rows", None),
            ("Type", "MANAGED", None),
            ("Provider", "delta", None),
            ("Location", "/mnt/vo", None),
            ("Serde Library", "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe", None),
            ("InputFormat", "org.apache.hadoop.mapred.SequenceFileInputFormat", None),
            ("OutputFormat", "org.apache.hadoop.hive.ql.io.HiveSequenceFileOutputFormat", None),
            ("Partition Provider", "Catalog", None),
        ]

        input_cols = [Row(keys=["col_name", "data_type", "comment"], values=r) for r in plain_rows]

        rows = SparkAdapter(self.target_http, get_context("spawn")).parse_describe_extended(
            relation, input_cols
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(
            rows[0].to_column_dict(omit_none=False),
            {
                "table_database": None,
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "table_owner": "root",
                "column": "col1",
                "column_index": 0,
                "dtype": "decimal(22,0)",
                "numeric_scale": None,
                "numeric_precision": None,
                "char_size": None,
                "comment": None,
                "stats:bytes:description": "",
                "stats:bytes:include": True,
                "stats:bytes:label": "bytes",
                "stats:bytes:value": 1109049927,
                "stats:rows:description": "",
                "stats:rows:include": True,
                "stats:rows:label": "rows",
                "stats:rows:value": 14093476,
            },
        )

    def test_relation_with_database(self):
        adapter = SparkAdapter(self.target_http, get_context("spawn"))
        # fine
        adapter.Relation.create(schema="different", identifier="table")
        # CCCS: database is now allowed on SparkRelation (cross-database/catalog support)
        relation = adapter.Relation.create(
            database="something", schema="different", identifier="table"
        )
        self.assertEqual(relation.database, "something")

    def test_profile_with_database(self):
        profile = {
            "outputs": {
                "test": {
                    "type": "spark",
                    "method": "http",
                    # not allowed
                    "database": "analytics2",
                    "schema": "analytics",
                    "host": "myorg.sparkhost.com",
                    "port": 443,
                    "token": "abc123",
                    "organization": "0123456789",
                    "cluster": "01234-23423-coffeetime",
                }
            },
            "target": "test",
        }
        with self.assertRaises(DbtRuntimeError):
            config_from_parts_or_dicts(self.base_project_cfg, profile)

    def test_profile_with_cluster_and_sql_endpoint(self):
        profile = {
            "outputs": {
                "test": {
                    "type": "spark",
                    "method": "odbc",
                    "schema": "analytics",
                    "host": "myorg.sparkhost.com",
                    "port": 443,
                    "token": "abc123",
                    "organization": "0123456789",
                    "cluster": "01234-23423-coffeetime",
                    "endpoint": "0123412341234e",
                }
            },
            "target": "test",
        }
        with self.assertRaises(DbtRuntimeError):
            config_from_parts_or_dicts(self.base_project_cfg, profile)

    def test_parse_columns_from_information_with_table_type_and_delta_provider(self):
        self.maxDiff = None
        rel_type = SparkRelation.get_relation_type.Table

        # Mimics the output of Spark in the information column
        information = (
            "Database: default_schema\n"
            "Table: mytable\n"
            "Owner: root\n"
            "Created Time: Wed Feb 04 18:15:00 UTC 1815\n"
            "Last Access: Wed May 20 19:25:00 UTC 1925\n"
            "Created By: Spark 3.0.1\n"
            "Type: MANAGED\n"
            "Provider: delta\n"
            "Statistics: 123456789 bytes\n"
            "Location: /mnt/vo\n"
            "Serde Library: org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe\n"
            "InputFormat: org.apache.hadoop.mapred.SequenceFileInputFormat\n"
            "OutputFormat: org.apache.hadoop.hive.ql.io.HiveSequenceFileOutputFormat\n"
            "Partition Provider: Catalog\n"
            "Partition Columns: [`dt`]\n"
            "Schema: root\n"
            " |-- col1: decimal(22,0) (nullable = true)\n"
            " |-- col2: string (nullable = true)\n"
            " |-- dt: date (nullable = true)\n"
            " |-- struct_col: struct (nullable = true)\n"
            " |    |-- struct_inner_col: string (nullable = true)\n"
        )
        relation = SparkRelation.create(
            schema="default_schema", identifier="mytable", type=rel_type, information=information
        )

        columns = SparkAdapter(
            self.target_http, get_context("spawn")
        ).parse_columns_from_information(relation)
        self.assertEqual(len(columns), 4)
        self.assertEqual(
            columns[0].to_column_dict(omit_none=False),
            {
                "table_database": None,
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "table_owner": "root",
                "column": "col1",
                "column_index": 0,
                "dtype": "decimal(22,0)",
                "numeric_scale": None,
                "numeric_precision": None,
                "char_size": None,
                "comment": None,
                "stats:bytes:description": "",
                "stats:bytes:include": True,
                "stats:bytes:label": "bytes",
                "stats:bytes:value": 123456789,
            },
        )

        self.assertEqual(
            columns[3].to_column_dict(omit_none=False),
            {
                "table_database": None,
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "table_owner": "root",
                "column": "struct_col",
                "column_index": 3,
                "dtype": "struct",
                "numeric_scale": None,
                "numeric_precision": None,
                "char_size": None,
                "comment": None,
                "stats:bytes:description": "",
                "stats:bytes:include": True,
                "stats:bytes:label": "bytes",
                "stats:bytes:value": 123456789,
            },
        )

    def test_parse_columns_from_information_with_view_type(self):
        self.maxDiff = None
        rel_type = SparkRelation.get_relation_type.View
        information = (
            "Database: default_schema\n"
            "Table: myview\n"
            "Owner: root\n"
            "Created Time: Wed Feb 04 18:15:00 UTC 1815\n"
            "Last Access: UNKNOWN\n"
            "Created By: Spark 3.0.1\n"
            "Type: VIEW\n"
            "View Text: WITH base (\n"
            "    SELECT * FROM source_table\n"
            ")\n"
            "SELECT col1, col2, dt FROM base\n"
            "View Original Text: WITH base (\n"
            "    SELECT * FROM source_table\n"
            ")\n"
            "SELECT col1, col2, dt FROM base\n"
            "View Catalog and Namespace: spark_catalog.default\n"
            "View Query Output Columns: [col1, col2, dt]\n"
            "Table Properties: [view.query.out.col.1=col1, view.query.out.col.2=col2, "
            "transient_lastDdlTime=1618324324, view.query.out.col.3=dt, "
            "view.catalogAndNamespace.part.0=spark_catalog, "
            "view.catalogAndNamespace.part.1=default]\n"
            "Serde Library: org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe\n"
            "InputFormat: org.apache.hadoop.mapred.SequenceFileInputFormat\n"
            "OutputFormat: org.apache.hadoop.hive.ql.io.HiveSequenceFileOutputFormat\n"
            "Storage Properties: [serialization.format=1]\n"
            "Schema: root\n"
            " |-- col1: decimal(22,0) (nullable = true)\n"
            " |-- col2: string (nullable = true)\n"
            " |-- dt: date (nullable = true)\n"
            " |-- struct_col: struct (nullable = true)\n"
            " |    |-- struct_inner_col: string (nullable = true)\n"
        )
        relation = SparkRelation.create(
            schema="default_schema", identifier="myview", type=rel_type, information=information
        )

        columns = SparkAdapter(
            self.target_http, get_context("spawn")
        ).parse_columns_from_information(relation)
        self.assertEqual(len(columns), 4)
        self.assertEqual(
            columns[1].to_column_dict(omit_none=False),
            {
                "table_database": None,
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "table_owner": "root",
                "column": "col2",
                "column_index": 1,
                "dtype": "string",
                "numeric_scale": None,
                "numeric_precision": None,
                "char_size": None,
                "comment": None,
            },
        )

        self.assertEqual(
            columns[3].to_column_dict(omit_none=False),
            {
                "table_database": None,
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "table_owner": "root",
                "column": "struct_col",
                "column_index": 3,
                "dtype": "struct",
                "numeric_scale": None,
                "numeric_precision": None,
                "char_size": None,
                "comment": None,
            },
        )

    def test_parse_columns_from_information_with_table_type_and_parquet_provider(self):
        self.maxDiff = None
        rel_type = SparkRelation.get_relation_type.Table

        information = (
            "Database: default_schema\n"
            "Table: mytable\n"
            "Owner: root\n"
            "Created Time: Wed Feb 04 18:15:00 UTC 1815\n"
            "Last Access: Wed May 20 19:25:00 UTC 1925\n"
            "Created By: Spark 3.0.1\n"
            "Type: MANAGED\n"
            "Provider: parquet\n"
            "Statistics: 1234567890 bytes, 12345678 rows\n"
            "Location: /mnt/vo\n"
            "Serde Library: org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe\n"
            "InputFormat: org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat\n"
            "OutputFormat: org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat\n"
            "Schema: root\n"
            " |-- col1: decimal(22,0) (nullable = true)\n"
            " |-- col2: string (nullable = true)\n"
            " |-- dt: date (nullable = true)\n"
            " |-- struct_col: struct (nullable = true)\n"
            " |    |-- struct_inner_col: string (nullable = true)\n"
        )
        relation = SparkRelation.create(
            schema="default_schema", identifier="mytable", type=rel_type, information=information
        )

        columns = SparkAdapter(
            self.target_http, get_context("spawn")
        ).parse_columns_from_information(relation)
        self.assertEqual(len(columns), 4)

        self.assertEqual(
            columns[2].to_column_dict(omit_none=False),
            {
                "table_database": None,
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "table_owner": "root",
                "column": "dt",
                "column_index": 2,
                "dtype": "date",
                "numeric_scale": None,
                "numeric_precision": None,
                "char_size": None,
                "comment": None,
                "stats:bytes:description": "",
                "stats:bytes:include": True,
                "stats:bytes:label": "bytes",
                "stats:bytes:value": 1234567890,
                "stats:rows:description": "",
                "stats:rows:include": True,
                "stats:rows:label": "rows",
                "stats:rows:value": 12345678,
            },
        )

        self.assertEqual(
            columns[3].to_column_dict(omit_none=False),
            {
                "table_database": None,
                "table_schema": relation.schema,
                "table_name": relation.name,
                "table_type": rel_type,
                "table_owner": "root",
                "column": "struct_col",
                "column_index": 3,
                "dtype": "struct",
                "numeric_scale": None,
                "numeric_precision": None,
                "char_size": None,
                "comment": None,
                "stats:bytes:description": "",
                "stats:bytes:include": True,
                "stats:bytes:label": "bytes",
                "stats:bytes:value": 1234567890,
                "stats:rows:description": "",
                "stats:rows:include": True,
                "stats:rows:label": "rows",
                "stats:rows:value": 12345678,
            },
        )


class TestListRelationsWithoutCaching(unittest.TestCase):
    @pytest.fixture(autouse=True)
    def set_up_fixtures(self, target_http):
        self.target_http = target_http

    def _make_adapter(self):
        return SparkAdapter(self.target_http, get_context("spawn"))

    def _make_schema_relation(self, adapter, schema="analytics"):
        return adapter.Relation.create(schema=schema, identifier="").without_identifier()

    def test_unknown_error_is_raised(self):
        """An unexpected error from the metastore should propagate rather than
        silently returning an empty list, which would cause incremental models
        to recreate tables and lose data (issue #1289)."""
        adapter = self._make_adapter()
        schema_relation = self._make_schema_relation(adapter)

        with mock.patch.object(
            adapter,
            "execute_macro",
            side_effect=DbtRuntimeError("Connection to Hive Metastore failed"),
        ):
            with self.assertRaises(DbtRuntimeError):
                adapter.list_relations_without_caching(schema_relation)

    def test_schema_not_found_returns_empty(self):
        """When the schema/database genuinely does not exist (legacy Hive
        'Database not found' message), an empty list should be returned."""
        adapter = self._make_adapter()
        schema_relation = self._make_schema_relation(adapter, schema="nonexistent")

        with mock.patch.object(
            adapter,
            "execute_macro",
            side_effect=DbtRuntimeError("Database not found"),
        ):
            result = adapter.list_relations_without_caching(schema_relation)
            self.assertEqual(result, [])


@pytest.mark.parametrize("not_found_msg", SCHEMA_NOT_FOUND_MESSAGES)
def test_all_schema_not_found_messages_return_empty(not_found_msg, target_http):
    """Every message in SCHEMA_NOT_FOUND_MESSAGES should cause
    list_relations_without_caching to return [] rather than raise.
    This covers engine-specific variants such as Spark SQL's [SCHEMA_NOT_FOUND]."""
    adapter = SparkAdapter(target_http, get_context("spawn"))
    schema_relation = adapter.Relation.create(
        schema="nonexistent", identifier=""
    ).without_identifier()

    with mock.patch.object(
        adapter,
        "execute_macro",
        side_effect=DbtRuntimeError(not_found_msg),
    ):
        result = adapter.list_relations_without_caching(schema_relation)
        assert result == []


@pytest.mark.parametrize("not_found_msg", TABLE_OR_VIEW_NOT_FOUND_MESSAGES)
def test_all_table_or_view_not_found_messages_return_empty(not_found_msg, target_http):
    """Every message in TABLE_OR_VIEW_NOT_FOUND_MESSAGES should cause
    list_relations_without_caching to return [] rather than raise.
    This covers Databricks/Simba errors like [TABLE_OR_VIEW_NOT_FOUND] that
    surface when a schema has no matching tables."""
    adapter = SparkAdapter(target_http, get_context("spawn"))
    schema_relation = adapter.Relation.create(
        schema="nonexistent", identifier=""
    ).without_identifier()

    with mock.patch.object(
        adapter,
        "execute_macro",
        side_effect=DbtRuntimeError(not_found_msg),
    ):
        result = adapter.list_relations_without_caching(schema_relation)
        assert result == []


ICEBERG_V2_ERROR = "SHOW TABLE EXTENDED is not supported for v2 tables"


class TestListRelationsIcebergV2Fallback(unittest.TestCase):
    """Tests for the Iceberg v2 fallback path inside list_relations_without_caching.

    When the primary SHOW TABLE EXTENDED macro raises the v2-table error, the adapter
    falls back to a SHOW TABLES macro.  Unexpected errors from *that* fallback should
    propagate rather than be swallowed.
    """

    @pytest.fixture(autouse=True)
    def set_up_fixtures(self, target_http):
        self.target_http = target_http

    def _make_adapter(self):
        return SparkAdapter(self.target_http, get_context("spawn"))

    def _make_schema_relation(self, adapter, schema="analytics"):
        return adapter.Relation.create(schema=schema, identifier="").without_identifier()

    def test_iceberg_v2_fallback_returns_relations(self):
        """When the primary macro raises the v2-table error, the fallback SHOW TABLES
        macro is called and its results are returned successfully."""
        adapter = self._make_adapter()
        schema_relation = self._make_schema_relation(adapter)

        fallback_rows = mock.MagicMock()
        fallback_rows.__iter__ = mock.Mock(return_value=iter([]))

        def execute_macro_side_effect(macro_name, *args, **kwargs):
            if macro_name == LIST_RELATIONS_MACRO_NAME:
                raise DbtRuntimeError(ICEBERG_V2_ERROR)
            return fallback_rows

        with mock.patch.object(adapter, "execute_macro", side_effect=execute_macro_side_effect):
            with mock.patch.object(
                adapter, "_build_spark_relation_list", return_value=[]
            ) as mock_build:
                result = adapter.list_relations_without_caching(schema_relation)
                self.assertEqual(result, [])
                mock_build.assert_called_once()

    def test_iceberg_v2_fallback_error_propagates(self):
        """If the fallback SHOW TABLES macro itself raises an unexpected error, that
        error should propagate rather than being silently swallowed."""
        adapter = self._make_adapter()
        schema_relation = self._make_schema_relation(adapter)

        def execute_macro_side_effect(macro_name, *args, **kwargs):
            if macro_name == LIST_RELATIONS_MACRO_NAME:
                raise DbtRuntimeError(ICEBERG_V2_ERROR)
            raise DbtRuntimeError("Unexpected fallback failure")

        with mock.patch.object(adapter, "execute_macro", side_effect=execute_macro_side_effect):
            with self.assertRaises(DbtRuntimeError):
                adapter.list_relations_without_caching(schema_relation)


class TestGetColumnsForCatalogIcebergFallback(unittest.TestCase):
    """Tests for _get_columns_for_catalog falling back to get_columns_in_relation
    when the information string (from the DESCRIBE EXTENDED / Iceberg v2 path)
    does not contain column definitions in the regex-parseable format."""

    @pytest.fixture(autouse=True)
    def set_up_fixtures(self, target_http):
        self.target_http = target_http

    def _make_adapter(self):
        return SparkAdapter(self.target_http, get_context("spawn"))

    def test_falls_back_to_get_columns_in_relation(self):
        """When parse_columns_from_information returns nothing,
        _get_columns_for_catalog should fall back to get_columns_in_relation."""
        adapter = self._make_adapter()

        # Information string with no ' |-- col: type (nullable = ...)' lines,
        # so parse_columns_from_information will return an empty list.
        information = "id: int\n" "name: string\n" "Provider: iceberg\n" "Owner: root\n"
        relation = SparkRelation.create(
            schema="default",
            identifier="orders",
            type=SparkRelation.get_relation_type.Table,
            information=information,
        )

        fallback_columns = [
            SparkColumn(
                table_database=None,
                table_schema="default",
                table_name="orders",
                table_type=SparkRelation.get_relation_type.Table,
                column_index=0,
                table_owner="root",
                column="id",
                dtype="int",
            ),
            SparkColumn(
                table_database=None,
                table_schema="default",
                table_name="orders",
                table_type=SparkRelation.get_relation_type.Table,
                column_index=1,
                table_owner="root",
                column="name",
                dtype="string",
            ),
        ]

        with mock.patch.object(
            adapter, "get_columns_in_relation", return_value=fallback_columns
        ) as mock_get_cols:
            result = list(adapter._get_columns_for_catalog(relation))

        mock_get_cols.assert_called_once_with(relation)
        self.assertEqual(len(result), 2)
        self.assertEqual(result[0]["column_name"], "id")
        self.assertEqual(result[0]["column_type"], "int")
        self.assertEqual(result[1]["column_name"], "name")
        self.assertEqual(result[1]["column_type"], "string")

    def test_does_not_fall_back_when_information_has_columns(self):
        """When parse_columns_from_information succeeds (SHOW TABLE EXTENDED path),
        get_columns_in_relation should NOT be called."""
        adapter = self._make_adapter()

        # Standard information string with the regex-parseable format
        information = (
            "Owner: root\n"
            "Schema: root\n"
            " |-- id: int (nullable = true)\n"
            " |-- name: string (nullable = true)\n"
        )
        relation = SparkRelation.create(
            schema="default",
            identifier="orders",
            type=SparkRelation.get_relation_type.Table,
            information=information,
        )

        with mock.patch.object(adapter, "get_columns_in_relation") as mock_get_cols:
            result = list(adapter._get_columns_for_catalog(relation))

        mock_get_cols.assert_not_called()
        self.assertEqual(len(result), 2)
        self.assertEqual(result[0]["column_name"], "id")
        self.assertEqual(result[1]["column_name"], "name")

    def test_fallback_propagates_runtime_error(self):
        """A failed DESCRIBE must not appear to be a successful empty catalog."""
        adapter = self._make_adapter()

        relation = SparkRelation.create(
            schema="default",
            identifier="orders",
            type=SparkRelation.get_relation_type.Table,
            information="Provider: iceberg\n",
        )

        with mock.patch.object(
            adapter,
            "get_columns_in_relation",
            side_effect=DbtRuntimeError("describe failed"),
        ):
            with self.assertRaisesRegex(DbtRuntimeError, "describe failed"):
                list(adapter._get_columns_for_catalog(relation))

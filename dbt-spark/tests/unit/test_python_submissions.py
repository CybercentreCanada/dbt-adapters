import sys
from types import SimpleNamespace
from unittest import mock

import pytest
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.spark.python_submissions import SparkSessionBasedClusterPythonJobHelper


def _helper(parsed_model, spark_session=None):
    credentials = SimpleNamespace(server_side_parameters={"spark.master": "local[2]"})
    return SparkSessionBasedClusterPythonJobHelper(parsed_model, credentials, spark_session)


def test_session_helper_uses_configured_builder_settings_and_compiled_model_context():
    parsed_model = {
        "config": {"materialized": "table", "submission_method": "spark_session_based_cluster"},
    }
    spark = SimpleNamespace(execution_observed=False)
    tzlocal = SimpleNamespace(get_localzone=mock.Mock())

    with (
        mock.patch.dict(sys.modules, {"tzlocal": tzlocal}),
        mock.patch(
            "dbt.adapters.spark.session.get_spark_session", return_value=spark
        ) as get_spark_session,
    ):
        _helper(parsed_model).submit(
            "assert model_config['materialized'] == 'table'\n" "spark.execution_observed = True"
        )

    get_spark_session.assert_called_once_with({"spark.master": "local[2]"})
    assert spark.execution_observed


def test_session_helper_preserves_model_exception_as_cause():
    tzlocal = SimpleNamespace(get_localzone=mock.Mock())

    with (
        mock.patch.dict(sys.modules, {"tzlocal": tzlocal}),
        pytest.raises(DbtRuntimeError, match="The Python model failed: model failed") as error,
    ):
        _helper({}, spark_session=SimpleNamespace()).submit("raise RuntimeError('model failed')")

    assert isinstance(error.value.__cause__, RuntimeError)
    assert str(error.value.__cause__) == "model failed"

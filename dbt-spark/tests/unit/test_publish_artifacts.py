import importlib.util
from pathlib import Path
from unittest.mock import Mock

import pytest
import requests


@pytest.fixture
def publisher(tmp_path, monkeypatch):
    path = Path(__file__).resolve().parents[2] / "scripts" / "publish_artifacts.py"
    spec = importlib.util.spec_from_file_location("publish_artifacts", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    config = tmp_path / "pypirc"
    config.write_text(
        "[private]\nrepository = https://example.test/repository/pypi/\n"
        "username = test\npassword = test%password\n"
    )
    dist = tmp_path / "dist"
    dist.mkdir()
    for name in ("dbt_spark-1.0.tar.gz", "dbt_spark-1.0-py3-none-any.whl"):
        (dist / name).touch()
    monkeypatch.setattr(
        module.sys,
        "argv",
        ["publish_artifacts", "--repository", "private", "--config-file", str(config), str(dist)],
    )
    monkeypatch.setattr(module.requests, "get", Mock())
    monkeypatch.setattr(module.subprocess, "run", Mock())
    return module, dist


@pytest.mark.parametrize("existing", [0, 1, 2])
def test_skips_entire_existing_version(publisher, existing):
    module, dist = publisher
    artifacts = sorted(dist.iterdir())
    response = module.requests.get.return_value
    response.status_code = 200
    response.text = "".join(
        f'<a href="../../files/{path.name}#sha256=abc">artifact</a>'
        for path in artifacts[:existing]
    )
    module.main()
    module.requests.get.assert_called_once_with(
        "https://example.test/repository/pypi/simple/dbt-spark/",
        auth=("test", "test%password"),
        headers={"Accept": "text/html"},
        timeout=60,
    )
    if existing:
        module.subprocess.run.assert_not_called()
    else:
        assert [call.args[0][-1] for call in module.subprocess.run.call_args_list] == [
            str(path) for path in artifacts
        ]


def test_missing_package_uploads_all_files(publisher):
    module, dist = publisher
    module.requests.get.return_value.status_code = 404
    module.main()
    assert [call.args[0][-1] for call in module.subprocess.run.call_args_list] == [
        str(path) for path in sorted(dist.iterdir())
    ]


def test_index_error_prevents_upload(publisher):
    module, _ = publisher
    response = module.requests.get.return_value
    response.status_code = 403
    response.raise_for_status.side_effect = requests.HTTPError("Forbidden")
    with pytest.raises(requests.HTTPError):
        module.main()
    module.subprocess.run.assert_not_called()


def test_other_version_does_not_block_release(publisher):
    module, dist = publisher
    response = module.requests.get.return_value
    response.status_code = 200
    response.text = '<a href="dbt_spark-0.9-py3-none-any.whl">old</a>'
    module.main()
    assert [call.args[0][-1] for call in module.subprocess.run.call_args_list] == [
        str(p) for p in sorted(dist.iterdir())
    ]


def test_mixed_versions_rejected(publisher):
    module, dist = publisher
    (dist / "dbt_spark-2.0.tar.gz").touch()
    module.requests.get.return_value.status_code = 404
    with pytest.raises(RuntimeError, match="same version"):
        module.main()
    module.subprocess.run.assert_not_called()


def test_mismatched_tag_rejected(publisher, monkeypatch):
    module, _ = publisher
    monkeypatch.setattr(
        module.sys, "argv", module.sys.argv + ["--release-tag", "refs/tags/dbt-spark/v2.0"]
    )
    module.requests.get.return_value.status_code = 404
    with pytest.raises(RuntimeError, match="tag"):
        module.main()
    module.subprocess.run.assert_not_called()


@pytest.mark.parametrize("confirmed", [False, True])
def test_upload_race_requires_confirmed_existing_file(publisher, confirmed):
    import subprocess

    module, dist = publisher
    first = sorted(dist.iterdir())[0]
    initial = Mock(status_code=404)
    after = Mock(status_code=200, text=f'<a href="{first.name}">file</a>' if confirmed else "")
    module.requests.get.side_effect = [initial, after]
    module.subprocess.run.side_effect = subprocess.CalledProcessError(1, ["twine"])
    if confirmed:
        module.main()
    else:
        with pytest.raises(subprocess.CalledProcessError):
            module.main()
    assert module.subprocess.run.call_count == 1

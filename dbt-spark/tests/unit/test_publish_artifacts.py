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
def test_uploads_only_missing_files(publisher, existing):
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
    if existing == 2:
        module.subprocess.run.assert_not_called()
    else:
        command = module.subprocess.run.call_args.args[0]
        assert command[-(2 - existing) :] == [str(path) for path in artifacts[existing:]]
        assert all(str(path) not in command for path in artifacts[:existing])


def test_missing_package_uploads_all_files(publisher):
    module, dist = publisher
    module.requests.get.return_value.status_code = 404
    module.main()
    assert module.subprocess.run.call_args.args[0][-2:] == [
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

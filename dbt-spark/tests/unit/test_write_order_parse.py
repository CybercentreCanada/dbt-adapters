import json

import pytest
from dbt.cli.main import dbtRunner


def write_project(
    path, materialized="table", language="sql", write_order=None, extra=None, query=None
):
    models = path / "models"
    models.mkdir(exist_ok=True)
    (path / "dbt_project.yml").write_text(
        "name: write_order_test\nversion: '1.0'\nconfig-version: 2\nprofile: local\n"
        "flags:\n  require_location_root: false\n"
    )
    (path / "profiles.yml").write_text(
        "local:\n  target: test\n  outputs:\n    test:\n"
        "      type: spark\n      method: session\n      host: localhost\n"
        "      schema: default\n      threads: 2\n"
    )
    config = {"materialized": materialized, "file_format": "iceberg", "database": "test_catalog"}
    config.update(extra or {})
    if language == "python":
        config["submission_method"] = "spark_session_based_cluster"
    if write_order is not None:
        config["write_order"] = write_order
    if language == "sql":
        code = (
            "{{ config("
            + ", ".join(f"{key}={value!r}" for key, value in config.items())
            + ") }}\n"
        )
        code += query or "select 1 as customer_id, 2 as total"
    else:
        code = (
            "def model(dbt, spark):\n"
            "    dbt.config("
            + ", ".join(f"{key}={value!r}" for key, value in config.items())
            + ")\n"
            f"    return spark.sql({(query or 'select 1 as customer_id, 2 as total')!r})\n"
        )
    (models / f"orders.{language if language == 'sql' else 'py'}").write_text(code)
    return config


@pytest.mark.parametrize("language", ["sql", "python"])
def test_model_parse_retains_write_order_configuration(tmp_path, language):
    write_project(tmp_path, language=language, write_order=["customer_id DESC"])
    result = dbtRunner().invoke(
        [
            "parse",
            "--no-partial-parse",
            "--project-dir",
            str(tmp_path),
            "--profiles-dir",
            str(tmp_path),
            "--log-path",
            str(tmp_path / "logs"),
        ]
    )
    assert result.success, str(result.exception)
    manifest = json.loads((tmp_path / "target" / "manifest.json").read_text())
    assert manifest["nodes"]["model.write_order_test.orders"]["config"]["write_order"] == [
        "customer_id DESC"
    ]


@pytest.mark.parametrize("materialized", ["ephemeral", "view", "streaming"])
def test_parse_rejects_explicit_order_on_unsupported_materializations(tmp_path, materialized):
    write_project(tmp_path, materialized=materialized, write_order=[])
    result = dbtRunner().invoke(
        [
            "parse",
            "--no-partial-parse",
            "--project-dir",
            str(tmp_path),
            "--profiles-dir",
            str(tmp_path),
            "--log-path",
            str(tmp_path / "logs"),
        ]
    )
    assert not result.success
    assert "write_order" in str(result.exception)


def test_model_and_seed_location_root_inherits_and_overrides_project_config(tmp_path):
    models = tmp_path / "models"
    model_overrides = models / "overrides"
    seeds = tmp_path / "seeds"
    seed_overrides = seeds / "overrides"
    model_overrides.mkdir(parents=True)
    seed_overrides.mkdir(parents=True)

    (tmp_path / "dbt_project.yml").write_text(
        "name: write_order_test\nversion: '1.0'\nconfig-version: 2\nprofile: local\n"
        "models:\n  write_order_test:\n"
        "    +location_root: /warehouse/models\n"
        "    overrides:\n      +location_root: /warehouse/models/overrides\n"
        "seeds:\n  write_order_test:\n"
        "    +location_root: /warehouse/seeds\n"
        "    overrides:\n      +location_root: /warehouse/seeds/overrides\n"
    )
    (tmp_path / "profiles.yml").write_text(
        "local:\n  target: test\n  outputs:\n    test:\n"
        "      type: spark\n      method: session\n      host: localhost\n"
        "      schema: default\n      threads: 2\n"
    )
    (models / "inherited.sql").write_text("select 1 as id")
    (model_overrides / "overridden.sql").write_text(
        "{{ config(location_root='/warehouse/models/direct') }}\nselect 1 as id"
    )
    (seeds / "inherited_seed.csv").write_text("id\n1\n")
    (seed_overrides / "overridden_seed.csv").write_text("id\n1\n")

    result = dbtRunner().invoke(
        [
            "parse",
            "--no-partial-parse",
            "--project-dir",
            str(tmp_path),
            "--profiles-dir",
            str(tmp_path),
            "--log-path",
            str(tmp_path / "logs"),
        ]
    )
    assert result.success, str(result.exception)

    manifest = json.loads((tmp_path / "target" / "manifest.json").read_text())
    nodes = manifest["nodes"]
    assert nodes["model.write_order_test.inherited"]["config"]["location_root"] == (
        "/warehouse/models"
    )
    assert nodes["model.write_order_test.overridden"]["config"]["location_root"] == (
        "/warehouse/models/direct"
    )
    assert nodes["seed.write_order_test.inherited_seed"]["config"]["location_root"] == (
        "/warehouse/seeds"
    )
    assert nodes["seed.write_order_test.overridden_seed"]["config"]["location_root"] == (
        "/warehouse/seeds/overrides"
    )

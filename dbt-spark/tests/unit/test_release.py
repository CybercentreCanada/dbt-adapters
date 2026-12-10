import importlib.util
from pathlib import Path
import subprocess
import shutil

REAL_CHANGIE = shutil.which("changie")

import pytest


@pytest.fixture
def release_module():
    path = Path(__file__).resolve().parents[2] / "scripts/release.py"
    spec = importlib.util.spec_from_file_location("spark_release", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(
    "component,expected", [("patch", "1.2.4"), ("minor", "1.3.0"), ("major", "2.0.0")]
)
def test_bump_components(release_module, component, expected):
    assert release_module.bump_version("1.2.3", component) == expected
    assert release_module.bump_version("1.2.3+cccs.4", component) == expected + "+cccs.4"


@pytest.fixture
def release_repo(release_module, tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    module = repo / "dbt-spark"
    module.mkdir(parents=True)
    remote = tmp_path / "remote.git"

    def git(*args):
        return subprocess.run(
            ["git", *args], cwd=repo, check=True, text=True, capture_output=True
        ).stdout.strip()

    git("init", "-b", "main")
    git("config", "user.name", "Release Test")
    git("config", "user.email", "release@example.test")
    git("init", "--bare", str(remote))
    git("remote", "add", "origin", str(remote))
    version = module / release_module.VERSION_FILE
    version.parent.mkdir(parents=True)
    version.write_text('version = "1.2.3+cccs.4"\n')
    (module / ".changes/unreleased").mkdir(parents=True)
    (module / ".changes/unreleased/fix.yaml").write_text("body: Test release notes\n")
    git("add", ".")
    git("commit", "-m", "Initial")
    git("push", "origin", "main")
    tools = tmp_path / "bin"
    tools.mkdir()
    changie = tools / "changie"
    changie.write_text(
        """#!/usr/bin/env python3
import sys
from pathlib import Path
if sys.argv[1] == 'batch':
    Path('.changes/' + sys.argv[2] + '.md').write_text('# Release notes\\nTest release notes\\n')
    Path('.changes/unreleased/fix.yaml').unlink()
else:
    Path('CHANGELOG.md').write_text('# Release notes\\nTest release notes\\n')
"""
    )
    changie.chmod(0o755)
    import os

    monkeypatch.setenv("PATH", str(tools) + os.pathsep + os.environ["PATH"])
    monkeypatch.setattr(release_module, "MODULE", module)
    # run's default cwd is bound at import time.
    original_run = release_module.run
    monkeypatch.setattr(release_module, "run", lambda *args: original_run(*args, cwd=module))
    return release_module, git, version, remote


def test_release_pushes_branch_and_annotated_notes_tag(release_repo):
    module, git, version, remote = release_repo
    module.release()
    tag = "dbt-spark/v1.2.3+cccs.5"
    assert '"1.2.3+cccs.5"' in version.read_text()
    assert git("cat-file", "-t", "refs/tags/" + tag) == "tag"
    assert "Test release notes" in git("tag", "-l", tag, "--format=%(contents)")
    assert git("rev-parse", "HEAD") == git("--git-dir=" + str(remote), "rev-parse", "main")
    assert git("--git-dir=" + str(remote), "rev-parse", tag + "^{}") == git("rev-parse", "HEAD")
    assert not git("status", "--porcelain")


def test_dry_run_does_not_mutate(release_repo):
    module, git, version, _ = release_repo
    before = git("rev-parse", "HEAD")
    module.release(dry_run=True)
    assert '"1.2.3+cccs.4"' in version.read_text()
    assert git("rev-parse", "HEAD") == before
    assert not git("tag", "--list")


def test_dirty_worktree_rejected(release_repo):
    module, _, version, _ = release_repo
    version.write_text('version = "1.2.3+cccs.3"\n')
    with pytest.raises(RuntimeError, match="clean"):
        module.release()


def test_remote_tag_collision_rejected(release_repo):
    module, git, _, remote = release_repo
    tag = "dbt-spark/v1.2.3+cccs.5"
    git("--git-dir=" + str(remote), "tag", tag, "main")
    with pytest.raises(RuntimeError, match="already exists on"):
        module.release()


def test_atomic_push_failure_leaves_both_remote_refs_unchanged(release_repo):
    module, git, _, remote = release_repo
    before = git("--git-dir=" + str(remote), "rev-parse", "main")
    hook = remote / "hooks/pre-receive"
    hook.write_text("#!/bin/sh\nexit 1\n")
    hook.chmod(0o755)
    with pytest.raises(subprocess.CalledProcessError):
        module.release()
    assert git("--git-dir=" + str(remote), "rev-parse", "main") == before
    assert not git("--git-dir=" + str(remote), "tag", "--list")


def test_pipeline_only_publishes_tag_ci():
    import yaml

    path = Path(__file__).resolve().parents[2] / "azure-pipelines.yml"
    pipeline = yaml.safe_load(path.read_text())
    assert pipeline["trigger"]["branches"] == {"exclude": ["*"]}
    assert pipeline["trigger"]["tags"] == {"include": ["dbt-spark/v*"]}
    assert pipeline["pr"] == "none"
    stage = pipeline["stages"][0]
    assert "refs/tags/dbt-spark/v" in stage["condition"]
    assert "IndividualCI" in stage["condition"]
    assert stage["jobs"][1]["condition"] == stage["condition"]
    assert "Release tag does not match" in stage["jobs"][0]["steps"][2]["script"]


@pytest.mark.skipif(REAL_CHANGIE is None, reason="Requires changie on PATH")
def test_real_changie_release_preserves_markdown_notes(release_repo, monkeypatch):
    import os

    module, git, _, remote = release_repo
    source = Path(__file__).resolve().parents[2]
    shutil.rmtree(module.MODULE / ".changes")
    shutil.copytree(source / ".changes", module.MODULE / ".changes")
    shutil.copy(source / ".changie.yaml", module.MODULE / ".changie.yaml")
    shutil.copy(source / "CHANGELOG.md", module.MODULE / "CHANGELOG.md")
    git("add", ".")
    git("commit", "-m", "Real changie configuration")
    monkeypatch.setenv("PATH", str(Path(REAL_CHANGIE).parent) + os.pathsep + os.environ["PATH"])
    module.release()
    tag = "dbt-spark/v1.2.3+cccs.5"
    notes = (module.MODULE / ".changes/1.2.3+cccs.5.md").read_text()
    assert "## dbt-spark" in notes
    assert git("tag", "-l", tag, "--format=%(contents)").strip() == notes.strip()
    assert git("--git-dir=" + str(remote), "rev-parse", tag + "^{}") == git("rev-parse", "HEAD")


@pytest.mark.parametrize(
    "version,remove,expected",
    [
        ("1.2.3+cccs.4.experimental", False, "1.2.3+cccs.5.experimental"),
        ("1.2.3+cccs.4.experimental", True, "1.2.3+cccs.5"),
        ("1.2.3+cccs.4", False, "1.2.3+cccs.5"),
        ("1.2.3+cccs.4", True, "1.2.3+cccs.5"),
        ("1.2.3+cccs.99.exp.preview", False, "1.2.3+cccs.100.exp.preview"),
    ],
)
def test_cccs_bump(release_module, version, remove, expected):
    assert release_module.bump_version(version, "cccs", remove) == expected


@pytest.mark.parametrize(
    "version", ["1.2.3", "1.2.3+other.4", "1.2.3+cccs.4experimental", "1.2.3+cccs.4."]
)
def test_cccs_requires_numeric_local_version(release_module, version):
    with pytest.raises(ValueError, match="CCCS options require"):
        release_module.bump_version(version, "cccs")
    with pytest.raises(ValueError, match="CCCS options require"):
        release_module.bump_version(version, "patch", True)


def test_patch_bump_can_remove_cccs_flag(release_module):
    assert release_module.bump_version("1.2.3+cccs.4.exp", "patch", True) == "1.2.4+cccs.4"


@pytest.mark.parametrize("remove", [False, True])
def test_cccs_release_tags_correct_version(release_repo, remove):
    module, git, version, remote = release_repo
    version.write_text('version = "1.2.3+cccs.4.experimental"\n')
    git("add", ".")
    git("commit", "-m", "Flagged version")
    module.release("cccs", remove_flag=remove)
    expected = "1.2.3+cccs.5" + ("" if remove else ".experimental")
    assert f'"{expected}"' in version.read_text()
    assert git("--git-dir=" + str(remote), "rev-parse", "dbt-spark/v" + expected + "^{}") == git(
        "rev-parse", "HEAD"
    )


@pytest.mark.parametrize("flag,expected", [("--keep-flag", False), ("--remove-flag", True)])
def test_cli_cccs_flag_options(release_module, monkeypatch, flag, expected):
    from unittest.mock import Mock
    import sys

    callback = Mock()
    monkeypatch.setattr(release_module, "release", callback)
    monkeypatch.setattr(sys, "argv", ["release.py", "cccs", flag, "--dry-run"])
    release_module.main()
    callback.assert_called_once_with("cccs", "origin", True, expected)


def test_cli_defaults_to_cccs_bump(release_module, monkeypatch):
    from unittest.mock import Mock
    import sys

    callback = Mock()
    monkeypatch.setattr(release_module, "release", callback)
    monkeypatch.setattr(sys, "argv", ["release.py"])
    release_module.main()
    callback.assert_called_once_with("cccs", "origin", False, False)


def test_commit_retries_when_hook_changes_release_notes(release_repo):
    module, git, _, remote = release_repo
    hook = Path(git("rev-parse", "--show-toplevel")) / ".git/hooks/pre-commit"
    hook.write_text(
        """#!/usr/bin/env python3
from pathlib import Path
marker = Path('.git/hooks/retried')
if not marker.exists():
    notes = Path('dbt-spark/.changes/1.2.3+cccs.5.md')
    notes.write_text(notes.read_text() + 'Hook formatting applied\\n')
    marker.touch()
    raise SystemExit(1)
"""
    )
    hook.chmod(0o755)
    module.release()
    tag = "dbt-spark/v1.2.3+cccs.5"
    assert "Hook formatting applied" in git("tag", "-l", tag, "--format=%(contents)")
    assert git("--git-dir=" + str(remote), "rev-parse", tag + "^{}") == git("rev-parse", "HEAD")
    assert not git("status", "--porcelain")


def test_commit_failure_without_edits_is_not_retried(release_repo):
    module, git, _, remote = release_repo
    root = Path(git("rev-parse", "--show-toplevel"))
    hook = root / ".git/hooks/pre-commit"
    hook.write_text(
        """#!/bin/sh
echo called >> .git/hooks/calls
echo "Real hook failure" >&2
exit 1
"""
    )
    hook.chmod(0o755)
    with pytest.raises(subprocess.CalledProcessError) as exc:
        module.release()
    assert "Real hook failure" in exc.value.stderr
    assert (root / ".git/hooks/calls").read_text().splitlines() == ["called"]
    assert not git("--git-dir=" + str(remote), "tag", "--list")


def test_resume_prepared_release_does_not_bump_again(release_repo):
    module, git, version, _ = release_repo
    version.write_text('version = "1.2.3+cccs.5"\n')
    module.run("changie", "batch", "1.2.3+cccs.5")
    module.run("changie", "merge")
    git("add", ".")
    module.release(resume=True)
    assert '"1.2.3+cccs.5"' in version.read_text()
    assert git("tag", "--list") == "dbt-spark/v1.2.3+cccs.5"


def test_resume_rejects_unrelated_changes(release_repo):
    module, _, _, _ = release_repo
    (module.MODULE / "unrelated.txt").write_text("keep this")
    with pytest.raises(RuntimeError, match="Unrelated"):
        module.release(resume=True)


def test_cli_reports_captured_hook_output(release_module, monkeypatch, capsys):
    from unittest.mock import Mock
    import sys

    error = subprocess.CalledProcessError(
        1, ["git", "commit"], output="Hook stdout", stderr="Hook stderr"
    )
    monkeypatch.setattr(release_module, "release", Mock(side_effect=error))
    monkeypatch.setattr(sys, "argv", ["release.py"])
    with pytest.raises(SystemExit):
        release_module.main()
    output = capsys.readouterr().err
    assert "Hook stdout" in output and "Hook stderr" in output

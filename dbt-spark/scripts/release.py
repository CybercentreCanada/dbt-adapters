#!/usr/bin/env python3
"""Bump dbt-spark, generate changie notes, and atomically push its branch and release tag."""

import argparse
from pathlib import Path
import re
import shutil
import subprocess

MODULE = Path(__file__).resolve().parents[1]
VERSION_FILE = Path("src/dbt/adapters/spark/__version__.py")
TAG_PREFIX = "dbt-spark/v"


def run(*args, cwd=MODULE):
    return subprocess.run(args, cwd=cwd, check=True, text=True, capture_output=True).stdout.strip()


def bump_version(version, component, remove_flag=False):
    match = re.fullmatch(r"(\d+)\.(\d+)\.(\d+)(\+[A-Za-z0-9.-]+)?", version)
    if not match:
        raise ValueError(f"Expected a stable major.minor.patch version, got {version!r}")
    parts = [int(value) for value in match.groups()[:3]]
    suffix = match.group(4) or ""
    if component == "cccs" or remove_flag:
        local = re.fullmatch(r"\+cccs\.(\d+)(\.[A-Za-z0-9]+(?:[.-][A-Za-z0-9]+)*)?", suffix)
        if not local:
            raise ValueError("CCCS options require +cccs.<number>[.<flag>], got " + repr(version))
        number = int(local.group(1)) + (component == "cccs")
        suffix = f"+cccs.{number}" + ("" if remove_flag else (local.group(2) or ""))
    if component == "cccs":
        return ".".join(map(str, parts)) + suffix
    index = ("major", "minor", "patch").index(component)
    parts[index] += 1
    parts[index + 1 :] = [0] * (2 - index)
    return ".".join(map(str, parts)) + suffix


def commit_release(version):
    paths = (str(VERSION_FILE), ".changes", "CHANGELOG.md")
    run("git", "add", "--", *paths)
    before = run("git", "diff", "--binary", "--", *paths)
    try:
        run("git", "commit", "-m", f"Release dbt-spark {version}")
    except subprocess.CalledProcessError:
        after = run("git", "diff", "--binary", "--", *paths)
        if after == before:
            raise
        verify_release_changes()
        # Only retry when hooks changed release files. Never bypass hooks.
        current = (MODULE / VERSION_FILE).read_text()
        if read_version(current) != version:
            raise RuntimeError("Commit hook changed the release version; inspect before retrying")
        print("Commit hooks changed release files; re-staging and retrying once")
        run("git", "add", "--", *paths)
        run("git", "commit", "-m", f"Release dbt-spark {version}")


def read_version(source):
    match = re.search(r'^version\s*=\s*[\'"]([^\'"]+)[\'"]', source, re.MULTILINE)
    if not match:
        raise ValueError(f"Cannot find version in {VERSION_FILE}")
    return match.group(1)


def verify_release_changes():
    prefix = run("git", "rev-parse", "--show-prefix")
    root = run("git", "rev-parse", "--show-toplevel")
    changed = run("git", "diff", "--name-only", "HEAD").splitlines()
    untracked = run("git", "-C", root, "ls-files", "--others", "--exclude-standard").splitlines()
    allowed = {prefix + str(VERSION_FILE), prefix + "CHANGELOG.md"}
    if any(
        path not in allowed and not path.startswith(prefix + ".changes/")
        for path in changed + untracked
    ):
        raise RuntimeError(
            "Unrelated changes found; commit or move them before resuming the release"
        )


def release(component="cccs", remote="origin", dry_run=False, remove_flag=False, resume=False):
    source = (MODULE / VERSION_FILE).read_text()
    match = re.search(r'^version\s*=\s*[\'"]([^\'"]+)[\'"]', source, re.MULTILINE)
    if not match:
        raise ValueError(f"Cannot find version in {VERSION_FILE}")
    version = match.group(1) if resume else bump_version(match.group(1), component, remove_flag)
    tag = TAG_PREFIX + version
    branch = run("git", "symbolic-ref", "--short", "HEAD")
    if resume:
        verify_release_changes()
    elif run("git", "status", "--porcelain", "--untracked-files=all"):
        raise RuntimeError("Release requires a clean repository, including untracked files")
    run("git", "check-ref-format", "refs/tags/" + tag)
    if run("git", "tag", "--list", tag):
        raise RuntimeError(f"Tag already exists locally: {tag}")
    existing = subprocess.run(
        ["git", "ls-remote", "--exit-code", "--tags", remote, "refs/tags/" + tag],
        cwd=MODULE,
        text=True,
        capture_output=True,
    )
    if existing.returncode == 0:
        raise RuntimeError(f"Tag already exists on {remote}: {tag}")
    if existing.returncode != 2:
        raise RuntimeError(f"Cannot check remote tags (git exit {existing.returncode})")
    if not shutil.which("changie"):
        raise RuntimeError("Install changie and put it on PATH before releasing")
    print(f"Release {match.group(1)} -> {version}; tag {tag}; branch {branch}; remote {remote}")
    if dry_run:
        print("Dry run: no files, commits, tags, or remote refs changed")
        return
    if not resume:
        # Preserve all other contents of the version module.
        (MODULE / VERSION_FILE).write_text(
            source[: match.start(1)] + version + source[match.end(1) :]
        )
        run("changie", "batch", version)
        run("changie", "merge")
    notes = MODULE / ".changes" / (version + ".md")
    if not notes.is_file() or not notes.read_text().strip():
        raise RuntimeError(f"Changie did not generate release notes: {notes}")
    commit_release(version)
    run("git", "tag", "--annotate", "--cleanup=verbatim", tag, "--file", str(notes))
    # Never force or push unrelated tags. Atomic push publishes both refs or neither.
    run("git", "push", "--atomic", remote, f"HEAD:refs/heads/{branch}", f"refs/tags/{tag}")
    print(f"Published branch {branch} and annotated tag {tag}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "component", nargs="?", choices=("major", "minor", "patch", "cccs"), default="cccs"
    )
    flags = parser.add_mutually_exclusive_group()
    flags.add_argument(
        "--keep-flag",
        dest="remove_flag",
        action="store_false",
        help="Keep the existing CCCS flag (default)",
    )
    flags.add_argument(
        "--remove-flag",
        dest="remove_flag",
        action="store_true",
        help="Remove the flag after +cccs.<number>",
    )
    parser.set_defaults(remove_flag=False)
    parser.add_argument("--remote", default="origin")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Commit and publish the already-prepared version without bumping again",
    )
    args = parser.parse_args()
    try:
        if args.resume:
            if args.remove_flag:
                parser.error("--resume cannot change the prepared version's flag")
            release(args.component, args.remote, args.dry_run, args.remove_flag, resume=True)
        else:
            release(args.component, args.remote, args.dry_run, args.remove_flag)
    except subprocess.CalledProcessError as exc:
        details = "\n".join(output.strip() for output in (exc.stdout, exc.stderr) if output)
        parser.exit(1, f"Release failed: {exc}\n{details}\n")
    except (ValueError, RuntimeError) as exc:
        parser.exit(1, f"Release failed: {exc}\n")


if __name__ == "__main__":
    main()

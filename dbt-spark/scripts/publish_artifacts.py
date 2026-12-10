"""Publish dbt-spark only when its version is absent from the private index."""

import argparse
import configparser
from html.parser import HTMLParser
from pathlib import Path
import subprocess
import sys
from urllib.parse import unquote, urlsplit

import requests
from packaging.utils import parse_sdist_filename, parse_wheel_filename, canonicalize_name
from packaging.version import Version


def artifact_version(filename):
    if filename.endswith(".whl"):
        name, version, _, _ = parse_wheel_filename(filename)
    elif filename.endswith(".tar.gz"):
        name, version = parse_sdist_filename(filename)
    else:
        raise ValueError(f"Unsupported distribution: {filename}")
    if canonicalize_name(name) != "dbt-spark":
        raise ValueError(f"Expected a dbt-spark distribution: {filename}")
    return version


class PackageLinks(HTMLParser):
    def __init__(self):
        super().__init__()
        self.filenames = set()

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            for name, value in attrs:
                if name == "href" and value:
                    self.filenames.add(unquote(urlsplit(value).path.rsplit("/", 1)[-1]))


def existing_artifacts(index_url, auth):
    response = requests.get(index_url, auth=auth, headers={"Accept": "text/html"}, timeout=60)
    links = PackageLinks()
    if response.status_code != 404:
        response.raise_for_status()
        links.feed(response.text)
    return links


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository", required=True)
    parser.add_argument("--config-file", required=True)
    parser.add_argument("--release-tag")
    parser.add_argument("dist", type=Path)
    args = parser.parse_args()

    config = configparser.ConfigParser(interpolation=None)
    with open(args.config_file) as config_file:
        config.read_file(config_file)
    repository = config[args.repository]
    index_url = repository["repository"].rstrip("/") + "/simple/dbt-spark/"
    auth = (repository["username"], repository["password"])
    links = existing_artifacts(index_url, auth)

    artifacts = sorted(
        path for path in args.dist.iterdir() if path.name.endswith((".whl", ".tar.gz"))
    )
    if not artifacts:
        raise RuntimeError("No distribution files found")
    versions = {artifact_version(path.name) for path in artifacts}
    if len(versions) != 1:
        raise RuntimeError("Release artifacts must all have the same version")
    version = versions.pop()
    if args.release_tag:
        prefix = "refs/tags/dbt-spark/v"
        if (
            not args.release_tag.startswith(prefix)
            or Version(args.release_tag[len(prefix) :]) != version
        ):
            raise RuntimeError("Release tag does not match distribution version")
    for filename in links.filenames:
        if filename.startswith(("dbt_spark-", "dbt-spark-")) and filename.endswith(
            (".whl", ".tar.gz")
        ):
            if artifact_version(filename) == version:
                print(f"Skipping existing version: dbt-spark {version}")
                return
    for artifact in artifacts:
        try:
            subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "twine",
                    "upload",
                    "--repository",
                    args.repository,
                    "--config-file",
                    args.config_file,
                    str(artifact),
                ],
                check=True,
            )
        except subprocess.CalledProcessError:
            # Twine's --skip-existing is unsupported on private repositories.
            # Ignore a rejected upload only if the index confirms this exact file
            # exists; unrelated authentication, network, and server errors fail.
            if artifact.name in existing_artifacts(index_url, auth).filenames:
                print(f"Skipping concurrently published version: dbt-spark {version}")
                return
            raise


if __name__ == "__main__":
    main()

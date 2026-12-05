"""Publish only dbt-spark distribution files missing from the private index."""

import argparse
import configparser
from html.parser import HTMLParser
from pathlib import Path
import subprocess
import sys
from urllib.parse import unquote, urlsplit

import requests


class PackageLinks(HTMLParser):
    def __init__(self):
        super().__init__()
        self.filenames = set()

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            for name, value in attrs:
                if name == "href" and value:
                    self.filenames.add(unquote(urlsplit(value).path.rsplit("/", 1)[-1]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository", required=True)
    parser.add_argument("--config-file", required=True)
    parser.add_argument("dist", type=Path)
    args = parser.parse_args()

    config = configparser.ConfigParser(interpolation=None)
    with open(args.config_file) as config_file:
        config.read_file(config_file)
    repository = config[args.repository]
    index_url = repository["repository"].rstrip("/") + "/simple/dbt-spark/"
    response = requests.get(
        index_url,
        auth=(repository["username"], repository["password"]),
        headers={"Accept": "text/html"},
        timeout=60,
    )
    links = PackageLinks()
    if response.status_code != 404:
        response.raise_for_status()
        links.feed(response.text)

    artifacts = sorted(
        path for path in args.dist.iterdir() if path.name.endswith((".whl", ".tar.gz"))
    )
    if not artifacts:
        raise RuntimeError("No distribution files found")
    missing = []
    for artifact in artifacts:
        if artifact.name in links.filenames:
            print(f"Skipping existing artifact: {artifact.name}")
        else:
            missing.append(str(artifact))
    if missing:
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
                "--verbose",
                *missing,
            ],
            check=True,
        )
    else:
        print("All distribution files already exist; nothing to upload.")


if __name__ == "__main__":
    main()

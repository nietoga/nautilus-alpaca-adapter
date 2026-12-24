"""Check the distribution metadata and prepare the matching GitHub notes."""

import argparse
import re
import tarfile
import tomllib
import zipfile
from email.parser import BytesParser
from pathlib import Path

PROJECT = "nautilus-alpaca-adapter"


def release_notes(version: str, tag: str, changelog: str) -> str:
    if not re.fullmatch(r"(?:0|[1-9]\d*)(?:\.(?:0|[1-9]\d*)){2}", version):
        raise ValueError("Use a three-part release version")
    if tag != f"v{version}":
        raise ValueError(f"Expected tag v{version}, got {tag}")
    sections = re.split(r"^## ", changelog, flags=re.MULTILINE)[1:]
    titles = [s.partition("\n")[0].strip() for s in sections]
    if not titles or titles[0] != version or titles.count(version) != 1:
        raise ValueError("Make the release version the first unique changelog heading")
    notes = sections[0].partition("\n")[2].strip()
    if not notes:
        raise ValueError("Empty release notes")
    return notes + "\n"


def check_dist(directory: Path, version: str) -> None:
    stem = f"{PROJECT.replace('-', '_')}-{version}"
    wheel = directory / f"{stem}-py3-none-any.whl"
    source = directory / f"{stem}.tar.gz"
    if {p for p in directory.iterdir() if not p.name.startswith(".")} != {
        wheel,
        source,
    }:
        raise ValueError("Expected exactly one matching wheel and source archive")
    with zipfile.ZipFile(wheel) as archive:
        metadata = archive.read(f"{stem}.dist-info/METADATA")
    with tarfile.open(source) as tar:
        entry = tar.extractfile(f"{stem}/PKG-INFO")
        if entry is None:
            raise ValueError("Missing source metadata")
        source_metadata = entry.read()
    for data in (metadata, source_metadata):
        info = BytesParser().parsebytes(data)
        if info["Name"] != PROJECT or info["Version"] != version:
            raise ValueError("Distribution metadata does not match release")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tag")
    args = parser.parse_args()
    version = tomllib.loads(Path("pyproject.toml").read_text())["project"]["version"]
    notes = release_notes(
        version, args.tag or f"v{version}", Path("CHANGELOG.md").read_text()
    )
    check_dist(Path("dist"), version)
    print(notes, end="")

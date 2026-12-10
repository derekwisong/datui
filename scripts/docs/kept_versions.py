#!/usr/bin/env python3
"""The releases whose docs the site keeps: the newest patch of each minor.

Usage:
    kept_versions.py              print the kept v* tags, oldest first
    kept_versions.py --prune DIR  remove DIR/<tag> books of releases not kept

Patch releases rarely change the docs, and a book per tag took the site toward
GitHub Pages' 1 GB. A pruned release's URLs reach the kept book of its minor
through the site's 404.html (rebuild_index.py).
"""

from __future__ import annotations

import shutil
import subprocess
import sys
from pathlib import Path

from rebuild_index import parse_version


def kept(tags: list[str]) -> list[str]:
    """The newest patch of each minor among tags, oldest first; others are ignored."""
    newest: dict[tuple[int, int], tuple[tuple[int, int, int], str]] = {}
    for tag in tags:
        version = parse_version(tag)
        if version is None:
            continue
        minor = version[:2]
        if minor not in newest or version > newest[minor][0]:
            newest[minor] = (version, tag)
    return [tag for _, tag in sorted(newest.values())]


def git_tags() -> list[str]:
    out = subprocess.run(["git", "tag", "-l", "v*"], capture_output=True, text=True, check=True).stdout
    return out.split()


def prune(book: Path, keep: list[str]) -> list[str]:
    """Remove release books under book that keep does not name. Returns their names."""
    removed = []
    for path in sorted(book.iterdir()) if book.is_dir() else []:
        if path.is_dir() and parse_version(path.name) is not None and path.name not in keep:
            shutil.rmtree(path)
            removed.append(path.name)
    return removed


def main(argv: list[str]) -> int:
    keep = kept(git_tags())
    if not argv:
        print("\n".join(keep))
        return 0
    if len(argv) == 2 and argv[0] == "--prune":
        removed = prune(Path(argv[1]), keep)
        print(f"Kept {len(keep)} release books; removed {len(removed)}")
        return 0
    print("Usage: kept_versions.py [--prune DIR]", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

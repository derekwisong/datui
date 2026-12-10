#!/usr/bin/env python3
"""Select the CI jobs for a complete PR or main-branch diff."""

import os
from pathlib import PurePosixPath
import re
import subprocess
import sys


DOC_FILES = {
    # Run by no CI job; zizmor (security.yml) reads it whatever the scope.
    ".github/workflows/build-and-publish-docs.yml",
    "README.md",
    "book.toml",
    "crates/datui-cli/README.md",
    # These manpages are generated in part from mdBook chapters.
    "crates/datui-cli/man/datui-formats.7",
    "crates/datui-cli/man/datui-query.7",
    "crates/datui-lib/README.md",
    "docs/night-market.css",
    "python/README.md",
    "scripts/docs/index.html.j2",
}
DOC_SECTIONS = {"formats", "for-developers", "getting-started", "reference", "user-guide"}
DEMO_MEDIA = {".gif", ".png", ".webm"}


def is_doc_path(name: str) -> bool:
    path = PurePosixPath(name)
    root = path.parts[0]
    return (
        name in DOC_FILES
        or (
            root == "docs"
            and path.suffix == ".md"
            and (len(path.parts) == 2 or path.parts[1] in DOC_SECTIONS)
        )
        or (root == "demos" and path.suffix in DEMO_MEDIA)
        # The docs scope runs their tests (test.sh docs) and the index render.
        # Not the TOML beside them: Rust tests and gen_docs read it.
        or (path.parent == PurePosixPath("scripts/docs") and path.suffix == ".py")
    )


def git(*args: str) -> bytes:
    return subprocess.check_output(["git", *args])


def classify(event: str, base: str, head: str) -> str:
    if event not in {"pull_request", "push"}:
        return "full"
    if any(not re.fullmatch(r"[0-9a-f]{40}", rev) for rev in (base, head)):
        return "full"

    try:
        if event == "pull_request":
            base = git("merge-base", base, head).decode("ascii").strip()
        # Include both sides of renames. Raw modes also exclude symlinks and submodules.
        diff = git("diff", "--raw", "-z", "--no-renames", base, head, "--")
    except (OSError, subprocess.CalledProcessError) as exc:
        print(f"Could not read the changed paths; running full CI ({exc}).", file=sys.stderr)
        return "full"

    fields = diff.rstrip(b"\0").split(b"\0")
    if not diff or len(fields) % 2:
        return "full"
    for record, path in zip(fields[::2], fields[1::2], strict=True):
        old_mode, new_mode, _, _, status = record[1:].split()
        if (
            status not in {b"A", b"D", b"M"}
            or {old_mode, new_mode} - {b"000000", b"100644"}
            or not is_doc_path(os.fsdecode(path))
        ):
            return "full"
    return "docs"


if __name__ == "__main__":
    print(classify(*sys.argv[1:]))

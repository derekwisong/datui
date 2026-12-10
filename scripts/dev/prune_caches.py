#!/usr/bin/env python3
"""Choose main's replaced cargo cache entries for deletion.

Reads the Actions cache API's entries (a JSON list, or pages of {"actions_caches": [...]})
on stdin and prints the ids to delete, one per line.

rust-cache names an entry v0-rust-<shared-key>-<os>-<arch>-<toolchain and env hash>-<lockfile
hash>. A lockfile or toolchain change saves a whole new set under new hashes, and the
old set waits out GitHub's 7 days unread, which pushed the repository past its 10 GB and
evicted entries still in use. Of the entries one job and platform has, the one used last
stays: the run that saves a new entry restores the old one first, and a run that went
back to an old lockfile restores that one by its exact name.
"""

import json
import sys

PREFIX = "v0-rust-"


def job_of(key: str) -> str | None:
    """The key without its two hashes, or None if it is not a rust-cache key."""
    if not key.startswith(PREFIX):
        return None
    parts = key.split("-")
    if len(parts) < 6:
        return None
    return "-".join(parts[:-2])


def replaced(entries: list[dict]) -> list[int]:
    kept: dict[str, dict] = {}
    doomed: list[int] = []
    for entry in entries:
        job = job_of(entry["key"])
        if job is None or entry.get("ref") != "refs/heads/main":
            continue
        rank = (entry["last_accessed_at"], entry["created_at"])
        held = kept.get(job)
        if held is None:
            kept[job] = entry
        elif rank > (held["last_accessed_at"], held["created_at"]):
            doomed.append(held["id"])
            kept[job] = entry
        else:
            doomed.append(entry["id"])
    return sorted(doomed)


def read_entries(text: str) -> list[dict]:
    # `gh api --paginate --slurp` gives a list of pages; a plain list is accepted too.
    data = json.loads(text)
    if isinstance(data, dict):
        data = [data]
    entries = []
    for item in data:
        if isinstance(item, dict) and "actions_caches" in item:
            entries.extend(item["actions_caches"])
        else:
            entries.append(item)
    return entries


if __name__ == "__main__":
    for cache_id in replaced(read_entries(sys.stdin.read())):
        print(cache_id)

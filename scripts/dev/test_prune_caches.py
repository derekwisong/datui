"""Which of main's cargo cache entries the prune deletes."""

import json
import unittest

from prune_caches import job_of, read_entries, replaced

MAIN = "refs/heads/main"


def entry(id, key, accessed, created=None, ref=MAIN):
    return {"id": id, "key": key, "ref": ref, "last_accessed_at": accessed,
            "created_at": created or accessed}


class PruneCachesTests(unittest.TestCase):
    def test_job_is_the_key_without_its_hashes(self):
        self.assertEqual(job_of("v0-rust-windows-pr-Windows_NT-x64-cd0d13b7-213b8394"),
                         "v0-rust-windows-pr-Windows_NT-x64")
        self.assertEqual(job_of("v0-rust-tests-Linux-x64-b235f137-213b8394"), "v0-rust-tests-Linux-x64")
        self.assertIsNone(job_of("sample-data-v1-Linux-X64-py3.14.10-cc23"))
        self.assertIsNone(job_of("v0-rust-short"))

    def test_a_lockfile_change_drops_the_old_entry(self):
        caches = [
            entry(1, "v0-rust-tests-Linux-x64-b235f137-213b8394", "2026-12-10T10:00:00Z", "2026-12-01T00:00:00Z"),
            entry(2, "v0-rust-tests-Linux-x64-b235f137-9f1e77aa", "2026-12-10T10:20:00Z"),
            entry(3, "v0-rust-windows-pr-Windows_NT-x64-cd0d13b7-213b8394", "2026-12-10T10:05:00Z"),
        ]
        self.assertEqual(replaced(caches), [1])

    def test_a_toolchain_change_drops_the_old_entry_too(self):
        caches = [
            entry(1, "v0-rust-clippy-Linux-x64-aaaaaaaa-213b8394", "2026-12-09T10:00:00Z"),
            entry(2, "v0-rust-clippy-Linux-x64-bbbbbbbb-213b8394", "2026-12-10T10:00:00Z"),
        ]
        self.assertEqual(replaced(caches), [1])

    def test_going_back_to_an_old_lockfile_keeps_the_entry_restored_last(self):
        caches = [
            entry(1, "v0-rust-tests-Linux-x64-b235f137-213b8394", "2026-12-10T12:00:00Z", "2026-12-01T00:00:00Z"),
            entry(2, "v0-rust-tests-Linux-x64-b235f137-9f1e77aa", "2026-12-10T10:00:00Z", "2026-12-10T10:00:00Z"),
        ]
        self.assertEqual(replaced(caches), [2])

    def test_platforms_and_targets_are_separate_jobs(self):
        caches = [
            entry(1, "v0-rust-tests-Linux-x64-b235f137-213b8394", "2026-12-10T10:00:00Z"),
            entry(2, "v0-rust-tests-Windows_NT-x64-cd0d13b7-213b8394", "2026-12-09T10:00:00Z"),
            entry(3, "v0-rust-tests-Darwin-arm64-420c600e-213b8394", "2026-12-08T10:00:00Z"),
        ]
        self.assertEqual(replaced(caches), [])

    def test_other_refs_and_other_caches_are_left_alone(self):
        caches = [
            entry(1, "v0-rust-tests-Linux-x64-b235f137-213b8394", "2026-12-09T10:00:00Z", ref="refs/tags/v0.5.0"),
            entry(2, "v0-rust-tests-Linux-x64-b235f137-9f1e77aa", "2026-12-10T10:00:00Z"),
            entry(3, "docs-book-Linux-06d6ab333fa2f06a", "2026-12-01T10:00:00Z"),
            entry(4, "docs-book-Linux-0000000000000000", "2026-12-10T10:00:00Z"),
        ]
        self.assertEqual(replaced(caches), [])

    def test_reads_slurped_pages_and_plain_lists(self):
        a = entry(1, "v0-rust-tests-Linux-x64-b235f137-213b8394", "2026-12-09T10:00:00Z")
        b = entry(2, "v0-rust-tests-Linux-x64-b235f137-9f1e77aa", "2026-12-10T10:00:00Z")
        pages = json.dumps([{"total_count": 2, "actions_caches": [a]}, {"total_count": 2, "actions_caches": [b]}])
        self.assertEqual(replaced(read_entries(pages)), [1])
        self.assertEqual(replaced(read_entries(json.dumps([a, b]))), [1])


if __name__ == "__main__":
    unittest.main()

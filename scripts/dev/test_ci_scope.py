"""Exercise CI classification with the same Git diffs Actions sees."""

from pathlib import Path
import os
import subprocess
from tempfile import TemporaryDirectory
import unittest

from ci_scope import classify


class CiScopeTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        cwd = Path.cwd()
        self.addCleanup(os.chdir, cwd)
        os.chdir(temp.name)
        self.git("init", "-q")
        self.git("config", "user.email", "test@example.com")
        self.git("config", "user.name", "Test")
        self.base = self.commit("src/main.rs")

    def git(self, *args):
        return subprocess.check_output(["git", *args], text=True).strip()

    def commit(self, *paths):
        for name in paths:
            path = Path(name)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("test\n", encoding="utf-8")
        self.git("add", "-A")
        self.git("commit", "-qm", "test")
        return self.git("rev-parse", "HEAD")

    def test_homepage_readme_and_markdown_used_by_tests(self):
        head = self.commit("scripts/docs/index.html.j2", "README.md", "docs/user-guide/copying.md")
        self.assertEqual(classify("pull_request", self.base, head), "docs")
        self.assertEqual(classify("push", self.base, head), "docs")

    def test_docs_scripts_and_docs_workflow(self):
        head = self.commit(
            "scripts/docs/search_hints.py",
            "scripts/docs/test_search_hints.py",
            ".github/workflows/build-and-publish-docs.yml",
        )
        self.assertEqual(classify("pull_request", self.base, head), "docs")
        for name in ["scripts/docs/doc_datasets.toml", "scripts/docs/install.toml",
                     "scripts/docs/lib/helper.py", "scripts/dev/ci_scope.py",
                     ".github/workflows/release.yml", ".github/workflows/ci.yml"]:
            other = self.commit(name)
            self.assertEqual(classify("pull_request", head, other), "full", name)
            head = other

    def test_mixed_change_and_non_docs_files_require_full_ci(self):
        head = self.commit("docs/introduction.md", "src/version.rs")
        self.assertEqual(classify("pull_request", self.base, head), "full")
        data = self.commit("docs/examples/data.csv")
        self.assertEqual(classify("pull_request", head, data), "full")

    def test_generated_manpages_follow_their_mdbook_chapters(self):
        head = self.commit(
            "docs/reference/query-syntax.md",
            "crates/datui-cli/man/datui-formats.7",
            "crates/datui-cli/man/datui-query.7",
        )
        self.assertEqual(classify("pull_request", self.base, head), "docs")

    def test_rename_to_a_docs_path_cannot_hide_a_source_deletion(self):
        self.git("mv", "src/main.rs", "README.md")
        head = self.commit()
        self.assertEqual(classify("push", self.base, head), "full")

    def test_symlinks_are_not_classified_as_docs(self):
        Path("README.md").symlink_to("src/main.rs")
        head = self.commit()
        self.assertEqual(classify("push", self.base, head), "full")

    def test_pr_uses_merge_base_to_exclude_unrelated_target_changes(self):
        target = self.commit("src/version.rs")
        self.git("checkout", "--detach", self.base)
        head = self.commit("docs/introduction.md")
        self.assertEqual(classify("pull_request", target, head), "docs")

    def test_invalid_or_empty_diff_uses_full_ci(self):
        self.assertEqual(classify("push", "0" * 40, self.base), "full")
        self.assertEqual(classify("push", self.base, self.base), "full")
        self.assertEqual(classify("workflow_dispatch", self.base, self.base), "full")

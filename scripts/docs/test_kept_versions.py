"""Which release books the site keeps, and where the 404 page sends the rest."""
import json
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

import kept_versions

HERE = Path(__file__).parent


class KeptVersionsTests(unittest.TestCase):
    def test_newest_patch_of_each_minor(self):
        tags = ["v0.2.0", "v0.2.56", "v0.2.9", "v0.3.2", "v0.3.10", "v0.4.0", "v1.0.0", "v0.5.0-rc.1", "vnext"]
        self.assertEqual(kept_versions.kept(tags), ["v0.2.56", "v0.3.10", "v0.4.0", "v1.0.0"])
        self.assertEqual(kept_versions.kept([]), [])

    def test_prune_removes_only_release_books_not_kept(self):
        with tempfile.TemporaryDirectory() as temp:
            book = Path(temp)
            for name in ["v0.4.9", "v0.4.15", "v0.5.0", "latest", "dev", "demos"]:
                (book / name).mkdir()
            (book / "index.html").write_text("home")
            removed = kept_versions.prune(book, ["v0.4.15", "v0.5.0"])
            self.assertEqual(removed, ["v0.4.9"])
            self.assertEqual(sorted(p.name for p in book.iterdir()),
                             ["demos", "dev", "index.html", "latest", "v0.4.15", "v0.5.0"])
        self.assertEqual(kept_versions.prune(Path(temp) / "missing", []), [])


@unittest.skipUnless(shutil.which("node"), "node runs the 404 page's script")
class NotFoundTests(unittest.TestCase):
    MINORS = {"v0.2": "v0.2.56", "v0.4": "v0.4.15", "v0.5": "v0.5.0"}

    def target(self, path, base="/datui/"):
        script = (HERE / "not_found.js").read_text() + (
            f"\nconsole.log(JSON.stringify(datuiNotFound({json.dumps(path)}, {json.dumps(base)}, "
            f"{json.dumps(self.MINORS)})));"
        )
        out = subprocess.run(["node", "-e", script], capture_output=True, text=True, check=True).stdout
        return json.loads(out)

    def test_a_pruned_patch_goes_to_its_minors_book(self):
        self.assertEqual(self.target("/datui/v0.4.9/user-guide/charting.html"),
                         "/datui/v0.4.15/user-guide/charting.html")
        self.assertEqual(self.target("/datui/v0.4.9/"), "/datui/v0.4.15/")
        self.assertEqual(self.target("/datui/v0.4.9"), "/datui/v0.4.15/")
        self.assertEqual(self.target("/datui/v0.4/"), "/datui/v0.4.15/")

    def test_a_page_its_minors_book_lacks_goes_to_that_book(self):
        self.assertEqual(self.target("/datui/v0.4.15/gone.html"), "/datui/v0.4.15/")
        self.assertIsNone(self.target("/datui/v0.4.15/"))

    def test_a_release_never_kept_goes_to_latest(self):
        self.assertEqual(self.target("/datui/v0.1.0/introduction.html"), "/datui/latest/introduction.html")

    def test_anything_else_shows_the_page(self):
        for path in ["/datui/latest/gone.html", "/datui/dev/gone.html", "/datui/nothing",
                     "/other/v0.4.9/x.html", "/datui/vnext/x.html"]:
            self.assertIsNone(self.target(path), path)


if __name__ == "__main__":
    unittest.main()

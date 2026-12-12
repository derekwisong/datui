"""Canonical links, noindex, banners and the sitemap the deployed site carries."""
import re
import tempfile
import unittest
from pathlib import Path

import search_hints
from rebuild_index import SITE_URL

LATEST = SITE_URL + "latest/"


def chapter(title="Chapter"):
    return (
        "<!DOCTYPE HTML>\n<html>\n<head>\n<!-- Book generated using mdBook -->\n"
        f"<title>{title}</title>\n</head>\n<body><main>\n<h1>{title}</h1>\n</main></body></html>\n"
    )


REDIRECT = (
    '<!DOCTYPE HTML>\n<html><head><!-- Book generated using mdBook -->\n<title>Redirecting...</title>\n'
    '<meta http-equiv="refresh" content="0; URL=introduction.html">\n'
    '<link rel="canonical" href="introduction.html">\n</head><body></body></html>\n'
)


class SearchHintsTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.site = Path(temp.name)
        (self.site / "index.html").write_text("<html>home</html>")

    def page(self, path, text=None):
        p = self.site / path
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(chapter() if text is None else text)
        return p

    def book(self, name, pages=("index.html", "introduction.html", "user-guide/charting.html", "print.html")):
        for rel in pages:
            self.page(f"{name}/{rel}")

    def read(self, path):
        return (self.site / path).read_text()

    def canonical(self, path):
        found = re.findall(r'<link rel="canonical" href="([^"]*)">', self.read(path))
        return found[0] if len(found) == 1 else found or None

    def noindex(self, path):
        return '<meta name="robots" content="noindex">' in self.read(path)

    def site_with_releases(self):
        self.book("v0.4.0", ("index.html", "introduction.html", "user-guide/gone.html", "print.html"))
        self.book("v0.5.0")
        self.book("latest")
        self.book("dev", ("index.html", "introduction.html", "user-guide/new-feature.html"))

    def test_latest_chapters_point_at_themselves_as_mdbook_would(self):
        self.site_with_releases()
        search_hints.apply(self.site)
        self.assertEqual(self.canonical("latest/index.html"), LATEST)
        self.assertEqual(self.canonical("latest/introduction.html"), LATEST + "introduction.html")
        self.assertEqual(self.canonical("latest/user-guide/charting.html"), LATEST + "user-guide/charting.html")
        self.assertFalse(self.noindex("latest/introduction.html"))
        # Upstream places it right after the title.
        self.assertIn('</title>\n        <link rel="canonical"', self.read("latest/introduction.html"))
        self.assertNotIn("datui-version-banner", self.read("latest/introduction.html"))

    def test_other_books_point_at_latest_or_are_noindex(self):
        self.site_with_releases()
        search_hints.apply(self.site)
        self.assertEqual(self.canonical("v0.5.0/user-guide/charting.html"), LATEST + "user-guide/charting.html")
        self.assertEqual(self.canonical("v0.4.0/index.html"), LATEST)
        self.assertIsNone(self.canonical("v0.4.0/user-guide/gone.html"))
        self.assertTrue(self.noindex("v0.4.0/user-guide/gone.html"))
        self.assertTrue(self.noindex("dev/user-guide/new-feature.html"))
        self.assertEqual(self.canonical("dev/introduction.html"), LATEST + "introduction.html")
        # Google treats noindex with a canonical as conflicting; a page carries one.
        for book in ["v0.4.0", "v0.5.0", "dev"]:
            for page in (self.site / book).rglob("*.html"):
                text = page.read_text()
                self.assertFalse('rel="canonical"' in text and 'name="robots"' in text, page)

    def test_a_redirect_in_latest_is_not_a_target(self):
        self.book("v0.4.0", ("index.html", "old.html"))
        self.book("latest", ("index.html",))
        self.page("latest/old.html", REDIRECT)
        search_hints.apply(self.site)
        self.assertTrue(self.noindex("v0.4.0/old.html"))
        self.assertEqual(self.read("latest/old.html"), REDIRECT)

    def test_print_and_toc_are_noindex_everywhere_and_never_doubled(self):
        self.site_with_releases()
        self.page("latest/toc.html", chapter().replace("</title>", '</title>\n<meta name="robots" content="noindex">'))
        search_hints.apply(self.site)
        for path in ["latest/print.html", "v0.4.0/print.html", "latest/toc.html"]:
            self.assertTrue(self.noindex(path), path)
            self.assertIsNone(self.canonical(path), path)
        self.assertEqual(self.read("latest/toc.html").count('name="robots"'), 1)

    def test_a_canonical_mdbook_wrote_is_kept(self):
        self.book("latest", ("index.html",))
        theirs = chapter().replace("</title>", '</title>\n<link rel="canonical" href="https://example.org/x">')
        self.page("latest/introduction.html", theirs)
        self.page("v0.5.0/index.html")
        self.page("v0.5.0/introduction.html", theirs)
        search_hints.apply(self.site)
        self.assertEqual(self.read("latest/introduction.html"), theirs)
        self.assertEqual(self.canonical("v0.5.0/introduction.html"), "https://example.org/x")

    def test_banners_on_older_releases_and_dev_link_to_the_current_page(self):
        self.site_with_releases()
        search_hints.apply(self.site)
        old = self.read("v0.4.0/introduction.html")
        self.assertIn("datui v0.4.0, an older release", old)
        self.assertIn('href="../latest/introduction.html"', old)
        self.assertIn('href="../../latest/index.html"', self.read("v0.4.0/user-guide/gone.html"))
        self.assertIn('href="../latest/print.html"', self.read("v0.4.0/print.html"))
        self.assertIn("development version (dev)", self.read("dev/introduction.html"))
        # The release latest/ copies is current, not older.
        self.assertNotIn("datui-version-banner", self.read("v0.5.0/introduction.html"))
        self.assertRegex(old, r"<main>\n<p class=\"datui-version-banner\"")

    def test_sitemap_lists_home_and_latest_chapters_only(self):
        self.site_with_releases()
        urls = search_hints.apply(self.site)
        self.assertEqual(urls, [SITE_URL, LATEST, LATEST + "introduction.html", LATEST + "user-guide/charting.html"])
        sitemap = self.read("sitemap.xml")
        self.assertTrue(sitemap.startswith('<?xml version="1.0" encoding="UTF-8"?>'))
        self.assertEqual(sitemap.count("<loc>"), 4)

    def test_running_twice_changes_nothing(self):
        self.site_with_releases()
        search_hints.apply(self.site)
        before = {p: p.read_text() for p in self.site.rglob("*") if p.is_file()}
        search_hints.apply(self.site)
        after = {p: p.read_text() for p in self.site.rglob("*") if p.is_file()}
        self.assertEqual(before, after)

    def test_cached_book_uses_site_branding_at_each_depth(self):
        self.book("latest")
        self.page("branding/brand.css", "/* brand styles */")
        old = chapter().replace(
            "</title>",
            '</title>\n<link rel="icon" href="../favicon.svg">\n'
            '<link rel="shortcut icon" href="../favicon.png">',
        )
        nested = "latest/user-guide/charting.html"
        self.page(nested, old)
        current = "latest/introduction.html"
        self.page(current, chapter().replace(
            "</title>", '</title>\n<link rel="stylesheet" href="docs/branding-a1234567.css">',
        ))
        search_hints.apply(self.site)
        self.assertIn('href="../branding/favicon.png"', self.read("latest/index.html"))
        branded = self.read(nested)
        self.assertIn('href="../../branding/favicon.png"', branded)
        self.assertIn('href="../../branding/brand.css"', branded)
        self.assertNotIn('href="../favicon.svg"', branded)
        self.assertNotIn('rel="shortcut icon"', branded)
        self.assertNotIn('href="../branding/brand.css"', self.read(current))
        search_hints.apply(self.site)
        self.assertEqual(self.read(nested), branded)

    def test_without_latest_no_banner_and_pages_are_noindex(self):
        self.book("dev", ("index.html", "introduction.html"))
        urls = search_hints.apply(self.site)
        self.assertEqual(urls, [SITE_URL])
        self.assertTrue(self.noindex("dev/introduction.html"))
        self.assertNotIn("datui-version-banner", self.read("dev/introduction.html"))

    def test_non_mdbook_html_is_untouched(self):
        self.site_with_releases()
        self.page("latest/demos/clip.html", "<html><title>x</title><main></main></html>")
        self.page("v0.4.0/demos/clip.html", "<html><title>x</title><main></main></html>")
        search_hints.apply(self.site)
        self.assertEqual(self.read("v0.4.0/demos/clip.html"), "<html><title>x</title><main></main></html>")
        self.assertEqual(self.read("index.html"), "<html>home</html>")

    def test_clean_path_matches_mdbook(self):
        self.assertEqual(search_hints.clean_path("index.html"), "")
        self.assertEqual(search_hints.clean_path("formats/index.html"), "formats/")
        self.assertEqual(search_hints.clean_path("formats/delimited-text.html"), "formats/delimited-text.html")


if __name__ == "__main__":
    unittest.main()

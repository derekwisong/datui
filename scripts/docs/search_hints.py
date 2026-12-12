#!/usr/bin/env python3
"""Tell search engines which docs are current, before the site is deployed.

Usage: python3 scripts/docs/search_hints.py SITE_DIR

The site holds a book per release, the newest copied to latest/, and dev/. Each
chapter outside latest/ points its canonical link at the same page under latest/,
or, when latest/ no longer has that page, is marked noindex. Pages under latest/
point at themselves. The canonical link is the one mdBook's unreleased
`canonical-site-url` writes (after </title>, chapters only); a page that already
has one is left alone, so setting that option later changes nothing here.
Books other than latest/ and the release it copies get a banner linking to the
current page, and sitemap.xml lists the home page and latest/. Cached books
built before the site branding was added get the current favicon and wordmark.

Runs on the copy CI deploys, never on the cached book/: it edits files in place.
"""

from __future__ import annotations

import html
import os
import re
import sys
from pathlib import Path

from rebuild_index import LATEST_RELEASE_DIR, SITE_URL, find_books, sort_version_dirs, _is_release_tag

# mdBook pages that are not chapters: the whole book on one page, the noscript
# sidebar and the 404 page.
NOT_CHAPTERS = {"print.html", "toc.html", "404.html"}
MDBOOK_MARK = "Book generated using mdBook"
BANNER_CLASS = "datui-version-banner"

_CANONICAL = re.compile(r"<link\b[^>]*\brel=[\"']canonical[\"']", re.I)
_ROBOTS = re.compile(r"<meta\b[^>]*\bname=[\"']robots[\"']", re.I)
_REFRESH = re.compile(r"<meta\b[^>]*\bhttp-equiv=[\"']refresh[\"']", re.I)
_TITLE_END = re.compile(r"</title>", re.I)
_MAIN = re.compile(r"<main\b[^>]*>", re.I)
_FAVICON = re.compile(r"""<link\b[^>]*\brel=["'](?:shortcut )?icon["'][^>]*>[ \t]*\n?""", re.I)
_BRANDING_CSS = re.compile(r"""\bhref=["'][^"']*(?:docs/branding-[\da-f]+\.css|branding/brand\.css)["']""", re.I)


def clean_path(rel: str) -> str:
    """The page's URL path within its book, as mdBook's clean_path writes it."""
    if rel == "index.html":
        return ""
    if rel.endswith("/index.html"):
        return rel[: -len("index.html")]
    return rel


def is_redirect(text: str) -> bool:
    return bool(_REFRESH.search(text))


def _after_title(text: str, tag: str) -> str:
    m = _TITLE_END.search(text)
    if not m:
        return text
    return f"{text[:m.end()]}\n        {tag}{text[m.end():]}"


def _brand_page(text: str, assets: Path, page: Path) -> str:
    if _BRANDING_CSS.search(text):
        return text
    href = html.escape(Path(os.path.relpath(assets, page.parent)).as_posix())
    return _after_title(
        _FAVICON.sub("", text),
        f'<link rel="icon" type="image/png" href="{href}/favicon.png">\n'
        f'        <link rel="stylesheet" href="{href}/brand.css">',
    )


def _banner(text: str, label: str, href: str) -> str:
    if BANNER_CLASS in text:
        return text
    m = _MAIN.search(text)
    if not m:
        return text
    # mdBook's own theme variables, present in every release the site carries.
    banner = (
        f'\n<p class="{BANNER_CLASS}" style="margin:0 0 1.5em;padding:.6em 1em;'
        'background:var(--quote-bg);border-inline-start:4px solid var(--links)">'
        f'{label} <a href="{html.escape(href)}">Read the latest release&#39;s docs</a>.</p>'
    )
    return text[: m.end()] + banner + text[m.end():]


def latest_target(site: Path, rel: str) -> Path | None:
    """The page under latest/ that replaces rel, if it is a real page there."""
    page = site / LATEST_RELEASE_DIR / rel
    if not page.is_file():
        return None
    if is_redirect(page.read_text(encoding="utf-8", errors="replace")):
        return None
    return page


def hint_page(site: Path, book: Path, page: Path, banner: str | None, branding: Path | None = None) -> bool:
    """Add the hints to one page. True when it is a latest/ chapter for the sitemap."""
    text = page.read_text(encoding="utf-8", errors="replace")
    if MDBOOK_MARK not in text or is_redirect(text):
        return False
    rel = page.relative_to(book).as_posix()
    in_latest = book == site / LATEST_RELEASE_DIR
    original = text
    if branding is not None:
        text = _brand_page(text, branding, page)

    if page.name in NOT_CHAPTERS:
        if not _ROBOTS.search(text):
            text = _after_title(text, '<meta name="robots" content="noindex">')
    elif not _CANONICAL.search(text):
        target = page if in_latest else latest_target(site, rel)
        if target is not None:
            url = f"{SITE_URL}{LATEST_RELEASE_DIR}/{clean_path(rel)}"
            text = _after_title(text, f'<link rel="canonical" href="{html.escape(url)}">')
        elif not _ROBOTS.search(text):
            text = _after_title(text, '<meta name="robots" content="noindex">')

    if banner is not None:
        target = latest_target(site, rel) or site / LATEST_RELEASE_DIR / "index.html"
        href = os.path.relpath(target, page.parent).replace(os.sep, "/")
        text = _banner(text, banner, href)

    if text != original:
        page.write_text(text, encoding="utf-8")
    return in_latest and page.name not in NOT_CHAPTERS


def banner_for(name: str, newest_tag: str | None) -> str | None:
    if name in (LATEST_RELEASE_DIR, newest_tag):
        return None
    label = html.escape(name)
    if _is_release_tag(name):
        return f"These are the docs for datui {label}, an older release."
    return f"These are the docs for the development version ({label}), which may describe features not yet released."


def apply(site: Path) -> list[str]:
    """Hint every book under site and write sitemap.xml. Returns the sitemap's URLs."""
    books = find_books(site)
    tags = sort_version_dirs([b for b in books if b.parent == site and _is_release_tag(b.name)])
    newest_tag = tags[0].name if tags else None
    has_latest = (site / LATEST_RELEASE_DIR / "index.html").is_file()
    assets = site / "branding"
    branding = assets if (assets / "brand.css").is_file() else None

    urls = [SITE_URL]
    for book in books:
        name = book.relative_to(site).as_posix()
        banner = banner_for(name, newest_tag) if has_latest else None
        for page in sorted(book.rglob("*.html")):
            if any(page.is_relative_to(other) for other in books if other != book and other.is_relative_to(book)):
                continue  # A nested branch book is its own.
            if hint_page(site, book, page, banner, branding):
                urls.append(f"{SITE_URL}{LATEST_RELEASE_DIR}/{clean_path(page.relative_to(book).as_posix())}")

    entries = "".join(f"  <url><loc>{html.escape(u)}</loc></url>\n" for u in urls)
    (site / "sitemap.xml").write_text(
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
        f"{entries}</urlset>\n",
        encoding="utf-8",
    )
    return urls


def main() -> int:
    if len(sys.argv) != 2:
        print("Usage: search_hints.py SITE_DIR", file=sys.stderr)
        return 2
    site = Path(sys.argv[1])
    if not site.is_dir():
        print(f"Error: {site} is not a directory", file=sys.stderr)
        return 1
    urls = apply(site)
    print(f"Search hints applied; sitemap.xml lists {len(urls)} pages")
    return 0


if __name__ == "__main__":
    sys.exit(main())

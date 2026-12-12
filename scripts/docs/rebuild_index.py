#!/usr/bin/env python3
"""
Rebuild the index page for the documentation.
Scans the book directory for version directories: tagged releases (e.g. v0.2.22)
and development builds (e.g. main). Generates index.html using a Jinja2 template.
"""

import os
import subprocess
import sys
import re
import shutil
from pathlib import Path
from typing import List, Dict, Optional, Tuple
from urllib.parse import urlparse

try:
    from jinja2 import Environment, FileSystemLoader, TemplateNotFound
except ImportError:
    print("Error: jinja2 is required. Install it with: pip install jinja2", file=sys.stderr)
    sys.exit(1)


def get_repo_root() -> Path:
    """Get the repository root directory."""
    try:
        result = subprocess.run(
            ["git", "rev-parse", "--show-toplevel"],
            capture_output=True,
            text=True,
            check=True
        )
        return Path(result.stdout.strip())
    except (subprocess.CalledProcessError, FileNotFoundError):
        # Fallback to current directory if git is not available
        return Path.cwd()


def get_git_date(ref: str, timezone: str = "UTC") -> Optional[str]:
    """Get the commit date for a git reference in UTC."""
    try:
        env = os.environ.copy()
        env["TZ"] = timezone
        # Use format-local: to respect TZ environment variable
        # This ensures we get actual UTC time, not local time labeled as UTC
        result = subprocess.run(
            ["git", "log", "-1", "--date=format-local:%Y-%m-%d %H:%M UTC", "--format=%ad", ref],
            capture_output=True,
            text=True,
            env=env,
            check=False
        )
        if result.returncode == 0 and result.stdout.strip():
            return result.stdout.strip()
    except (subprocess.CalledProcessError, FileNotFoundError):
        pass
    return None


def check_git_ref_exists(ref: str) -> bool:
    """Check if a git reference exists."""
    try:
        result = subprocess.run(
            ["git", "rev-parse", "--verify", ref],
            capture_output=True,
            check=False
        )
        return result.returncode == 0
    except (subprocess.CalledProcessError, FileNotFoundError):
        return False


# Match vX.Y.Z or vX.Y (patch 0) or vX (minor/patch 0).
_VERSION_RE = re.compile(r"^v(\d+)\.(\d+)\.(\d+)$|^v(\d+)\.(\d+)$|^v(\d+)$")

# Directory name used as a stable URL for the latest release (copy of newest v* tag). Not listed as its own version.
LATEST_RELEASE_DIR = "latest"

# Where GitHub Pages serves the site; canonical links and the sitemap are absolute.
SITE_URL = "https://derekwisong.github.io/datui/"


def parse_version(name: str) -> Optional[Tuple[int, int, int]]:
    """Parse a version string like v1.2.3 into (major, minor, patch). Returns None if not parseable."""
    m = _VERSION_RE.match(name)
    if not m:
        return None
    g = m.groups()
    if g[0] is not None:
        return (int(g[0]), int(g[1]), int(g[2]))
    if g[3] is not None:
        return (int(g[3]), int(g[4]), 0)
    if g[5] is not None:
        return (int(g[5]), 0, 0)
    return None


def sort_version_dirs(version_dirs: List[Path]) -> List[Path]:
    """Sort version directories by 3-part semantic version (newest first). Unparseable names last."""
    def key(path: Path):
        t = parse_version(path.name)
        if t is None:
            return (0, 0, 0)  # put unparseable at end when reverse=True
        return t

    return sorted(version_dirs, key=key, reverse=True)


def _is_release_tag(name: str) -> bool:
    """True if name is a release tag (v*)."""
    return parse_version(name) is not None


def find_books(output_dir: Path) -> List[Path]:
    """Every built book under output_dir, latest/ included.

    A built book has an index; asset folders and incomplete builds do not.
    Branch names may contain slashes (book/docs/revision/index.html).
    """
    books: List[Path] = []
    if not output_dir.exists():
        return books
    for index in sorted(output_dir.rglob("index.html"), key=lambda p: len(p.parts)):
        directory = index.parent
        if directory == output_dir:
            continue
        if any(parent in books for parent in directory.parents):
            continue  # A chapter or asset inside an already discovered book.
        books.append(directory)
    return books


def collect_versions(output_dir: Path, latest_alias: bool = False) -> Tuple[List[Dict], List[Dict], Optional[str]]:
    """Collect version directories and return (recent_versions, older_versions, latest_stable_path).

    - Release versions: v* tag dirs; "latest" is the latest release (not listed as its own row).
    - Development versions: any other subdir (e.g. main, feature branches); docs can be built per branch
      via build_single_version_docs.py <branch>.
    recent_versions: development dirs first (main first, then alphabetical), then 5 most recent tags.
    older_versions: remaining tags, sorted newest first.
    latest_stable_path: path of the newest tag; same content as "latest" when present.
    latest_alias: latest/ exists, so the newest tag's row links there, the URL search engines are
    told is current (scripts/docs/search_hints.py).
    """
    recent: List[Dict] = []
    older: List[Dict] = []
    latest_stable_path: Optional[str] = None

    if not output_dir.exists():
        return (recent, older, latest_stable_path)

    all_dirs = [d for d in find_books(output_dir) if d.name != LATEST_RELEASE_DIR or d.parent != output_dir]
    tag_dirs = [d for d in all_dirs if d.parent == output_dir and _is_release_tag(d.name)]
    dev_dirs = [d for d in all_dirs if d not in tag_dirs]
    sorted_tag_dirs = sort_version_dirs(tag_dirs)
    if sorted_tag_dirs:
        latest_stable_path = sorted_tag_dirs[0].name

    # Development entries: main first (if present), then the rest alphabetically
    dev_names = sorted(d.relative_to(output_dir).as_posix() for d in dev_dirs)
    if "main" in dev_names:
        dev_names = ["main"] + [n for n in dev_names if n != "main"]
    dev_entries: List[Dict] = []
    for version_name in dev_names:
        date_str = "Development"
        if check_git_ref_exists(version_name):
            ref_date = get_git_date(version_name)
            if ref_date:
                date_str = ref_date
        dev_entries.append({
            "name": version_name,
            "path": version_name,
            "is_development": True,
            "is_latest_stable": False,
            "date_str": date_str,
        })

    RECENT_TAG_COUNT = 5
    tag_entries: List[Dict] = []
    for idx, version_dir in enumerate(sorted_tag_dirs):
        version_name = version_dir.name
        date_str = "Release version"
        if check_git_ref_exists(version_name):
            tag_date = get_git_date(version_name)
            if tag_date:
                date_str = tag_date
        tag_entries.append({
            "name": version_name,
            "path": LATEST_RELEASE_DIR if idx == 0 and latest_alias else version_name,
            "is_development": False,
            "is_latest_stable": idx == 0,
            "date_str": date_str,
        })

    recent = dev_entries + tag_entries[:RECENT_TAG_COUNT]
    older = tag_entries[RECENT_TAG_COUNT:]
    return (recent, older, latest_stable_path)


def main():
    """Main function to rebuild the index page."""
    repo_root = get_repo_root()
    os.chdir(repo_root)

    output_dir = repo_root / "book"
    output_dir.mkdir(exist_ok=True)

    # Locate the template file
    script_dir = Path(__file__).parent
    template_file = script_dir / "index.html.j2"

    if not template_file.exists():
        print(f"Error: Template file not found: {template_file}", file=sys.stderr)
        sys.exit(1)

    # Set up Jinja2 environment
    env = Environment(
        loader=FileSystemLoader(str(script_dir)),
        autoescape=True
    )

    try:
        template = env.get_template("index.html.j2")
    except TemplateNotFound:
        print(f"Error: Could not load template: {template_file}", file=sys.stderr)
        sys.exit(1)

    # Collect version information (releases v* and development branch dirs)
    print("Rebuilding index page...")
    # Link to an existing book: a local build may contain only a tag or one
    # development branch. CI creates latest before rendering the index.
    alias_exists = (output_dir / LATEST_RELEASE_DIR / "index.html").is_file()
    recent_versions, older_versions, latest_stable_path = collect_versions(output_dir, alias_exists)
    docs_path = LATEST_RELEASE_DIR if alias_exists else latest_stable_path
    if docs_path is None and recent_versions:
        docs_path = recent_versions[0]["path"]
    # The captures (scripts/demos/capture.py) from the demos of the docs the page
    # links to, else of a development build until a release carries them.
    teaser, shots, gallery = None, {}, None
    bases = [docs_path, *(v["path"] for v in recent_versions if v["is_development"])]
    for base in bases:
        if not base:
            continue
        demos = Path(base) / "demos"
        gif, poster = demos / "teaser.gif", demos / "teaser.png"
        if (output_dir / gif).is_file() and (output_dir / poster).is_file():
            teaser = {"gif": gif.as_posix(), "poster": poster.as_posix()}
            shots = {
                shot.stem: (demos / "screenshots" / shot.name).as_posix()
                for shot in (output_dir / demos / "screenshots").glob("*.png")
            }
            if (output_dir / demos / "theme-gallery.png").is_file():
                gallery = (demos / "theme-gallery.png").as_posix()
            break

    output_html = template.render(
        recent_versions=recent_versions,
        older_versions=older_versions,
        docs_path=docs_path,
        has_stable=alias_exists or latest_stable_path is not None,
        teaser=teaser,
        shots=shots,
        gallery=gallery,
        site_url=SITE_URL,
    )

    branding = output_dir / "branding"
    shutil.copytree(repo_root / "docs" / "branding", branding, dirs_exist_ok=True)
    shutil.copy2(repo_root / "docs" / "branding.css", branding / "brand.css")
    output_file = output_dir / "index.html"
    output_file.write_text(output_html, encoding="utf-8")

    # GitHub Pages serves 404.html for every missing URL in the site. Each minor's
    # newest built release is where its other patch releases' links go.
    minors: Dict[str, str] = {}
    for version in recent_versions + older_versions:
        parsed = parse_version(version["name"])
        if parsed is not None:
            minor = f"v{parsed[0]}.{parsed[1]}"
            if minor not in minors or parsed > parse_version(minors[minor]):
                minors[minor] = version["name"]
    not_found = env.get_template("404.html.j2").render(
        base_path=urlparse(SITE_URL).path,
        minors=dict(sorted(minors.items())),
    )
    (output_dir / "404.html").write_text(not_found, encoding="utf-8")

    print("Index page regenerated")


if __name__ == "__main__":
    main()

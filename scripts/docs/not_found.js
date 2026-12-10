// Where a missing docs URL goes (404.html.j2). A pruned patch release goes to the
// kept book of its minor; a page its own minor's book lacks, to that book's start;
// a release the site never kept, to the same page under latest/. null: show the page.
function datuiNotFound(path, base, minors) {
  if (path.indexOf(base) !== 0) return null;
  const match = /^(v(\d+)\.(\d+)(?:\.\d+)?)(?:\/(.*))?$/.exec(path.slice(base.length));
  if (!match) return null;
  const requested = match[1];
  const page = match[4] || "";
  const kept = minors["v" + match[2] + "." + match[3]];
  if (!kept) return base + "latest/" + page;
  if (kept !== requested) return base + kept + "/" + page;
  return page ? base + kept + "/" : null;
}

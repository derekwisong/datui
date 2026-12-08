//! Virtual paths for specs and definitions built into the executable.

use std::path::{Path, PathBuf};

const ROOT: &str = "@bundled";
const FILES: &[(&str, &str)] = include!(concat!(env!("OUT_DIR"), "/format_specs.rs"));

pub(super) fn specs() -> impl Iterator<Item = (PathBuf, &'static str)> {
    FILES
        .iter()
        .filter(|(name, _)| name.ends_with(".spec.toml"))
        .map(|(name, text)| (Path::new(ROOT).join(name), *text))
}

pub(super) fn text(path: &Path) -> Option<Result<&'static str, String>> {
    let name = path.strip_prefix(ROOT).ok()?;
    Some(
        FILES
            .iter()
            .find(|(key, _)| Path::new(key) == name)
            .map(|(_, text)| *text)
            .ok_or_else(|| "no bundled file at this path".to_owned()),
    )
}

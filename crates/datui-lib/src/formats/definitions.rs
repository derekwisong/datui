//! Named, declarative payload layouts shared by binary format specs.

use super::{Endian, Type, parse_type};
use serde::Deserialize;
use std::collections::{BTreeMap, HashSet};
use std::io::Read;
use std::path::{Component, Path, PathBuf};

const MAX_DEFINITION_BYTES: u64 = 16 << 20;
const MAX_TOTAL_DEFINITION_BYTES: u64 = 64 << 20;
const MAX_DEFINITION_FILES: usize = 256;
const MAX_PAYLOAD: usize = u16::MAX as usize;

fn valid_name(name: &str) -> bool {
    !name.trim().is_empty() && !name.chars().any(char::is_control)
}

fn resolve_manifest_path(dir: &Path, relative: &Path) -> Result<PathBuf, String> {
    let mut has_normal = false;
    for component in relative.components() {
        match component {
            Component::Normal(_) => has_normal = true,
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(format!(
                    "{}: definition path must stay within the manifest directory",
                    relative.display()
                ));
            }
        }
    }
    if !has_normal {
        return Err(format!(
            "{}: definition path must name a file",
            relative.display()
        ));
    }
    let joined = dir.join(relative);
    if super::bundle::text(&joined).is_none() {
        let base = crate::canonical::canonicalize(dir)
            .map_err(|error| format!("{}: {error}", dir.display()))?;
        let target = crate::canonical::canonicalize(&joined)
            .map_err(|error| format!("{}: {error}", joined.display()))?;
        if !target.starts_with(&base) {
            return Err(format!(
                "{}: definition path escapes the manifest directory",
                relative.display()
            ));
        }
    }
    Ok(joined)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Length {
    BaseExact,
    ZeroPadTrailingAllowExtra,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Lookup {
    pub set: String,
    pub keys: BTreeMap<String, String>,
    pub lengths: BTreeMap<String, Length>,
    pub payload: String,
    pub output_key: String,
    pub output_name: String,
    pub definitions: std::sync::Arc<Definitions>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Tables {
    pub timeline: String,
    pub by_definition: bool,
    pub columns: Vec<String>,
    #[serde(default)]
    pub metadata: Vec<String>,
    #[serde(default)]
    pub inspector_fields: Vec<String>,
    #[serde(default)]
    pub presence: BTreeMap<String, String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    definition_sets: BTreeMap<String, Set>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Set {
    defaults: Vec<String>,
    files: BTreeMap<String, PathBuf>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DefinitionFile {
    name: String,
    messages: Vec<Definition>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Definition {
    pub id: u64,
    pub name: String,
    pub base_length: usize,
    pub payload_length: usize,
    #[serde(default)]
    pub values: BTreeMap<String, u64>,
    pub fields: Vec<PayloadField>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PayloadField {
    pub name: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub offset: usize,
    #[serde(default)]
    pub count: Option<usize>,
    pub unit: Option<String>,
    #[serde(rename = "enum", default)]
    pub labels: BTreeMap<i64, String>,
}

impl PayloadField {
    pub fn physical(&self) -> Option<(Type, Option<Endian>, usize)> {
        let (ty, endian) = parse_type(&self.kind)?;
        let count = self.count.unwrap_or(1);
        let width = match ty {
            Type::Str | Type::Bytes if self.count.is_some() => count,
            ty => usize::try_from(ty.width()?).ok()?.checked_mul(count)?,
        };
        (width > 0).then_some((ty, endian, width))
    }
}

impl Definition {
    fn validate(&mut self) -> Result<(), String> {
        if !valid_name(&self.name)
            || self.base_length > self.payload_length
            || self.payload_length > MAX_PAYLOAD
        {
            return Err(format!(
                "definition {} has an invalid name or payload length",
                self.id
            ));
        }
        self.fields.sort_by_key(|field| field.offset);
        let mut names = HashSet::new();
        let mut previous_end = 0;
        for field in &self.fields {
            let (ty, _, width) = field.physical().ok_or_else(|| {
                format!("{}: invalid type or width for {}", self.name, field.name)
            })?;
            let end = field.offset.checked_add(width).filter(|&end| {
                end <= self.payload_length
                    && (field.offset >= self.base_length || end <= self.base_length)
            });
            if !valid_name(&field.name)
                || !names.insert(&field.name)
                || field.offset < previous_end
                || (!field.labels.is_empty() && !ty.is_integer())
                || field
                    .labels
                    .values()
                    .any(|label| label.chars().any(char::is_control))
                || field
                    .unit
                    .as_deref()
                    .is_some_and(|unit| unit.chars().any(char::is_control))
                || end.is_none()
            {
                return Err(format!("{}: invalid field {}", self.name, field.name));
            }
            previous_end = end.expect("validated extent");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Entry {
    Known(Definition),
    Ambiguous(Vec<String>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Definitions(pub BTreeMap<u64, Entry>);

fn read<T: serde::de::DeserializeOwned>(path: &Path) -> Result<(T, u64), String> {
    let load = || -> Result<(T, u64), String> {
        if let Some(text) = super::bundle::text(path) {
            let text = text?;
            let len = text.len() as u64;
            if len > MAX_DEFINITION_BYTES {
                return Err(format!("file exceeds {MAX_DEFINITION_BYTES} bytes"));
            }
            return toml::from_str(text)
                .map(|parsed| (parsed, len))
                .map_err(|error| error.to_string());
        }
        let meta = std::fs::metadata(path).map_err(|error| error.to_string())?;
        if !meta.is_file() {
            return Err("expected a regular file".to_owned());
        }
        let file = std::fs::File::open(path).map_err(|error| error.to_string())?;
        let mut text = String::new();
        file.take(MAX_DEFINITION_BYTES + 1)
            .read_to_string(&mut text)
            .map_err(|error| error.to_string())?;
        let len = text.len() as u64;
        if len > MAX_DEFINITION_BYTES {
            return Err(format!("file exceeds {MAX_DEFINITION_BYTES} bytes"));
        }
        toml::from_str(&text)
            .map(|parsed| (parsed, len))
            .map_err(|error| error.to_string())
    };
    load().map_err(|error| format!("{}: {error}", path.display()))
}

fn read_definitions(path: &Path, total_bytes: &mut u64) -> Result<DefinitionFile, String> {
    let (mut file, len): (DefinitionFile, u64) = read(path)?;
    *total_bytes = total_bytes.saturating_add(len);
    if *total_bytes > MAX_TOTAL_DEFINITION_BYTES {
        return Err(format!(
            "{}: definition files exceed {MAX_TOTAL_DEFINITION_BYTES} bytes total",
            path.display()
        ));
    }
    let mut ids = HashSet::new();
    if !valid_name(&file.name) {
        return Err(format!("{}: invalid definition file name", path.display()));
    }
    for definition in &mut file.messages {
        if !ids.insert(definition.id) {
            return Err(format!(
                "{}: duplicate definition ID {}",
                path.display(),
                definition.id
            ));
        }
        definition
            .validate()
            .map_err(|error| format!("{}: {error}", path.display()))?;
    }
    Ok(file)
}

/// Files used by the adjacent manifest, which a format search does not open as specs.
pub(super) fn manifest_files(dir: &Path) -> HashSet<PathBuf> {
    let manifest = dir.join("definitions.toml");
    if !manifest.is_file() {
        return HashSet::new();
    }
    let mut paths = read::<Manifest>(&manifest)
        .map(|(manifest, _)| {
            manifest
                .definition_sets
                .into_values()
                .flat_map(|set| set.files.into_values())
                .filter_map(|path| resolve_manifest_path(dir, &path).ok())
                .collect::<HashSet<_>>()
        })
        .unwrap_or_default();
    paths.insert(manifest);
    paths
}

impl Definitions {
    pub fn load(
        manifest: &Path,
        set: &str,
        local_files: &[PathBuf],
        selected: Option<&str>,
    ) -> Result<Self, String> {
        let (mut parsed, mut total_bytes): (Manifest, u64) = read(manifest)?;
        let set = parsed
            .definition_sets
            .remove(set)
            .ok_or_else(|| format!("{}: unknown definition set {set}", manifest.display()))?;
        if set.files.len().saturating_add(local_files.len()) > MAX_DEFINITION_FILES {
            return Err(format!(
                "{}: definition set exceeds {MAX_DEFINITION_FILES} files",
                manifest.display()
            ));
        }
        let dir = manifest.parent().unwrap_or(Path::new("."));
        let mut files = BTreeMap::new();
        for (name, path) in set.files {
            if !valid_name(&name) {
                return Err(format!(
                    "{}: invalid definition file key {name}",
                    manifest.display()
                ));
            }
            let path = resolve_manifest_path(dir, &path)?;
            let file = read_definitions(&path, &mut total_bytes)?;
            if file.name != name {
                return Err(format!(
                    "{}: manifest names {name}, file names {}",
                    path.display(),
                    file.name
                ));
            }
            files.insert(name, (path, file.messages));
        }
        for path in local_files {
            let file = read_definitions(path, &mut total_bytes)?;
            if let Some((previous, _)) = files.get(&file.name) {
                return Err(format!(
                    "duplicate definition file name {} in {} and {}",
                    file.name,
                    previous.display(),
                    path.display()
                ));
            }
            files.insert(file.name, (path.clone(), file.messages));
        }
        let mut candidates = BTreeMap::<u64, Vec<(String, Definition)>>::new();
        let mut defaults = HashSet::new();
        for name in set.defaults {
            if !defaults.insert(name.clone()) {
                return Err(format!("{}: duplicate default {name}", manifest.display()));
            }
            let (_, definitions) = files.get(&name).ok_or_else(|| {
                format!(
                    "{}: unknown default definition file {name}",
                    manifest.display()
                )
            })?;
            for definition in definitions {
                candidates
                    .entry(definition.id)
                    .or_default()
                    .push((name.clone(), definition.clone()));
            }
        }
        let mut active: BTreeMap<_, _> = candidates
            .into_iter()
            .map(|(id, mut entries)| {
                let first = &entries[0].1;
                let entry = if entries.iter().all(|(_, definition)| definition == first) {
                    Entry::Known(entries.swap_remove(0).1)
                } else {
                    Entry::Ambiguous(entries.into_iter().map(|(name, _)| name).collect())
                };
                (id, entry)
            })
            .collect();
        if let Some(name) = selected {
            let (_, definitions) = files
                .remove(name)
                .ok_or_else(|| format!("{}: unknown definition file {name}", manifest.display()))?;
            active.extend(
                definitions
                    .into_iter()
                    .map(|definition| (definition.id, Entry::Known(definition))),
            );
        }
        Ok(Self(active))
    }
}

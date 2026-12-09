use std::path::Path;

fn collect(root: &Path, dir: &Path, files: &mut Vec<(String, String)>) -> std::io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let kind = entry.file_type()?;
        if kind.is_dir() {
            println!("cargo:rerun-if-changed={}", path.display());
            collect(root, &path, files)?;
        } else if kind.is_file() && path.extension().is_some_and(|ext| ext == "toml") {
            let relative = path.strip_prefix(root).expect("file inside assets");
            let name = relative
                .components()
                .map(|part| part.as_os_str().to_str().expect("UTF-8 asset path"))
                .collect::<Vec<_>>()
                .join("/");
            let source = path.to_str().expect("UTF-8 asset path").to_owned();
            files.push((name, source));
        }
    }
    Ok(())
}

fn main() -> std::io::Result<()> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("assets/format-specs");
    println!("cargo:rerun-if-changed={}", root.display());
    let mut files = Vec::new();
    collect(&root, &root, &mut files)?;
    files.sort_unstable();
    let mut source = String::from("&[\n");
    for (name, path) in files {
        use std::fmt::Write;
        writeln!(source, "    ({name:?}, include_str!({path:?})),").expect("write to String");
    }
    source.push_str("]\n");
    let out = std::env::var_os("OUT_DIR").expect("Cargo sets OUT_DIR");
    std::fs::write(Path::new(&out).join("format_specs.rs"), source)
}

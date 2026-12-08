# Bundled format specs

Place each bundle in a directory here. Name the format spec `*.spec.toml`,
put `definitions.toml` beside it, and place the definition TOML files at the
relative paths listed in that manifest. The build embeds these assets. User
specs of the same name take precedence.

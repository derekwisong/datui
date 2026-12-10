# datui documentation

Use datui to browse tabular data in your terminal, run a query and export the
result. Open files from disk or cloud storage, or pass a Polars frame from Python.

<!-- generated: pitch -->
Parquet, CSV, JSON, Arrow, Excel, SQLite, logs, audio, model files and more, including binary formats you describe in a format spec.
<!-- end generated: pitch -->

[Install datui](getting-started/installation.md), then follow the
[quick start](getting-started/quick-start.md) with a small public dataset.

## Find a task

| Task | Guide |
|---|---|
| Open a file, a directory, a glob or a compressed export | [Open files and directories](user-guide/open-files.md) |
| Read a pipe, or follow a file as it grows | [Pipes and growing files](user-guide/pipes-and-follow.md) |
| Check how datui reads a format or describe a custom binary format | [Formats](formats/index.md), [Format specs](formats/format-specs.md) |
| Connect to S3, GCS, Azure or an HTTP URL | [Connect to cloud storage](user-guide/remote-data.md) |
| Find recent files or browse buckets | [Home screen](user-guide/home-screen.md), [Cloud sources](user-guide/home-screen.md#cloud-sources) |
| Filter rows or write SQL | [Query data](user-guide/querying-data.md), [Sort and filter](user-guide/filtering-sorting.md) |
| Make a chart or reshape a table | [Make a chart](user-guide/charting.md), [Pivot and melt](user-guide/reshaping.md) |
| Check missing values or schema changes | [Check data quality](user-guide/data-quality.md), [Info panel](user-guide/dataset-info.md) |
| Copy, export, or reuse a result | [Copy](user-guide/copying.md), [Export](user-guide/exporting-data.md), [Views](user-guide/views.md) |
| Explore a DataFrame in Python | [Use datui from Python](user-guide/python-module.md), [Python API](reference/python-api.md) |
| Change defaults or colors | [Configure datui](user-guide/configuration.md), [Settings](reference/settings.md) |
| Look up a key, expression, flag or variable | [Keys](reference/keyboard-shortcuts.md), [Query syntax](reference/query-syntax.md), [Options](reference/command-line-options.md), [Environment](reference/environment.md) |
| Fix a problem | [Troubleshooting](reference/troubleshooting.md) |
| Build or contribute | [Development overview](for-developers.md) |

## Help while you work

Press <kbd>?</kbd> for the current screen's keys. The footer shows what is in
effect and the keys for the active mode. Press <kbd>Esc</kbd> to go back or <kbd>Ctrl</kbd>+<kbd>Q</kbd> to quit.
The search button above searches this manual.

[Choose another version](https://derekwisong.github.io/datui/#versions), [watch the demos](demos.md), or
[report a problem](https://github.com/derekwisong/datui/issues).

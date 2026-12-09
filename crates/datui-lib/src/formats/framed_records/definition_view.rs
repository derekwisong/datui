//! Views of one record index, with payload fields decoded only for requested rows.

use super::*;
use formats::definitions::{Definition, Tables};
use formats::row_index::{RowSource, checked};

enum ColumnSource {
    Timeline(usize),
    Payload(ColumnLayout),
}

pub(in crate::formats) struct DefinitionView {
    records: Arc<FramedRecords>,
    tables: Vec<String>,
    inspector_fields: Vec<String>,
    schema: SchemaRef,
    columns: Vec<ColumnSource>,
    definition: Option<(u64, usize)>,
}

impl std::fmt::Debug for DefinitionView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DefinitionView")
            .field("rows", &self.height())
            .finish()
    }
}

impl DefinitionView {
    pub fn open(
        records: Arc<FramedRecords>,
        spec: &Spec,
        header: &HeaderValues,
        tables: &Tables,
    ) -> Result<Arc<dyn formats::SpecRecords>, String> {
        let lookup = records
            .plan
            .lookup
            .as_ref()
            .ok_or("tables: no definition lookup")?;
        let present: Vec<(u64, &Definition)> = records
            .payload_rows
            .keys()
            .filter_map(|&id| match lookup.definitions.0.get(&id)? {
                Entry::Known(definition) => Some((id, definition)),
                Entry::Ambiguous(_) => None,
            })
            .collect();
        let mut used = std::collections::HashSet::from([tables.timeline.clone()]);
        let mut table_names = vec![tables.timeline.clone()];
        let mut picked = None;
        for (id, definition) in present {
            let mut name = definition.name.clone();
            while !used.insert(name.clone()) {
                name = format!("{name} ({id})");
            }
            if spec.variant.as_ref() == Some(&name) {
                picked = Some((id, definition));
            }
            table_names.push(name);
        }
        if let Some(name) = &spec.variant
            && name != &tables.timeline
            && picked.is_none()
        {
            return Err(format!(
                "no table named {name}; available tables: {}",
                table_names.join(", ")
            ));
        }

        let mut schema = Schema::default();
        let mut columns = Vec::new();
        let names: Vec<&String> = if picked.is_some() {
            tables.metadata.iter().collect()
        } else {
            tables
                .columns
                .iter()
                .chain(&tables.inspector_fields)
                .collect()
        };
        for name in names {
            let (i, _, dtype) = records
                .schema
                .get_full(name)
                .ok_or_else(|| format!("tables: no record column named {name}"))?;
            schema.insert(name.as_str().into(), dtype.clone());
            columns.push(ColumnSource::Timeline(i));
        }
        if let Some((_, definition)) = picked {
            for field in &definition.fields {
                if schema.contains(&field.name) {
                    return Err(format!(
                        "{}: payload field {} duplicates metadata",
                        definition.name, field.name
                    ));
                }
                let (ty, endian, width) = field.physical().ok_or("invalid payload field")?;
                let mut logical = formats::Field::plain(&field.name, ty, endian);
                if !field.labels.is_empty() {
                    logical.meaning = formats::Meaning::Enum(Arc::new(field.labels.clone()));
                }
                let count = if ty.width().is_some() {
                    field.count.unwrap_or(1)
                } else {
                    1
                };
                let layout = formats::layout_of(
                    spec,
                    &logical,
                    &field.name,
                    formats::Place {
                        start: field.offset,
                        stride: None,
                        width: width / count,
                        count,
                    },
                    header,
                )?;
                schema.insert(layout.name.clone(), layout.dtype());
                columns.push(ColumnSource::Payload(layout));
            }
        }
        if columns.is_empty() {
            return Err("tables: the selected table has no columns".into());
        }
        let definition = picked.map(|(id, definition)| (id, definition.base_length));
        Ok(Arc::new(Self {
            records,
            tables: table_names,
            inspector_fields: if definition.is_none() {
                tables.inspector_fields.clone()
            } else {
                Vec::new()
            },
            schema: Arc::new(schema),
            columns,
            definition,
        }))
    }

    fn payload_rows(&self) -> Option<&[PayloadRow]> {
        self.definition
            .map(|(id, _)| self.records.payload_rows[&id].as_slice())
    }

    fn collect_window(&self, start: usize, len: usize) -> PolarsResult<DataFrame> {
        let end = start.saturating_add(len).min(self.height());
        let index = IdxCa::from_vec(
            PlSmallStr::EMPTY,
            (start..end).map(|i| i as IdxSize).collect(),
        );
        let columns = (0..self.columns.len())
            .map(|i| self.decode(i, &index))
            .collect::<PolarsResult<Vec<_>>>()?;
        DataFrame::new(index.len(), columns)
    }
}

impl RowSource for DefinitionView {
    fn height(&self) -> usize {
        self.payload_rows()
            .map_or(self.records.rows, <[PayloadRow]>::len)
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn decode(&self, column: usize, index: &IdxCa) -> PolarsResult<Column> {
        let selected = checked(index, self.height())?;
        let Some(rows) = self.payload_rows() else {
            let ColumnSource::Timeline(column) = &self.columns[column] else {
                unreachable!("timeline has only record columns")
            };
            return RowSource::decode(&*self.records, *column, index);
        };
        let layout = match &self.columns[column] {
            ColumnSource::Timeline(column) => {
                let index = IdxCa::from_vec(
                    PlSmallStr::EMPTY,
                    selected
                        .iter()
                        .map(|&i| rows[i as usize].timeline)
                        .collect(),
                );
                return RowSource::decode(&*self.records, *column, &index);
            }
            ColumnSource::Payload(layout) => layout,
        };
        let base_length = self.definition.expect("typed table").1;
        self.records.bytes.still_whole()?;
        let file = self.records.bytes.as_slice();
        let cell = layout.width * layout.count;
        let mut sink = Sink::Packed {
            layout: layout.clone(),
            cell,
            buf: Vec::new(),
            valid: Vec::new(),
        };
        let mut padded = vec![0; cell];
        for &i in selected.iter() {
            let row = rows[i as usize];
            if row.length == Length::BaseExact && layout.start >= base_length {
                sink.push_null();
                continue;
            }
            let available = row.len.saturating_sub(layout.start).min(cell);
            if available == cell {
                let start = row.start + layout.start;
                sink.push_bytes(&file[start..start + cell]);
            } else {
                padded.fill(0);
                if available != 0 {
                    let start = row.start + layout.start;
                    padded[..available].copy_from_slice(&file[start..start + available]);
                }
                sink.push_bytes(&padded);
            }
        }
        sink.finish(layout.name.clone()).map(Column::from)
    }
}

impl formats::pushdown::Windowed for DefinitionView {
    fn window(&self, start: usize, len: usize) -> PolarsResult<LazyFrame> {
        Ok(self.collect_window(start, len)?.lazy())
    }
}

impl formats::SpecRecords for DefinitionView {
    fn rows(&self) -> usize {
        self.height()
    }

    fn schema(&self) -> SchemaRef {
        RowSource::schema(self)
    }

    fn into_lazy(self: Arc<Self>) -> PolarsResult<LazyFrame> {
        Ok(formats::row_index::lazy(&self))
    }

    fn collect(&self, rows: usize) -> PolarsResult<DataFrame> {
        self.collect_window(0, rows)
    }

    fn sources(&self) -> &[Arc<Bytes>] {
        self.records.sources()
    }

    fn inspector_fields(&self) -> &[String] {
        &self.inspector_fields
    }

    fn definition_tables(&self) -> &[String] {
        &self.tables
    }
}

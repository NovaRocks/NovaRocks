// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Compacts a table the way another engine's file rewrite does: the live rows
//! of each partition move into one new data file and one `replace` snapshot
//! publishes it through the catalog.

use super::{
    Cell, Column, Entry, ManagedMvRestFixture, PhysicalTable, Row, TableReader, total_bytes,
};
use crate::scenario::ScenarioContext;
use crate::scenarios::mv_uea7_documents::{commit_updates, load_metadata};
use anyhow::{Context, Result, bail, ensure};
use arrow_array::{
    ArrayRef, FixedSizeBinaryArray, Float64Array, Int32Array, Int64Array, LargeBinaryArray,
    RecordBatch, StringArray,
};
use arrow_schema::DataType;
use novarocks_iceberg::iceberg::arrow::schema_to_arrow_schema;
use novarocks_iceberg::iceberg::metadata_columns::{
    last_updated_sequence_number_field, row_id_field,
};
use novarocks_iceberg::iceberg::spec::{
    DataFile, ManifestContentType, ManifestFile, ManifestListWriter, ManifestWriter,
    ManifestWriterBuilder, NestedFieldRef, PartitionSpecRef, Schema, SchemaRef,
};
use novarocks_iceberg::iceberg::writer::file_writer::{
    FileWriter, FileWriterBuilder, ParquetWriterBuilder,
};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;
use std::sync::Arc;

/// What an external compaction published and where each group was before it.
#[derive(serde::Serialize)]
pub(in crate::scenarios::mv_recovery) struct Compaction {
    pub(in crate::scenarios::mv_recovery) before: i64,
    pub(in crate::scenarios::mv_recovery) after: i64,
    /// The first grouping key with the file and position that held it.
    pub(in crate::scenarios::mv_recovery) original_groups: Vec<Row>,
    replaced_files: BTreeSet<String>,
    compacted_files: BTreeSet<String>,
    live_rows: usize,
}

/// Rows of one partition on their way into one file.
struct Partition {
    spec: PartitionSpecRef,
    member: DataFile,
    rows: Vec<Vec<Cell>>,
}

/// Replace every live data file of `before`, which must be the current
/// snapshot, and prove that the new snapshot holds the same nonempty bag.
///
/// As in Iceberg 1.11, the new files store `_row_id` and
/// `_last_updated_sequence_number` so that each row keeps its lineage, they
/// take the data sequence number of the snapshot they were read from, and the
/// deletion vectors of the replaced files leave with them.
pub(in crate::scenarios::mv_recovery) fn compact_table(
    context: &ScenarioContext,
    fixture: &ManagedMvRestFixture,
    namespace: &str,
    table: &str,
    before: i64,
) -> Result<Compaction> {
    compact_table_at(
        context,
        fixture,
        namespace,
        table,
        before,
        "_mv_key_0",
        None,
    )
}

/// The external writer can exercise a previously configured data location
/// while keeping the original metadata, partitioning, row IDs and UUID.
pub(in crate::scenarios::mv_recovery) fn compact_table_at(
    context: &ScenarioContext,
    fixture: &ManagedMvRestFixture,
    namespace: &str,
    table: &str,
    before: i64,
    key: &str,
    data_root: Option<&str>,
) -> Result<Compaction> {
    let rest = fixture.rest_uri();
    let base = load_metadata(context, rest, namespace, table)?;
    let tables = TableReader::new(fixture);
    let original = tables.open(context, namespace, table)?;
    original.require_head(before)?;
    let original_groups = original.rows(before, &[key])?;
    let rewrite = original.write_compaction(before, data_root)?;
    commit_updates(
        context,
        rest,
        namespace,
        table,
        &base,
        vec![
            json!({"action":"add-snapshot", "snapshot":rewrite.snapshot}),
            json!({"action":"set-snapshot-ref", "ref-name":"main", "type":"branch", "snapshot-id":rewrite.id}),
        ],
        "external-compaction",
    )?;

    let compacted = tables.open(context, namespace, table)?;
    compacted.require_window(rewrite.id, before)?;
    let old_bag = original.lineage_bag(before)?;
    let new_bag = compacted.lineage_bag(rewrite.id)?;
    ensure!(
        !old_bag.is_empty() && old_bag == new_bag,
        "the compaction did not preserve the nonempty bag of {namespace}.{table}"
    );
    let compacted_files = compacted.files(rewrite.id)?.into_keys().collect();
    ensure!(
        rewrite.replaced_files.is_disjoint(&compacted_files),
        "the compaction kept a data file it should have replaced"
    );
    Ok(Compaction {
        before,
        after: rewrite.id,
        original_groups,
        replaced_files: rewrite.replaced_files,
        compacted_files,
        live_rows: new_bag.len(),
    })
}

struct Rewrite {
    id: i64,
    snapshot: Value,
    replaced_files: BTreeSet<String>,
}

impl PhysicalTable {
    fn write_compaction(&self, before: i64, data_root: Option<&str>) -> Result<Rewrite> {
        let parent = self.snapshot(before)?;
        ensure!(
            self.metadata.current_schema_id() == self.schema(before)?.schema_id(),
            "compaction expects the snapshot to use the current schema"
        );
        let files = self.files(before)?;
        ensure!(!files.is_empty(), "there are no live files to compact");

        let schema = lineage_schema(self.metadata.current_schema())?;
        let mut partitions = Vec::<Partition>::new();
        for file in files.values() {
            let rows = self.lineage_rows(file)?;
            let member = &file.data.file;
            match partitions.iter_mut().find(|partition| {
                partition.spec.spec_id() == file.data.spec.spec_id()
                    && partition.member.partition() == member.partition()
            }) {
                Some(partition) => partition.rows.extend(rows),
                None => partitions.push(Partition {
                    spec: file.data.spec.clone(),
                    member: member.clone(),
                    rows,
                }),
            }
        }
        let changed_partitions = partitions.len();

        let id = i64::try_from(uuid::Uuid::now_v7().as_u128() & (i64::MAX as u128))?.max(1);
        let sequence = self.metadata.last_sequence_number() + 1;
        let first_row_id = self.metadata.next_row_id();
        let token = uuid::Uuid::now_v7();
        let mut manifests = Vec::new();
        let mut added = Vec::new();
        for (ordinal, partition) in partitions
            .iter()
            .filter(|partition| !partition.rows.is_empty())
            .enumerate()
        {
            let directory = partition
                .spec
                .partition_to_path(partition.member.partition(), schema.clone());
            let root = data_root.unwrap_or(self.metadata.location());
            let directory = if directory.is_empty() {
                directory
            } else {
                format!("{directory}/")
            };
            let path = format!("{root}/data/{directory}{ordinal:05}-{token}.parquet");
            let file = self.write_data_file(&path, &schema, partition)?;
            let mut writer =
                self.manifest_writer(&token, manifests.len(), id, &partition.spec, true)?;
            // Equality deletes committed after the read must still apply.
            writer.add_file(file.clone(), parent.sequence_number())?;
            manifests.push(self.finish_manifest(writer)?);
            added.push(file);
        }

        let mut replaced_manifests = 0_u64;
        let mut removed_data = Vec::new();
        let mut removed_deletes = Vec::new();
        for manifest in self.manifests(before)? {
            let live = self.live_entries(&manifest)?;
            let Some(first) = live.first() else {
                continue;
            };
            let data = manifest.content == ManifestContentType::Data;
            let mut writer =
                self.manifest_writer(&token, manifests.len(), id, &first.spec, data)?;
            for Entry {
                file,
                sequence,
                file_sequence,
                ..
            } in live
            {
                writer.add_delete_file(file.clone(), sequence, Some(file_sequence))?;
                if data {
                    removed_data.push(file);
                } else {
                    removed_deletes.push(file);
                }
            }
            manifests.push(self.finish_manifest(writer)?);
            replaced_manifests += 1;
        }

        let created_manifests = manifests.len();
        let list = format!(
            "{}/metadata/snap-{id}-1-{token}.avro",
            self.metadata.location()
        );
        let next_row_id = self.runtime.block_on(async {
            let mut writer = ManifestListWriter::v3(
                self.objects.new_output(&list)?.writer().await?,
                id,
                Some(before),
                sequence,
                Some(first_row_id),
            );
            writer.add_manifests(manifests.into_iter())?;
            let next = writer.next_row_id();
            writer.close().await?;
            Ok::<_, anyhow::Error>(next)
        })?;
        self.publish(&list)?;
        let assigned_rows = next_row_id
            .and_then(|next| next.checked_sub(first_row_id))
            .context("manifest list did not advance its row IDs")?;

        let mut summary = Map::new();
        let mut put = |key: &str, value: u64| {
            summary.insert(key.to_owned(), Value::String(value.to_string()));
        };
        let records = |files: &[DataFile]| files.iter().map(DataFile::record_count).sum::<u64>();
        let bytes =
            |files: &[DataFile]| files.iter().map(DataFile::file_size_in_bytes).sum::<u64>();
        put("added-data-files", added.len() as u64);
        put("added-files-size", bytes(&added));
        put("added-records", records(&added));
        put("changed-partition-count", changed_partitions as u64);
        put("deleted-data-files", removed_data.len() as u64);
        put("deleted-records", records(&removed_data));
        if !removed_deletes.is_empty() {
            put("removed-delete-files", removed_deletes.len() as u64);
            put("removed-dvs", removed_deletes.len() as u64);
            put("removed-position-deletes", records(&removed_deletes));
        }
        put(
            "removed-files-size",
            total_bytes(files.values()) + bytes(&removed_deletes),
        );
        put("manifests-created", created_manifests as u64);
        put("manifests-kept", 0);
        put("manifests-replaced", replaced_manifests);
        put("total-data-files", added.len() as u64);
        put("total-delete-files", 0);
        put("total-equality-deletes", 0);
        put("total-files-size", bytes(&added));
        put("total-position-deletes", 0);
        put("total-records", records(&added));
        summary.insert("operation".into(), json!("replace"));
        summary.insert("engine-name".into(), json!("external-compaction"));
        summary.insert("engine-version".into(), json!("1"));

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis();
        Ok(Rewrite {
            id,
            snapshot: json!({
                "snapshot-id": id,
                "parent-snapshot-id": before,
                "sequence-number": sequence,
                "timestamp-ms": i64::try_from(now)?.max(self.metadata.last_updated_ms()),
                "manifest-list": list,
                "schema-id": schema.schema_id(),
                "first-row-id": first_row_id,
                "added-rows": assigned_rows,
                "summary": summary,
            }),
            replaced_files: files.into_keys().collect(),
        })
    }

    /// The whole row bag of one snapshot together with each row's lineage.
    fn lineage_bag(&self, snapshot: i64) -> Result<Vec<Vec<Cell>>> {
        let mut bag = Vec::new();
        for file in self.files(snapshot)?.values() {
            bag.extend(self.lineage_rows(file)?);
        }
        bag.sort();
        Ok(bag)
    }

    /// Every table column, then `_row_id` and `_last_updated_sequence_number`.
    /// A file stores the latter two only when it carries rows over from
    /// another file, and a NULL there inherits from the file itself.
    fn lineage_rows(&self, file: &super::LiveFile) -> Result<Vec<Vec<Cell>>> {
        let mut columns = self
            .metadata
            .current_schema()
            .as_struct()
            .fields()
            .iter()
            .map(|field| Column::required(field.id))
            .collect::<Vec<_>>();
        let width = columns.len();
        for field in [row_id_field(), last_updated_sequence_number_field()] {
            columns.push(Column {
                field: field.id,
                optional: true,
            });
        }
        let first_row_id = file
            .data
            .first_row_id
            .context("v3 data file has no first row ID")?;
        self.file_rows(file, &columns)?
            .into_iter()
            .map(|row| {
                let mut cells = row.cells;
                if cells[width] == Cell::Null {
                    cells[width] = Cell::Long(first_row_id + i64::try_from(row.position)?);
                }
                if cells[width + 1] == Cell::Null {
                    cells[width + 1] = Cell::Long(file.data.sequence);
                }
                Ok(cells)
            })
            .collect()
    }

    fn write_data_file(
        &self,
        path: &str,
        schema: &SchemaRef,
        partition: &Partition,
    ) -> Result<DataFile> {
        let batch = record_batch(schema, &partition.rows)?;
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .build();
        let mut files = self.runtime.block_on(async {
            let mut writer = ParquetWriterBuilder::new(properties, schema.clone())
                .build(self.objects.new_output(path)?)
                .await?;
            writer.write(&batch).await?;
            Ok::<_, anyhow::Error>(writer.close().await?)
        })?;
        ensure!(files.len() == 1, "one partition must produce one data file");
        self.publish(path)?;
        Ok(files
            .remove(0)
            .partition_spec_id(partition.spec.spec_id())
            .partition(partition.member.partition().clone())
            .build()?)
    }

    fn manifest_writer(
        &self,
        token: &uuid::Uuid,
        ordinal: usize,
        snapshot: i64,
        spec: &PartitionSpecRef,
        data: bool,
    ) -> Result<ManifestWriter> {
        let path = format!(
            "{}/metadata/{token}-m{ordinal}.avro",
            self.metadata.location()
        );
        let builder = ManifestWriterBuilder::new(
            self.objects.new_output(path)?,
            Some(snapshot),
            self.metadata.current_schema().clone(),
            spec.as_ref().clone(),
        );
        Ok(if data {
            builder.build_v3_data()
        } else {
            builder.build_v3_deletes()
        })
    }

    fn finish_manifest(&self, writer: ManifestWriter) -> Result<ManifestFile> {
        let manifest = self.runtime.block_on(writer.write_manifest_file())?;
        self.publish(&manifest.manifest_path)?;
        Ok(manifest)
    }

    /// Upload an object that a writer has completed locally.
    fn publish(&self, location: &str) -> Result<()> {
        let bytes = self
            .runtime
            .block_on(async { self.objects.new_input(location)?.read().await })?;
        self.store.write(location, bytes.to_vec())?;
        self.copied.borrow_mut().insert(location.to_owned());
        Ok(())
    }
}

fn lineage_schema(schema: &SchemaRef) -> Result<SchemaRef> {
    let mut fields: Vec<NestedFieldRef> = schema.as_struct().fields().to_vec();
    fields.push(row_id_field().clone());
    fields.push(last_updated_sequence_number_field().clone());
    Ok(Arc::new(
        Schema::builder()
            .with_schema_id(schema.schema_id())
            .with_fields(fields)
            .build()?,
    ))
}

fn record_batch(schema: &SchemaRef, rows: &[Vec<Cell>]) -> Result<RecordBatch> {
    let arrow = Arc::new(schema_to_arrow_schema(schema)?);
    let columns = arrow
        .fields()
        .iter()
        .enumerate()
        .map(|(ordinal, field)| {
            column(
                field.data_type(),
                rows.iter().map(|row| &row[ordinal]).collect(),
            )
            .with_context(|| format!("build column {}", field.name()))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(arrow, columns)?)
}

fn column(data_type: &DataType, cells: Vec<&Cell>) -> Result<ArrayRef> {
    fn values<'a, T>(
        cells: Vec<&'a Cell>,
        select: impl Fn(&'a Cell) -> Option<T>,
    ) -> Result<Vec<Option<T>>> {
        cells
            .into_iter()
            .map(|cell| match cell {
                Cell::Null => Ok(None),
                cell => select(cell)
                    .map(Some)
                    .with_context(|| format!("{cell:?} does not have the column type")),
            })
            .collect()
    }
    fn bytes(cell: &Cell) -> Option<&[u8]> {
        match cell {
            Cell::Bytes(value) => Some(value.as_slice()),
            _ => None,
        }
    }
    let long = |cell: &Cell| match cell {
        Cell::Long(value) => Some(*value),
        _ => None,
    };
    Ok(match data_type {
        DataType::Int32 => Arc::new(Int32Array::from(values(cells, |cell| match cell {
            Cell::Int(value) => Some(*value),
            _ => None,
        })?)),
        DataType::Int64 => Arc::new(Int64Array::from(values(cells, long)?)),
        DataType::Decimal128(precision, scale) => Arc::new(
            arrow_array::Decimal128Array::from(values(cells, |cell| match cell {
                Cell::Decimal(p, s, value) if p == precision && s == scale => Some(*value),
                _ => None,
            })?)
            .with_precision_and_scale(*precision, *scale)?,
        ),
        DataType::Float64 => Arc::new(Float64Array::from(values(cells, |cell| match cell {
            Cell::Double(value) => Some(f64::from_bits(*value)),
            _ => None,
        })?)),
        DataType::Utf8 => Arc::new(StringArray::from(values(cells, |cell| match cell {
            Cell::Text(value) => Some(value.as_str()),
            _ => None,
        })?)),
        DataType::LargeBinary => Arc::new(LargeBinaryArray::from(values(cells, bytes)?)),
        DataType::FixedSizeBinary(width) => {
            Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                values(cells, bytes)?.into_iter(),
                *width,
            )?)
        }
        other => bail!("the compaction does not write {other}"),
    })
}

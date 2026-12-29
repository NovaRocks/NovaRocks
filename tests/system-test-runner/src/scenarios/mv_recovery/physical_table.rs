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

//! Reads the exact physical contents of one Iceberg snapshot.
//!
//! A table is opened from the metadata its catalog serves, and every metadata,
//! data and delete object comes straight from the private object store. Neither
//! a NovaRocks query nor the fault proxies in front of the roles take part, so
//! a scenario can hold a published snapshot against what the store holds.

mod compaction;

pub(super) use compaction::{Compaction, compact_table, compact_table_at};

use super::{ManagedMvRestFixture, ScenarioContext, load_metadata};
use crate::scenarios::mv_uea7::MvObjectStore;
use anyhow::{Context, Result, bail, ensure};
use arrow_array::{
    Array, BinaryArray, FixedSizeBinaryArray, Float64Array, Int32Array, Int64Array, RecordBatch,
    StringArray,
};
use arrow_schema::DataType;
use novarocks_iceberg::commit::puffin_dv::{DeletionVector, read_deletion_vector_puffin};
use novarocks_iceberg::iceberg::io::FileIO;
use novarocks_iceberg::iceberg::spec::{
    DataContentType, DataFile, DataFileFormat, Literal, ManifestContentType, ManifestFile,
    ManifestStatus, NestedFieldRef, PartitionSpecRef, PrimitiveLiteral, PrimitiveType, SchemaRef,
    Snapshot, TableMetadata, Transform, Type,
};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use serde::Serialize;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

/// One physical value. Doubles keep their raw bits, so equality never merges
/// two different binary64 values.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) enum Cell {
    Null,
    Int(i32),
    Long(i64),
    Decimal(u8, i8, i128),
    Double(u64),
    Text(String),
    Bytes(Vec<u8>),
}

impl Cell {
    pub(super) fn text(value: &str) -> Self {
        Self::Text(value.to_owned())
    }

    pub(super) fn double(value: f64) -> Self {
        Self::Double(value.to_bits())
    }

    pub(super) fn as_long(&self) -> Result<i64> {
        match self {
            Self::Long(value) => Ok(*value),
            other => bail!("expected a non-NULL BIGINT, found {other:?}"),
        }
    }

    pub(super) fn as_text(&self) -> Result<&str> {
        match self {
            Self::Text(value) => Ok(value),
            other => bail!("expected a non-NULL string, found {other:?}"),
        }
    }

    pub(super) fn as_bytes(&self) -> Result<&[u8]> {
        match self {
            Self::Bytes(value) => Ok(value),
            other => bail!("expected a non-NULL binary value, found {other:?}"),
        }
    }
}

/// One live row together with the data file and position that hold it.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) struct Row {
    pub(super) cells: Vec<Cell>,
    pub(super) file: String,
    pub(super) position: u64,
}

/// One live manifest entry with the facts it inherits from its manifest.
#[derive(Clone, Debug)]
pub(super) struct Entry {
    pub(super) file: DataFile,
    spec: PartitionSpecRef,
    sequence: i64,
    file_sequence: i64,
    first_row_id: Option<i64>,
}

/// One live data file and the deletion vectors that apply to it.
#[derive(Clone, Debug)]
pub(super) struct LiveFile {
    data: Entry,
    pub(super) deletes: Vec<Entry>,
}

impl LiveFile {
    pub(super) fn rows(&self) -> u64 {
        self.data.file.record_count()
    }

    pub(super) fn bytes(&self) -> u64 {
        self.data.file.file_size_in_bytes()
    }

    pub(super) fn null_count(&self, field: i32) -> Option<u64> {
        self.data.file.null_value_counts().get(&field).copied()
    }

    /// The partition value this file's own spec derives from one source field.
    pub(super) fn partition(&self, source: i32, transform: Transform) -> Result<Cell> {
        let ordinal = self
            .data
            .spec
            .fields()
            .iter()
            .position(|field| field.source_id == source && field.transform == transform)
            .with_context(|| format!("file spec lacks {transform} for exact field {source}"))?;
        match self
            .data
            .file
            .partition()
            .fields()
            .get(ordinal)
            .context("partition tuple is shorter than its spec")?
        {
            None => Ok(Cell::Null),
            Some(Literal::Primitive(PrimitiveLiteral::Int(value))) => Ok(Cell::Int(*value)),
            Some(Literal::Primitive(PrimitiveLiteral::Long(value))) => Ok(Cell::Long(*value)),
            Some(Literal::Primitive(PrimitiveLiteral::String(value))) => Ok(Cell::text(value)),
            Some(other) => bail!("unexpected partition value {other:?}"),
        }
    }

    /// The value of a spec that consists of exactly one identity field.
    pub(super) fn sole_identity(&self, source: i32) -> Result<Cell> {
        ensure!(
            self.data.spec.fields().len() == 1,
            "file does not belong to a single-field partition spec"
        );
        self.partition(source, Transform::Identity)
    }
}

pub(super) type Files = BTreeMap<String, LiveFile>;

pub(super) fn total_bytes<'a>(files: impl IntoIterator<Item = &'a LiveFile>) -> u64 {
    files.into_iter().map(LiveFile::bytes).sum()
}

pub(super) fn total_rows<'a>(files: impl IntoIterator<Item = &'a LiveFile>) -> u64 {
    files.into_iter().map(LiveFile::rows).sum()
}

/// The private catalog and object store that hold the tables of one scenario.
pub(super) struct TableReader {
    rest: String,
    store: MvObjectStore,
}

impl TableReader {
    pub(super) fn new(fixture: &ManagedMvRestFixture) -> Self {
        Self {
            rest: fixture.rest_uri().to_owned(),
            store: fixture.mv_object_store(),
        }
    }

    pub(super) fn open(
        &self,
        context: &ScenarioContext,
        namespace: &str,
        table: &str,
    ) -> Result<PhysicalTable> {
        let metadata = load_metadata(context, &self.rest, namespace, table)?;
        Ok(PhysicalTable {
            store: self.store.clone(),
            runtime: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?,
            objects: FileIO::new_with_memory(),
            copied: RefCell::default(),
            name: format!("{namespace}.{table}"),
            metadata: serde_json::from_value(metadata)
                .with_context(|| format!("decode the metadata of {namespace}.{table}"))?,
        })
    }
}

pub(super) struct PhysicalTable {
    store: MvObjectStore,
    runtime: tokio::runtime::Runtime,
    /// Iceberg objects are immutable, so each one is copied here at most once.
    objects: FileIO,
    copied: RefCell<BTreeSet<String>>,
    name: String,
    metadata: TableMetadata,
}

impl PhysicalTable {
    pub(super) fn require_uuid(&self, expected: &str) -> Result<()> {
        ensure!(
            self.metadata.uuid().to_string() == expected,
            "{} is a different physical table: expected {expected}, found {}",
            self.name,
            self.metadata.uuid()
        );
        Ok(())
    }

    pub(super) fn require_head(&self, head: i64) -> Result<()> {
        ensure!(
            self.metadata.current_snapshot_id() == Some(head),
            "{} does not have the expected current snapshot {head}",
            self.name
        );
        Ok(())
    }

    pub(super) fn require_parent(&self, snapshot: i64, parent: i64) -> Result<()> {
        ensure!(
            self.snapshot(snapshot)?.parent_snapshot_id() == Some(parent),
            "{} snapshot {snapshot} does not descend directly from {parent}",
            self.name
        );
        Ok(())
    }

    pub(super) fn require_window(&self, head: i64, parent: i64) -> Result<()> {
        self.require_head(head)?;
        self.require_parent(head, parent)
    }

    pub(super) fn has_snapshot(&self, snapshot: i64) -> bool {
        self.metadata.snapshot_by_id(snapshot).is_some()
    }

    pub(super) fn parent(&self, snapshot: i64) -> Result<i64> {
        self.snapshot(snapshot)?
            .parent_snapshot_id()
            .with_context(|| format!("{} snapshot {snapshot} has no parent", self.name))
    }

    pub(super) fn field(&self, name: &str) -> Result<&NestedFieldRef> {
        self.metadata
            .current_schema()
            .field_by_name(name)
            .with_context(|| format!("{} has no column {name}", self.name))
    }

    /// The field ID of a column that is stored as a physical BIGINT.
    pub(super) fn long_field(&self, name: &str) -> Result<i32> {
        let field = self.field(name)?;
        ensure!(
            *field.field_type == Type::Primitive(PrimitiveType::Long),
            "{}.{name} is not a physical BIGINT",
            self.name
        );
        Ok(field.id)
    }

    /// Every live data file of one snapshot, each reported exactly once.
    pub(super) fn files(&self, snapshot: i64) -> Result<Files> {
        let mut data = Vec::new();
        let mut deletes = Vec::new();
        for manifest in self.manifests(snapshot)? {
            let entries = self.live_entries(&manifest)?;
            match manifest.content {
                ManifestContentType::Data => data.extend(entries),
                ManifestContentType::Deletes => deletes.extend(entries),
            }
        }
        let mut files = Files::new();
        for entry in data {
            let path = entry.file.file_path().to_owned();
            let live = LiveFile {
                data: entry,
                deletes: Vec::new(),
            };
            ensure!(
                files.insert(path.clone(), live).is_none(),
                "{} snapshot {snapshot} lists data file {path} more than once",
                self.name
            );
        }
        for delete in deletes {
            ensure!(
                delete.file.content_type() == DataContentType::PositionDeletes
                    && delete.file.file_format() == DataFileFormat::Puffin,
                "{} snapshot {snapshot} has a delete file that is not a deletion vector: {}",
                self.name,
                delete.file.file_path()
            );
            let target = delete
                .file
                .referenced_data_file()
                .context("deletion vector references no data file")?;
            // A vector whose data file has left the snapshot applies to nothing.
            let Some(live) = files.get_mut(&target) else {
                continue;
            };
            ensure!(
                live.data.sequence <= delete.sequence
                    && live.data.spec.spec_id() == delete.spec.spec_id()
                    && live.data.file.partition() == delete.file.partition(),
                "deletion vector does not apply to the data file it references: {target}"
            );
            live.deletes.push(delete);
            ensure!(
                live.deletes.len() == 1,
                "data file {target} has more than one deletion vector"
            );
        }
        Ok(files)
    }

    /// The union of the deletion vectors attached to one live data file.
    pub(super) fn deleted_positions(&self, file: &LiveFile) -> Result<DeletionVector> {
        let mut deleted = DeletionVector::new();
        for entry in &file.deletes {
            let path = entry.file.file_path();
            let offset = entry
                .file
                .content_offset()
                .context("deletion vector has no blob offset")?;
            let length = entry
                .file
                .content_size_in_bytes()
                .context("deletion vector has no blob length")?;
            self.copy(path)?;
            let vector = self
                .runtime
                .block_on(read_deletion_vector_puffin(
                    &self.objects,
                    path,
                    offset,
                    length,
                ))
                .with_context(|| format!("read deletion vector {path}"))?;
            ensure!(
                vector.cardinality() == entry.file.record_count(),
                "deletion vector {path} disagrees with its manifest record count"
            );
            deleted.merge(&vector);
        }
        Ok(deleted)
    }

    /// The live rows of one snapshot, in file and position order.
    pub(super) fn rows(&self, snapshot: i64, columns: &[&str]) -> Result<Vec<Row>> {
        let schema = self.schema(snapshot)?;
        let fields = columns
            .iter()
            .map(|name| {
                schema
                    .field_by_name(name)
                    .map(|field| Column::required(field.id))
                    .with_context(|| format!("{} has no column {name}", self.name))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut rows = Vec::new();
        for file in self.files(snapshot)?.values() {
            rows.extend(self.file_rows(file, &fields)?);
        }
        Ok(rows)
    }

    /// The sorted bag of the selected columns, without physical coordinates.
    pub(super) fn bag(&self, snapshot: i64, columns: &[&str]) -> Result<Vec<Vec<Cell>>> {
        let mut bag = self
            .rows(snapshot, columns)?
            .into_iter()
            .map(|row| row.cells)
            .collect::<Vec<_>>();
        bag.sort();
        Ok(bag)
    }

    fn file_rows(&self, file: &LiveFile, columns: &[Column]) -> Result<Vec<Row>> {
        let path = file.data.file.file_path();
        ensure!(
            file.data.file.file_format() == DataFileFormat::Parquet,
            "{path} is not a Parquet data file"
        );
        let deleted = self.deleted_positions(file)?;
        let bytes = self.read(path)?;
        ensure!(
            bytes.len() as u64 == file.bytes(),
            "{path} does not have the size its manifest records"
        );
        // The embedded Arrow schema is the writer's own hint. Skipping it keeps
        // the types of the Parquet file itself.
        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
            bytes,
            ArrowReaderOptions::new().with_skip_arrow_metadata(true),
        )?;
        let physical = builder
            .parquet_schema()
            .root_schema()
            .get_fields()
            .iter()
            .map(|field| {
                let info = field.get_basic_info();
                info.has_id().then(|| info.id())
            })
            .collect::<Vec<_>>();
        let mut roots = Vec::new();
        for column in columns {
            let root = physical.iter().position(|id| *id == Some(column.field));
            ensure!(
                root.is_some() || column.optional,
                "{path} does not store exact field {}",
                column.field
            );
            roots.push(root);
        }
        // A projected batch keeps file order, so rank each selected root in it.
        let selected = roots.iter().flatten().copied().collect::<BTreeSet<_>>();
        let ordinals = roots
            .iter()
            .map(|root| root.map(|root| selected.range(..root).count()))
            .collect::<Vec<_>>();
        let mask = ProjectionMask::roots(builder.parquet_schema(), selected);
        let mut rows = Vec::new();
        let mut position = 0_u64;
        for batch in builder.with_projection(mask).build()? {
            let batch = batch?;
            for index in 0..batch.num_rows() {
                if !deleted.contains(position) {
                    rows.push(Row {
                        cells: ordinals
                            .iter()
                            .map(|ordinal| match ordinal {
                                Some(ordinal) => cell(&batch, *ordinal, index),
                                None => Ok(Cell::Null),
                            })
                            .collect::<Result<_>>()?,
                        file: path.to_owned(),
                        position,
                    });
                }
                position += 1;
            }
        }
        ensure!(
            position == file.rows(),
            "{path} does not have the row count its manifest records"
        );
        Ok(rows)
    }

    fn snapshot(&self, snapshot: i64) -> Result<&Snapshot> {
        self.metadata
            .snapshot_by_id(snapshot)
            .map(AsRef::as_ref)
            .with_context(|| format!("{} has no snapshot {snapshot}", self.name))
    }

    fn schema(&self, snapshot: i64) -> Result<SchemaRef> {
        Ok(self.snapshot(snapshot)?.schema(&self.metadata)?)
    }

    pub(super) fn manifests(&self, snapshot: i64) -> Result<Vec<ManifestFile>> {
        let snapshot = self.snapshot(snapshot)?;
        self.copy(snapshot.manifest_list())?;
        let list = self
            .runtime
            .block_on(novarocks_iceberg::manifest::load_manifest_list(
                snapshot,
                &self.objects,
                &self.metadata,
            ))?;
        Ok(list.entries().to_vec())
    }

    fn live_entries(&self, manifest: &ManifestFile) -> Result<Vec<Entry>> {
        self.copy(&manifest.manifest_path)?;
        let loaded = self
            .runtime
            .block_on(novarocks_iceberg::manifest::load_manifest(
                manifest,
                &self.objects,
            ))?;
        let spec = self
            .metadata
            .partition_spec_by_id(manifest.partition_spec_id)
            .context("manifest names an unknown partition spec")?;
        let mut next_row_id = manifest.first_row_id.map(i64::try_from).transpose()?;
        let mut live = Vec::new();
        for entry in loaded.entries() {
            if entry.status() == ManifestStatus::Deleted {
                continue;
            }
            let file = entry.data_file().clone();
            let mut first_row_id = None;
            if manifest.content == ManifestContentType::Data
                && let Some(next) = next_row_id
            {
                first_row_id = file.first_row_id();
                if first_row_id.is_none() {
                    first_row_id = Some(next);
                    next_row_id = Some(next + i64::try_from(file.record_count())?);
                }
            }
            live.push(Entry {
                spec: spec.clone(),
                sequence: entry
                    .sequence_number()
                    .context("live entry has no data sequence number")?,
                file_sequence: entry
                    .file_sequence_number
                    .context("live entry has no file sequence number")?,
                first_row_id,
                file,
            });
        }
        Ok(live)
    }

    fn read(&self, location: &str) -> Result<bytes::Bytes> {
        self.copy(location)?;
        Ok(self
            .runtime
            .block_on(async { self.objects.new_input(location)?.read().await })?)
    }

    fn copy(&self, location: &str) -> Result<()> {
        if self.copied.borrow().contains(location) {
            return Ok(());
        }
        let bytes = self
            .store
            .read(location)?
            .with_context(|| format!("{} lost its object {location}", self.name))?;
        self.runtime
            .block_on(async { self.objects.new_output(location)?.write(bytes.into()).await })?;
        self.copied.borrow_mut().insert(location.to_owned());
        Ok(())
    }
}

/// A column selected by Iceberg field ID. Only an optional one may be absent.
struct Column {
    field: i32,
    optional: bool,
}

impl Column {
    fn required(field: i32) -> Self {
        Self {
            field,
            optional: false,
        }
    }
}

fn cell(batch: &RecordBatch, ordinal: usize, row: usize) -> Result<Cell> {
    fn typed<T: Array + 'static>(array: &dyn Array) -> Result<&T> {
        array
            .as_any()
            .downcast_ref()
            .context("Arrow array disagrees with its declared type")
    }
    let array = batch.column(ordinal).as_ref();
    if array.is_null(row) {
        return Ok(Cell::Null);
    }
    Ok(match array.data_type() {
        DataType::Int32 => Cell::Int(typed::<Int32Array>(array)?.value(row)),
        DataType::Decimal128(precision, scale) => Cell::Decimal(
            *precision,
            *scale,
            typed::<arrow_array::Decimal128Array>(array)?.value(row),
        ),
        DataType::Int64 => Cell::Long(typed::<Int64Array>(array)?.value(row)),
        DataType::Float64 => Cell::double(typed::<Float64Array>(array)?.value(row)),
        DataType::Utf8 => Cell::text(typed::<StringArray>(array)?.value(row)),
        DataType::Binary => Cell::Bytes(typed::<BinaryArray>(array)?.value(row).to_vec()),
        DataType::FixedSizeBinary(_) => {
            Cell::Bytes(typed::<FixedSizeBinaryArray>(array)?.value(row).to_vec())
        }
        other => bail!("the physical reader does not decode {other}"),
    })
}

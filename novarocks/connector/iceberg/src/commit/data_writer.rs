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

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

#[path = "data_writer/staged_paths.rs"]
mod staged_paths;
pub(crate) use staged_paths::{
    CreateClaim, ObjectContent, ObjectOwner, StagedPathJournal, StagedWriteProgress,
};

#[path = "data_writer/streaming.rs"]
mod streaming;
pub(crate) use streaming::StreamingStagedDataFileWriter;
#[path = "data_writer/sorted_runs.rs"]
mod sorted_runs;
pub(crate) use sorted_runs::supports_aggregate_state_sort;

use super::partition_key::PartitionRows;
use super::write_adaptation::{WriteAdaptationError, adapt_batch, adapt_temporal_batch};
use crate as novarocks_iceberg;
use arrow::record_batch::RecordBatch;
use novarocks_connector_api::connector::ConnectorExecutionResources;
use novarocks_iceberg::iceberg::arrow::schema_to_arrow_schema;
use novarocks_iceberg::iceberg::spec::{
    DataFile, DataFileBuilder, DataFileFormat, PartitionSpecRef, SchemaRef, TableMetadata,
};
use novarocks_iceberg::iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
#[path = "data_writer/parquet.rs"]
mod parquet_file;
use novarocks_iceberg::iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator, LocationGenerator,
};
use novarocks_iceberg::iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use novarocks_iceberg::iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use parquet::file::properties::WriterProperties;
use parquet_file::DataParquetBuilder;

use novarocks_iceberg::commit::report as iceberg_report;
use novarocks_iceberg::delete_file::IcebergFileContent;

type IcebergDataFileWriterBuilder =
    DataFileWriterBuilder<DataParquetBuilder, JournaledLocationGenerator, DefaultFileNameGenerator>;

/// Wrap the original SDK's resolved path, including its real partition/object
/// placement policy. No copied path template or second allocation identity.
#[derive(Clone, Debug)]
struct JournaledLocationGenerator {
    object_layout: Option<ObjectLayout>,
    original: DefaultLocationGenerator,
    journal: Option<StagedPathJournal>,
}
/// Trino 484 uses the URL-safe Base64 of the four little-endian Murmur3
/// bytes. The Iceberg SDK's binary directory layout uses a different path.
#[derive(Clone, Debug)]
struct ObjectLayout {
    root: String,
    context: Option<String>,
    omit_partition_paths: bool,
}

impl ObjectLayout {
    fn new(table: &str, root: &str, omit_partition_paths: bool) -> Self {
        let root = root.trim_end_matches('/');
        let table = table.trim_end_matches('/');
        let path = table.split_once("://").map_or(table, |(_, rest)| {
            rest.split_once('/').map_or("", |(_, path)| path)
        });
        let context = if root.starts_with(table) || path.is_empty() {
            None
        } else {
            let mut parts = path.trim_matches('/').rsplit('/');
            parts.next().map(|table| match parts.next() {
                Some(parent) => format!("{parent}/{table}"),
                None => table.to_owned(),
            })
        };
        Self {
            root: root.to_owned(),
            context,
            omit_partition_paths,
        }
    }

    fn location(
        &self,
        partition: Option<&crate::iceberg::spec::PartitionKey>,
        file: &str,
    ) -> String {
        use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
        let relative = match partition {
            Some(partition)
                if !self.omit_partition_paths
                    && !crate::iceberg::spec::PartitionKey::is_effectively_none(Some(
                        partition,
                    )) =>
            {
                format!("{}/{file}", partition.to_path())
            }
            _ => file.to_owned(),
        };
        let hash = murmur3::murmur3_32(&mut relative.as_bytes(), 0)
            .expect("reading a byte slice is infallible");
        let hash = URL_SAFE_NO_PAD.encode(hash.to_le_bytes());
        match &self.context {
            Some(context) => format!("{}/{hash}/{context}/{relative}", self.root),
            None if self.omit_partition_paths => format!("{}/{hash}-{relative}", self.root),
            None => format!("{}/{hash}/{relative}", self.root),
        }
    }
}

impl LocationGenerator for JournaledLocationGenerator {
    fn generate_location(
        &self,
        partition: Option<&crate::iceberg::spec::PartitionKey>,
        name: &str,
    ) -> String {
        let path = match &self.object_layout {
            None => self.original.generate_location(partition, name),
            Some(layout) => layout.location(partition, name),
        };
        if let Some(journal) = &self.journal {
            journal.record(&path);
        }
        path
    }
}

pub(crate) const PARQUET_ROW_GROUP_SIZE_BYTES_PROPERTY: &str = "write.parquet.row-group-size-bytes";
pub(crate) const TARGET_FILE_SIZE_BYTES_PROPERTY: &str = "write.target-file-size-bytes";
pub(crate) const DEFAULT_PARQUET_ROW_GROUP_SIZE_BYTES: u64 = 128 << 20;
const MAX_WRITE_BATCH_ROWS: usize = 1024;
const ROW_GROUP_WRITE_BATCH_DIVISOR: usize = 64;

fn row_group_write_batch_rows(max_row_group_bytes: usize) -> usize {
    (max_row_group_bytes / ROW_GROUP_WRITE_BATCH_DIVISOR).clamp(1, MAX_WRITE_BATCH_ROWS)
}

pub(crate) fn positive_table_bytes(
    table_properties: &HashMap<String, String>,
    property: &str,
) -> Result<Option<u64>, String> {
    table_properties
        .get(property)
        .map(|value| {
            value
                .parse::<std::num::NonZeroU64>()
                .map(std::num::NonZeroU64::get)
                .map_err(|error| {
                    format!(
                        "Iceberg table property {property} must be a positive byte count: {error}"
                    )
                })
        })
        .transpose()
}

pub(crate) fn parquet_row_group_size_bytes(
    table_properties: &HashMap<String, String>,
) -> Result<Option<u64>, String> {
    positive_table_bytes(table_properties, PARQUET_ROW_GROUP_SIZE_BYTES_PROPERTY)
}

fn parquet_writer_properties(
    max_row_group_bytes: usize,
    compression: parquet::basic::Compression,
    bloom_columns: &[String],
) -> WriterProperties {
    // Parquet evaluates the byte threshold between write batches. Keep a
    // small limit meaningful instead of writing the entire default batch.
    let mut builder = WriterProperties::builder().set_compression(compression);
    for name in bloom_columns {
        let path = parquet::schema::types::ColumnPath::new(vec![name.clone()]);
        builder = builder.set_column_bloom_filter_enabled(path, true);
    }
    builder
        .set_max_row_group_bytes(Some(max_row_group_bytes))
        .set_write_batch_size(row_group_write_batch_rows(max_row_group_bytes))
        .build()
}

pub struct StagedDataFile {
    pub data_file: DataFile,
    pub metadata: Arc<TableMetadata>,
    pub partition_spec_id: i32,
}

pub struct StagedDataFileWriter {
    ctx: StagedWriteContext,
    buffered: Vec<RecordBatch>,
}

impl StagedDataFileWriter {
    pub fn new(ctx: StagedWriteContext) -> Self {
        Self {
            ctx,
            buffered: Vec::new(),
        }
    }

    pub async fn write_batch(&mut self, batch: RecordBatch) -> Result<(), String> {
        if batch.num_rows() > 0 {
            self.buffered.push(batch);
        }
        Ok(())
    }

    pub async fn finish(self) -> Result<Vec<StagedDataFile>, String> {
        if self.buffered.is_empty() {
            return Ok(Vec::new());
        }
        write_record_batches(&self.ctx, self.buffered).await
    }
}

pub struct StagedWriteContext {
    layout: Arc<crate::commit::file_layout::FileLayout>,
    compression: parquet::basic::Compression,
    metadata: Arc<novarocks_iceberg::iceberg::spec::TableMetadata>,
    file_io: novarocks_iceberg::iceberg::io::FileIO,
    writer_schema: SchemaRef,
    annotated_schema: arrow::datatypes::SchemaRef,
    temporal_storage: Option<Arc<[crate::temporal::TemporalReadProjection]>>,
    resources: Option<ConnectorExecutionResources>,
    /// Target table partition spec id reported in sink commit metadata. The
    /// staged writer may use synthetic metadata for schema/partition binding,
    /// but the coordinator must commit files under the real target spec id.
    partition_spec_id: i32,
    target_file_size_bytes: usize,
    max_partitions_per_writer: u32,
}

impl StagedWriteContext {
    pub(crate) fn with_file_layout(
        mut self,
        compression: parquet::basic::Compression,
        layout: Arc<crate::commit::file_layout::FileLayout>,
    ) -> Self {
        self.layout = layout;
        self.compression = compression;
        self
    }

    pub fn from_table(table: &novarocks_iceberg::iceberg::table::Table) -> Result<Self, String> {
        let writer_schema = table.metadata().current_schema().clone();
        let annotated_schema = Arc::new(
            schema_to_arrow_schema(&writer_schema)
                .map_err(|e| format!("convert iceberg schema to arrow failed: {e}"))?,
        );
        Self::from_table_with_schema(table, writer_schema, annotated_schema)
    }

    fn from_table_with_schema(
        table: &novarocks_iceberg::iceberg::table::Table,
        writer_schema: SchemaRef,
        annotated_schema: arrow::datatypes::SchemaRef,
    ) -> Result<Self, String> {
        Self::from_parts(
            table.metadata().clone(),
            table.file_io().clone(),
            writer_schema,
            annotated_schema,
        )
    }

    pub fn from_parts(
        metadata: novarocks_iceberg::iceberg::spec::TableMetadata,
        file_io: novarocks_iceberg::iceberg::io::FileIO,
        writer_schema: SchemaRef,
        annotated_schema: arrow::datatypes::SchemaRef,
    ) -> Result<Self, String> {
        let partition_spec_id = metadata.default_partition_spec_id();
        Self::from_parts_with_partition_spec_id(
            metadata,
            file_io,
            writer_schema,
            annotated_schema,
            partition_spec_id,
        )
    }

    pub fn from_parts_with_partition_spec_id(
        metadata: impl Into<Arc<TableMetadata>>,
        file_io: novarocks_iceberg::iceberg::io::FileIO,
        writer_schema: SchemaRef,
        annotated_schema: arrow::datatypes::SchemaRef,
        partition_spec_id: i32,
    ) -> Result<Self, String> {
        let metadata = metadata.into();
        Ok(Self {
            metadata,
            file_io,
            writer_schema,
            annotated_schema,
            temporal_storage: None,
            resources: None,
            layout: Default::default(),
            compression: parquet::basic::Compression::UNCOMPRESSED,
            partition_spec_id,
            target_file_size_bytes:
                crate::iceberg::spec::TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT,
            max_partitions_per_writer: crate::catalog_config::DEFAULT_MAX_PARTITIONS_PER_WRITER,
        })
    }

    pub(super) fn with_frozen_file_shaping(
        mut self,
        target_file_size_bytes: u64,
        max_partitions_per_writer: u32,
    ) -> Result<Self, String> {
        self.target_file_size_bytes = usize::try_from(target_file_size_bytes)
            .map_err(|_| "Iceberg target file size does not fit this platform".to_string())?;
        if self.target_file_size_bytes == 0 || max_partitions_per_writer == 0 {
            return Err("Iceberg frozen file shaping settings must be positive".into());
        }
        self.max_partitions_per_writer = max_partitions_per_writer;
        Ok(self)
    }

    pub(super) fn with_temporal_storage(
        mut self,
        temporals: Arc<[crate::temporal::TemporalReadProjection]>,
    ) -> Self {
        self.temporal_storage = Some(temporals);
        self
    }

    fn adapt(&self, batch: &RecordBatch) -> Result<RecordBatch, WriteAdaptationError> {
        if let Some(temporals) = &self.temporal_storage {
            adapt_temporal_batch(
                batch,
                &self.annotated_schema,
                temporals,
                self.resources.as_ref(),
            )
        } else {
            adapt_batch(batch, &self.annotated_schema)
        }
    }

    fn max_row_group_bytes(&self) -> Result<usize, String> {
        let bytes = parquet_row_group_size_bytes(self.metadata.properties())?
            .unwrap_or(DEFAULT_PARQUET_ROW_GROUP_SIZE_BYTES);
        usize::try_from(bytes)
            .map_err(|_| "Iceberg Parquet row group size does not fit this platform".into())
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.writer_schema
    }

    pub fn partition_spec(&self) -> &PartitionSpecRef {
        self.metadata.default_partition_spec()
    }

    pub fn partition_spec_id(&self) -> i32 {
        self.partition_spec_id
    }

    pub fn metadata(&self) -> &TableMetadata {
        self.metadata.as_ref()
    }

    pub fn file_io(&self) -> &novarocks_iceberg::iceberg::io::FileIO {
        &self.file_io
    }

    fn data_file_writer_builder(
        &self,
        journal: Option<&StagedPathJournal>,
    ) -> Result<IcebergDataFileWriterBuilder, String> {
        let location_generator = DefaultLocationGenerator::new(self.metadata.as_ref())
            .map_err(|e| format!("build iceberg location generator failed: {e}"))?;
        let location_generator = JournaledLocationGenerator {
            original: location_generator,
            object_layout: if self.layout.object_store {
                Some(ObjectLayout::new(
                    self.metadata.location(),
                    self.metadata
                        .properties()
                        .get("write.data.path")
                        .ok_or("Missing frozen Iceberg data location")?,
                    self.layout.omit_partition_paths,
                ))
            } else {
                None
            },
            journal: journal.cloned(),
        };
        let file_name_generator = DefaultFileNameGenerator::new(
            "novarocks".to_string(),
            Some(unique_file_suffix()),
            DataFileFormat::Parquet,
        );
        let parquet_builder = DataParquetBuilder::new(
            parquet_writer_properties(
                self.max_row_group_bytes()?,
                self.compression,
                &self.layout.bloom_columns,
            ),
            self.writer_schema.clone(),
            &self.annotated_schema,
        )?;
        let rolling_builder = RollingFileWriterBuilder::new(
            parquet_builder,
            self.target_file_size_bytes,
            self.file_io.clone(),
            location_generator,
            file_name_generator,
        );
        Ok(DataFileWriterBuilder::new(rolling_builder))
    }
}

/// Streaming-shape facade over the staged data-file writer for the IVM-A1 MV
/// merge sink. It preserves the legacy `DataFile` surface while delegating
/// write semantics to the shared staged writer kernel.
pub struct IcebergStreamingDataFileWriter {
    writer: StagedDataFileWriter,
}

impl IcebergStreamingDataFileWriter {
    pub fn new(table: novarocks_iceberg::iceberg::table::Table) -> Result<Self, String> {
        let ctx = StagedWriteContext::from_table(&table)?;
        let writer = StagedDataFileWriter::new(ctx);
        Ok(Self { writer })
    }

    pub async fn write_record_batch(&mut self, batch: RecordBatch) -> Result<(), String> {
        self.writer.write_batch(batch).await
    }

    pub async fn finish(self) -> Result<Vec<DataFile>, String> {
        let staged = self.writer.finish().await?;
        Ok(staged.into_iter().map(to_iceberg_data_file).collect())
    }
}

pub async fn write_record_batches_as_data_files(
    table: &novarocks_iceberg::iceberg::table::Table,
    batches: impl IntoIterator<Item = RecordBatch>,
) -> Result<Vec<DataFile>, String> {
    let ctx = StagedWriteContext::from_table(table)?;
    let staged = write_record_batches(&ctx, batches).await?;
    Ok(staged.into_iter().map(to_iceberg_data_file).collect())
}

pub async fn write_record_batches(
    ctx: &StagedWriteContext,
    batches: impl IntoIterator<Item = RecordBatch>,
) -> Result<Vec<StagedDataFile>, String> {
    write_record_batches_with_journal(ctx, batches, None)
        .await
        .map_err(|error| error.to_string())
}

async fn write_record_batches_with_journal(
    ctx: &StagedWriteContext,
    batches: impl IntoIterator<Item = RecordBatch>,
    journal: Option<&StagedPathJournal>,
) -> Result<Vec<StagedDataFile>, WriteAdaptationError> {
    let data_file_builder = ctx.data_file_writer_builder(journal)?;
    // Parquet checks its row-group byte threshold between RecordBatch writes.
    // The SQL sink can hand us a much larger batch, so preserve the configured
    // limit's usefulness by making the same bounded write granularity explicit.
    let write_batch_rows = row_group_write_batch_rows(ctx.max_row_group_bytes()?);

    if ctx.partition_spec().fields().is_empty() {
        let mut writer = data_file_builder
            .build(None)
            .await
            .map_err(|e| format!("build iceberg data file writer failed: {e}"))?;
        for batch in batches {
            if batch.num_rows() == 0 {
                continue;
            }
            let annotated = ctx.adapt(&batch)?;
            for offset in
                (0..annotated.num_rows()).step_by(write_batch_rows.min(annotated.num_rows()))
            {
                let length = (annotated.num_rows() - offset).min(write_batch_rows);
                writer
                    .write(annotated.slice(offset, length))
                    .await
                    .map_err(|e| format!("iceberg data file write failed: {e}"))?;
            }
        }
        let data_files = writer
            .close()
            .await
            .map_err(|e| format!("iceberg data file writer close failed: {e}"))?;
        return data_files
            .into_iter()
            .map(|data_file| {
                Ok(StagedDataFile {
                    data_file: retag_data_file_partition_spec_id(
                        data_file,
                        ctx.partition_spec_id(),
                    )?,
                    metadata: Arc::clone(&ctx.metadata),
                    partition_spec_id: ctx.partition_spec_id(),
                })
            })
            .collect();
    }

    let splitter = PartitionRows::new(ctx.schema().clone(), ctx.partition_spec().clone())
        .map_err(|e| format!("build iceberg partition splitter failed: {e}"))?;
    let mut staged_files = Vec::new();
    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let annotated = ctx.adapt(&batch)?;
        let partitioned = splitter
            .split(&annotated)
            .map_err(|e| format!("split iceberg batch by partition spec failed: {e}"))?;
        for (partition_key, partition_batch) in partitioned {
            let mut writer = data_file_builder
                .build(Some(partition_key))
                .await
                .map_err(|e| format!("build iceberg partitioned data file writer failed: {e}"))?;
            for offset in (0..partition_batch.num_rows())
                .step_by(write_batch_rows.min(partition_batch.num_rows()))
            {
                let length = (partition_batch.num_rows() - offset).min(write_batch_rows);
                writer
                    .write(partition_batch.slice(offset, length))
                    .await
                    .map_err(|e| format!("iceberg partitioned data file write failed: {e}"))?;
            }
            let data_files = writer
                .close()
                .await
                .map_err(|e| format!("iceberg partitioned data file writer close failed: {e}"))?;
            for data_file in data_files {
                staged_files.push(StagedDataFile {
                    data_file: retag_data_file_partition_spec_id(
                        data_file,
                        ctx.partition_spec_id(),
                    )?,
                    metadata: Arc::clone(&ctx.metadata),
                    partition_spec_id: ctx.partition_spec_id(),
                });
            }
        }
    }
    Ok(staged_files)
}

pub async fn cleanup_staged_files(
    ctx: &StagedWriteContext,
    paths: &[String],
) -> Result<(), String> {
    for path in paths {
        ctx.file_io()
            .delete(path)
            .await
            .map_err(|e| format!("cleanup staged file {path} failed: {e}"))?;
    }
    Ok(())
}

pub fn to_iceberg_data_file(staged: StagedDataFile) -> DataFile {
    staged.data_file
}

pub fn staged_data_file_to_writer_report(
    staged: &StagedDataFile,
    partition: iceberg_report::IcebergPartitionReport,
    format: String,
    content: IcebergFileContent,
) -> Result<iceberg_report::IcebergWriterReport, String> {
    let df = &staged.data_file;
    let report = iceberg_report::IcebergWriterReport {
        file: iceberg_report::IcebergWrittenFileReport {
            path: df.file_path().to_string(),
            format,
            content,
            record_count: u64_to_i64(df.record_count(), "record_count")?,
            file_size_in_bytes: u64_to_i64(df.file_size_in_bytes(), "file_size_in_bytes")?,
            partition,
            split_offsets: df.split_offsets().map(|offsets| offsets.to_vec()),
            column_stats: iceberg_data_file_to_report_column_stats(df)?,
            referenced_data_file: df.referenced_data_file(),
            first_row_id: df.first_row_id(),
            equality_ids: df.equality_ids(),
            key_metadata: df.key_metadata().map(|k| k.to_vec()),
            content_offset: None,
            content_size_in_bytes: None,
            cardinality: None,
        },
        is_overwrite: None,
        is_rewrite: None,
    };
    Ok(report)
}

fn iceberg_data_file_to_report_column_stats(
    df: &DataFile,
) -> Result<Option<iceberg_report::IcebergColumnStats>, String> {
    let column_sizes = u64_stats_to_i64(df.column_sizes(), "column_sizes")?;
    let value_counts = u64_stats_to_i64(df.value_counts(), "value_counts")?;
    let null_value_counts = u64_stats_to_i64(df.null_value_counts(), "null_value_counts")?;
    let nan_value_counts = u64_stats_to_i64(df.nan_value_counts(), "nan_value_counts")?;
    let lower_bounds = datum_bounds_to_bytes(df.lower_bounds(), "lower_bounds")?;
    let upper_bounds = datum_bounds_to_bytes(df.upper_bounds(), "upper_bounds")?;

    if column_sizes.is_empty()
        && value_counts.is_empty()
        && null_value_counts.is_empty()
        && nan_value_counts.is_empty()
        && lower_bounds.is_empty()
        && upper_bounds.is_empty()
    {
        return Ok(None);
    }

    Ok(Some(iceberg_report::IcebergColumnStats {
        column_sizes,
        value_counts,
        null_value_counts,
        nan_value_counts,
        lower_bounds,
        upper_bounds,
    }))
}

fn u64_to_i64(value: u64, field: &str) -> Result<i64, String> {
    i64::try_from(value)
        .map_err(|_| format!("iceberg data file {field} value {value} exceeds i64::MAX"))
}

fn u64_stats_to_i64(stats: &HashMap<i32, u64>, field: &str) -> Result<BTreeMap<i32, i64>, String> {
    stats
        .iter()
        .map(|(field_id, value)| {
            u64_to_i64(*value, &format!("{field}[{field_id}]")).map(|value| (*field_id, value))
        })
        .collect()
}

fn datum_bounds_to_bytes(
    bounds: &HashMap<i32, novarocks_iceberg::iceberg::spec::Datum>,
    field: &str,
) -> Result<BTreeMap<i32, Vec<u8>>, String> {
    bounds
        .iter()
        .map(|(field_id, datum)| {
            datum
                .to_bytes()
                .map(|bytes| (*field_id, bytes.to_vec()))
                .map_err(|e| {
                    format!("convert iceberg datum bound {field}[{field_id}] to bytes failed: {e}")
                })
        })
        .collect()
}

fn retag_data_file_partition_spec_id(
    data_file: DataFile,
    partition_spec_id: i32,
) -> Result<DataFile, String> {
    let mut builder = DataFileBuilder::default();
    builder
        .content(data_file.content_type())
        .file_path(data_file.file_path().to_string())
        .file_format(data_file.file_format())
        .partition(data_file.partition().clone())
        .partition_spec_id(partition_spec_id)
        .record_count(data_file.record_count())
        .file_size_in_bytes(data_file.file_size_in_bytes());

    if !data_file.column_sizes().is_empty() {
        builder.column_sizes(data_file.column_sizes().clone());
    }
    if !data_file.value_counts().is_empty() {
        builder.value_counts(data_file.value_counts().clone());
    }
    if !data_file.null_value_counts().is_empty() {
        builder.null_value_counts(data_file.null_value_counts().clone());
    }
    if !data_file.nan_value_counts().is_empty() {
        builder.nan_value_counts(data_file.nan_value_counts().clone());
    }
    if !data_file.lower_bounds().is_empty() {
        builder.lower_bounds(data_file.lower_bounds().clone());
    }
    if !data_file.upper_bounds().is_empty() {
        builder.upper_bounds(data_file.upper_bounds().clone());
    }
    if let Some(key_metadata) = data_file.key_metadata() {
        builder.key_metadata(Some(key_metadata.to_vec()));
    }
    if let Some(split_offsets) = data_file.split_offsets() {
        builder.split_offsets(Some(split_offsets.to_vec()));
    }
    if let Some(equality_ids) = data_file.equality_ids() {
        builder.equality_ids(Some(equality_ids));
    }
    if let Some(sort_order_id) = data_file.sort_order_id() {
        builder.sort_order_id(sort_order_id);
    }
    builder
        .first_row_id(data_file.first_row_id())
        .referenced_data_file(data_file.referenced_data_file())
        .content_offset(data_file.content_offset())
        .content_size_in_bytes(data_file.content_size_in_bytes());

    builder.build().map_err(|e| {
        format!("failed to retag iceberg data file with partition spec id {partition_spec_id}: {e}")
    })
}

fn unique_file_suffix() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow::array::Array;
    use novarocks_fs::{FsAccessResolver, TokioFileIoRuntime, TokioFileIoSpawner};
    use novarocks_iceberg::iceberg::spec::{
        DataContentType, NestedField, PrimitiveType, Struct, Type,
    };

    use super::*;

    pub(super) fn local_test_binding() -> novarocks_iceberg::access_binding::IcebergReadBinding {
        let runtime = tokio::runtime::Handle::current();
        novarocks_iceberg::access_binding::IcebergReadBinding::new(
            None,
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(runtime.clone())),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.clone()),
            Arc::new(TokioFileIoSpawner::new(runtime)),
        )
    }

    #[test]
    fn parquet_writer_properties_honor_iceberg_row_group_byte_limit() {
        let row_group = parquet_row_group_size_bytes(&HashMap::from([(
            PARQUET_ROW_GROUP_SIZE_BYTES_PROPERTY.to_string(),
            "1024".to_string(),
        )]))
        .expect("valid row-group byte limit")
        .expect("explicit row-group byte limit");
        let properties = parquet_writer_properties(
            row_group.try_into().unwrap(),
            parquet::basic::Compression::UNCOMPRESSED,
            &[],
        );

        assert_eq!(properties.max_row_group_bytes(), Some(1024));
        assert_eq!(properties.write_batch_size(), 16);
        assert_eq!(row_group_write_batch_rows(1024), 16);
    }

    #[test]
    fn parquet_writer_properties_reject_zero_or_malformed_row_group_limit() {
        for value in ["0", "not-a-number"] {
            let error = parquet_row_group_size_bytes(&HashMap::from([(
                PARQUET_ROW_GROUP_SIZE_BYTES_PROPERTY.to_string(),
                value.to_string(),
            )]))
            .expect_err("invalid row-group byte limit must fail");
            assert!(error.to_string().contains("positive byte count"));
        }
    }

    #[test]
    fn retag_unpartitioned_data_file_with_current_default_spec_id() {
        let mut builder = DataFileBuilder::default();
        builder
            .content(DataContentType::Data)
            .file_path("file:///tmp/data.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .record_count(1)
            .file_size_in_bytes(128);
        let data_file = builder.build().unwrap();

        let data_file = retag_data_file_partition_spec_id(data_file, 7).unwrap();

        assert!(
            format!("{data_file:?}").contains("partition_spec_id: 7"),
            "retagged data file should carry the evolved default partition spec id"
        );
    }

    #[tokio::test]
    async fn staged_write_context_from_table_exposes_schema_and_spec() {
        let table = build_unpartitioned_test_table("ctx_schema").await;
        let ctx = StagedWriteContext::from_table(&table).expect("ctx from table");
        assert_eq!(
            ctx.schema().as_struct().fields().len(),
            table.metadata().current_schema().as_struct().fields().len(),
            "context schema must match table current schema"
        );
        assert_eq!(
            ctx.partition_spec_id(),
            table.metadata().default_partition_spec_id()
        );
        assert_eq!(
            ctx.partition_spec().fields().len(),
            table.metadata().default_partition_spec().fields().len(),
            "context partition spec must match table default partition spec"
        );
        let _ = ctx.file_io();
    }

    #[tokio::test]
    async fn staged_write_context_from_parts_uses_supplied_metadata_file_io_and_data_location() {
        let table = build_local_fs_test_table("ctx_from_parts", true).await;
        let writer_schema = table.metadata().current_schema().clone();
        let data_location = format!(
            "{}/custom-data",
            table.metadata().location().trim_end_matches('/')
        );
        let metadata = novarocks_iceberg::iceberg::spec::TableMetadataBuilder::new(
            writer_schema.as_ref().clone(),
            table.metadata().default_partition_spec().as_ref().clone(),
            novarocks_iceberg::iceberg::spec::SortOrder::unsorted_order(),
            table.metadata().location().to_string(),
            novarocks_iceberg::iceberg::spec::FormatVersion::V2,
            std::collections::HashMap::from([(
                "write.data.path".to_string(),
                data_location.clone(),
            )]),
        )
        .expect("metadata builder")
        .build()
        .expect("metadata")
        .metadata;
        let annotated_schema = Arc::new(
            schema_to_arrow_schema(&writer_schema).expect("convert schema to arrow schema"),
        );

        let ctx = StagedWriteContext::from_parts(
            metadata,
            table.file_io().clone(),
            writer_schema,
            annotated_schema,
        )
        .expect("context from parts");

        assert_eq!(
            ctx.partition_spec_id(),
            table.metadata().default_partition_spec_id()
        );
        assert_eq!(
            ctx.partition_spec().fields().len(),
            table.metadata().default_partition_spec().fields().len()
        );

        let staged = write_record_batches(&ctx, vec![test_batch(&[4, 4])])
            .await
            .expect("write through context from parts");
        assert_eq!(staged.len(), 1);
        let path = staged[0].data_file.file_path().to_string();
        assert!(
            path.starts_with(&format!("{data_location}/id=4/")),
            "staged writer should honor supplied write.data.path, got {path}"
        );
        assert!(ctx.file_io().exists(&path).await.expect("exists"));
    }

    #[tokio::test]
    async fn write_record_batches_unpartitioned_produces_one_file() {
        let table = build_unpartitioned_test_table("kernel_unpart").await;
        let ctx = StagedWriteContext::from_table(&table).expect("ctx");
        let staged = write_record_batches(&ctx, vec![test_batch(&[1, 2]), test_batch(&[3])])
            .await
            .expect("write");
        assert_eq!(staged.len(), 1, "one file for unpartitioned batches");
        assert_eq!(staged[0].data_file.record_count(), 3);
        assert!(staged[0].data_file.file_size_in_bytes() > 0);
        let path = staged[0].data_file.file_path().to_string();
        assert!(
            ctx.file_io().exists(&path).await.expect("exists"),
            "staged file must exist"
        );
    }

    #[tokio::test]
    async fn cleanup_staged_files_removes_written_files() {
        let table = build_unpartitioned_test_table("kernel_cleanup").await;
        let ctx = StagedWriteContext::from_table(&table).expect("ctx");
        let staged = write_record_batches(&ctx, vec![test_batch(&[1, 2, 3])])
            .await
            .expect("write");
        let path = staged[0].data_file.file_path().to_string();
        assert!(ctx.file_io().exists(&path).await.expect("exists before"));
        cleanup_staged_files(&ctx, std::slice::from_ref(&path))
            .await
            .expect("cleanup");
        assert!(
            !ctx.file_io().exists(&path).await.expect("exists after"),
            "file removed"
        );
    }

    #[tokio::test]
    async fn to_iceberg_data_file_is_identity() {
        let table = build_unpartitioned_test_table("kernel_id").await;
        let ctx = StagedWriteContext::from_table(&table).expect("ctx");
        let mut staged = write_record_batches(&ctx, vec![test_batch(&[1, 2, 3])])
            .await
            .expect("write");
        let one = staged.remove(0);
        let path = one.data_file.file_path().to_string();
        let count = one.data_file.record_count();
        let df = to_iceberg_data_file(one);
        assert_eq!(df.file_path(), path);
        assert_eq!(df.record_count(), count);
    }

    #[tokio::test]
    async fn staged_data_file_to_writer_report_maps_fields() {
        let table = build_unpartitioned_test_table("kernel_commit").await;
        let ctx = StagedWriteContext::from_table(&table).expect("ctx");
        let staged = write_record_batches(&ctx, vec![test_batch(&[1, 2, 2, 3])])
            .await
            .expect("write");
        let s = &staged[0];
        let expected_path = s.data_file.file_path().to_string();
        let expected_count =
            u64_to_i64(s.data_file.record_count(), "record_count").expect("record count");
        let expected_size =
            u64_to_i64(s.data_file.file_size_in_bytes(), "file_size_in_bytes").expect("file size");

        let report = staged_data_file_to_writer_report(
            s,
            iceberg_report::IcebergPartitionReport {
                partition_path: String::new(),
                null_fingerprint: String::new(),
                partition_spec_id: ctx.partition_spec_id(),
                partition_values: s.data_file.partition().clone(),
            },
            "parquet".to_string(),
            IcebergFileContent::Data,
        )
        .expect("writer report");

        assert_eq!(report.file.path, expected_path);
        assert_eq!(report.file.format, "parquet");
        assert_eq!(report.file.record_count, expected_count);
        assert_eq!(report.file.file_size_in_bytes, expected_size);
        assert_eq!(
            report.file.partition.partition_spec_id,
            ctx.partition_spec_id()
        );
        assert_eq!(report.file.content, IcebergFileContent::Data);
        let column_stats = report.file.column_stats.as_ref().expect("column stats");
        assert_eq!(
            column_stats.column_sizes,
            u64_stats_to_i64(s.data_file.column_sizes(), "column_sizes").expect("column sizes")
        );
        assert_eq!(
            column_stats.value_counts,
            u64_stats_to_i64(s.data_file.value_counts(), "value_counts").expect("value counts")
        );
        assert_eq!(
            column_stats.null_value_counts,
            u64_stats_to_i64(s.data_file.null_value_counts(), "null_value_counts")
                .expect("null value counts")
        );
        assert_eq!(
            column_stats.nan_value_counts,
            u64_stats_to_i64(s.data_file.nan_value_counts(), "nan_value_counts")
                .expect("nan value counts")
        );
        assert_eq!(
            column_stats.lower_bounds,
            datum_bounds_to_bytes(s.data_file.lower_bounds(), "lower_bounds")
                .expect("lower bounds")
        );
        assert_eq!(
            column_stats.upper_bounds,
            datum_bounds_to_bytes(s.data_file.upper_bounds(), "upper_bounds")
                .expect("upper bounds")
        );
    }

    #[test]
    fn iceberg_data_file_to_report_column_stats_preserves_nan_value_counts() {
        let mut builder = DataFileBuilder::default();
        builder
            .content(DataContentType::Data)
            .file_path("file:///tmp/nan.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .record_count(1)
            .file_size_in_bytes(128)
            .nan_value_counts(HashMap::from([(1, 1)]));
        let df = builder.build().expect("data file");

        let stats = iceberg_data_file_to_report_column_stats(&df)
            .expect("report column stats")
            .expect("nan-only stats should be preserved");

        assert_eq!(stats.nan_value_counts.get(&1), Some(&1));
        assert!(stats.column_sizes.is_empty());
        assert!(stats.value_counts.is_empty());
        assert!(stats.null_value_counts.is_empty());
        assert!(stats.lower_bounds.is_empty());
        assert!(stats.upper_bounds.is_empty());
    }

    #[tokio::test]
    async fn streaming_writer_matches_batch_form() {
        let table = build_unpartitioned_test_table("kernel_stream").await;
        let ctx = StagedWriteContext::from_table(&table).expect("ctx");
        let mut w = StagedDataFileWriter::new(ctx);
        w.write_batch(test_batch(&[1, 2])).await.expect("b1");
        w.write_batch(test_batch(&[3])).await.expect("b2");
        let staged = w.finish().await.expect("finish");
        let total: u64 = staged.iter().map(|s| s.data_file.record_count()).sum();
        assert_eq!(total, 3);
    }

    #[tokio::test]
    async fn legacy_streaming_writer_matches_table_batch_api() {
        let table = build_unpartitioned_test_table("legacy_stream").await;
        let batch_files = write_record_batches_as_data_files(
            &table,
            vec![test_batch(&[1, 2]), test_batch(&[]), test_batch(&[3])],
        )
        .await
        .expect("batch write");

        let mut writer =
            IcebergStreamingDataFileWriter::new(table.table.clone()).expect("legacy writer");
        writer
            .write_record_batch(test_batch(&[1, 2]))
            .await
            .expect("stream first batch");
        writer
            .write_record_batch(test_batch(&[]))
            .await
            .expect("stream empty batch");
        writer
            .write_record_batch(test_batch(&[3]))
            .await
            .expect("stream second batch");
        let stream_files = writer.finish().await.expect("stream finish");

        assert_eq!(stream_files.len(), batch_files.len());
        assert_eq!(
            stream_files
                .iter()
                .map(|data_file| data_file.record_count())
                .sum::<u64>(),
            batch_files
                .iter()
                .map(|data_file| data_file.record_count())
                .sum::<u64>()
        );
        assert!(
            stream_files
                .iter()
                .all(|data_file| data_file.file_size_in_bytes() > 0)
        );
    }

    #[tokio::test]
    async fn write_record_batches_partitioned_produces_file_per_partition() {
        let table = build_local_fs_test_table("kernel_part", true).await;
        let ctx = StagedWriteContext::from_table(&table).expect("ctx");
        let batch = test_batch(&[0, 0, 1, 1]);
        let staged = write_record_batches(&ctx, vec![batch])
            .await
            .expect("write");
        assert_eq!(staged.len(), 2, "one file per distinct partition value");
        let mut record_counts = staged
            .iter()
            .map(|s| s.data_file.record_count())
            .collect::<Vec<_>>();
        record_counts.sort_unstable();
        assert_eq!(record_counts, vec![2, 2]);
        for staged_file in &staged {
            let path = staged_file.data_file.file_path().to_string();
            assert!(
                ctx.file_io().exists(&path).await.expect("exists"),
                "staged partition file must exist"
            );
        }
    }

    pub(super) struct LocalFsTestTable {
        table: novarocks_iceberg::iceberg::table::Table,
        _dir: tempfile::TempDir,
    }

    impl std::ops::Deref for LocalFsTestTable {
        type Target = novarocks_iceberg::iceberg::table::Table;

        fn deref(&self) -> &Self::Target {
            &self.table
        }
    }

    async fn build_unpartitioned_test_table(name: &str) -> LocalFsTestTable {
        build_local_fs_test_table(name, false).await
    }

    pub(super) async fn build_local_fs_test_table(
        name: &str,
        partitioned: bool,
    ) -> LocalFsTestTable {
        build_local_fs_test_table_with_spec_id(name, partitioned, 0).await
    }

    async fn build_local_fs_test_table_with_spec_id(
        name: &str,
        partitioned: bool,
        partition_spec_id: i32,
    ) -> LocalFsTestTable {
        let safe_name: String = name
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let dir = tempfile::Builder::new()
            .prefix(&format!("novarocks-iceberg-data-writer-{safe_name}-"))
            .tempdir()
            .expect("create table dir");
        let location = format!("file://{}", dir.path().display());
        let file_io_location = location.clone();

        let schema = Arc::new(
            novarocks_iceberg::iceberg::spec::Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                ])
                .build()
                .expect("schema"),
        );
        let metadata_builder = if partitioned && partition_spec_id > 0 {
            let mut builder = novarocks_iceberg::iceberg::spec::TableMetadataBuilder::new(
                schema.as_ref().clone(),
                novarocks_iceberg::iceberg::spec::PartitionSpec::unpartition_spec(),
                novarocks_iceberg::iceberg::spec::SortOrder::unsorted_order(),
                location,
                novarocks_iceberg::iceberg::spec::FormatVersion::V2,
                std::collections::HashMap::new(),
            )
            .expect("builder");
            for idx in 1..partition_spec_id {
                let transform = if idx <= 3 {
                    novarocks_iceberg::iceberg::spec::Transform::Bucket((idx + 1) as u32)
                } else {
                    novarocks_iceberg::iceberg::spec::Transform::Truncate((idx - 2) as u32)
                };
                let spec = novarocks_iceberg::iceberg::spec::UnboundPartitionSpec::builder()
                    .add_partition_field(1, format!("id_evolved_{idx}"), transform)
                    .expect("add evolved partition field")
                    .build();
                builder = builder
                    .add_default_partition_spec(spec)
                    .expect("add evolved partition spec");
            }
            let identity_spec = novarocks_iceberg::iceberg::spec::UnboundPartitionSpec::builder()
                .add_partition_field(
                    1,
                    "id",
                    novarocks_iceberg::iceberg::spec::Transform::Identity,
                )
                .expect("add identity partition field")
                .build();
            builder
                .add_default_partition_spec(identity_spec)
                .expect("add identity partition spec")
        } else {
            let partition_spec = if partitioned {
                novarocks_iceberg::iceberg::spec::PartitionSpec::builder(schema.clone())
                    .with_spec_id(partition_spec_id)
                    .add_partition_field(
                        "id",
                        "id",
                        novarocks_iceberg::iceberg::spec::Transform::Identity,
                    )
                    .expect("add partition field")
                    .build()
                    .expect("partition spec")
            } else {
                novarocks_iceberg::iceberg::spec::PartitionSpec::unpartition_spec()
            };
            novarocks_iceberg::iceberg::spec::TableMetadataBuilder::new(
                schema.as_ref().clone(),
                partition_spec,
                novarocks_iceberg::iceberg::spec::SortOrder::unsorted_order(),
                location,
                novarocks_iceberg::iceberg::spec::FormatVersion::V2,
                std::collections::HashMap::new(),
            )
            .expect("builder")
        };
        let metadata = metadata_builder.build().expect("metadata").metadata;

        let table = novarocks_iceberg::iceberg::table::Table::builder()
            .identifier(
                novarocks_iceberg::iceberg::TableIdent::from_strs(["db", name])
                    .expect("table ident"),
            )
            .file_io(novarocks_iceberg::fs_io::build_file_io_for_location(
                &file_io_location,
                local_test_binding(),
            ))
            .metadata(metadata)
            .runtime(crate::iceberg::Runtime::try_current().expect("test runtime"))
            .build()
            .expect("table");

        LocalFsTestTable { table, _dir: dir }
    }

    pub(super) fn test_batch(ids: &[i32]) -> arrow::record_batch::RecordBatch {
        use arrow::array::Int32Array;
        use arrow::datatypes::{DataType, Field, Schema};
        use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
        use std::collections::HashMap;

        let field = Field::new("id", DataType::Int32, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            "1".to_string(),
        )]));
        let schema = Arc::new(Schema::new(vec![field]));
        arrow::record_batch::RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(ids.to_vec()))],
        )
        .expect("test batch")
    }

    fn arrow_field_with_iceberg_id(
        name: &str,
        data_type: arrow::datatypes::DataType,
        nullable: bool,
        field_id: i32,
    ) -> arrow::datatypes::Field {
        arrow::datatypes::Field::new(name, data_type, nullable).with_metadata(HashMap::from([(
            parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
            field_id.to_string(),
        )]))
    }

    #[test]
    fn adaptation_rejects_missing_projected_columns() {
        use arrow::array::{Int32Array, Int64Array};
        use arrow::datatypes::{DataType, Schema};
        use std::sync::Arc;

        let source_schema = Arc::new(Schema::new(vec![
            arrow_field_with_iceberg_id("id", DataType::Int32, false, 1),
            arrow_field_with_iceberg_id("amount", DataType::Int64, true, 2),
        ]));
        let source = RecordBatch::try_new(
            source_schema,
            vec![
                Arc::new(Int32Array::from(vec![4])),
                Arc::new(Int64Array::from(vec![400_i64])),
            ],
        )
        .expect("source batch");
        let annotated_schema = Arc::new(Schema::new(vec![
            arrow_field_with_iceberg_id("id", DataType::Int32, false, 1),
            arrow_field_with_iceberg_id("amount", DataType::Int64, true, 2),
            arrow_field_with_iceberg_id("category", DataType::Utf8, true, 3),
        ]));

        let error = adapt_batch(&source, &annotated_schema).expect_err("missing projected column");
        assert!(
            error.to_string().contains("column count mismatch"),
            "{error}"
        );
    }

    #[test]
    fn adaptation_rejects_unprojected_dropped_columns() {
        use arrow::array::{Int32Array, Int64Array, StringArray};
        use arrow::datatypes::{DataType, Schema};
        use std::sync::Arc;

        let source_schema = Arc::new(Schema::new(vec![
            arrow_field_with_iceberg_id("id", DataType::Int32, false, 1),
            arrow_field_with_iceberg_id("region", DataType::Utf8, true, 2),
            arrow_field_with_iceberg_id("amount", DataType::Int64, true, 3),
        ]));
        let source = RecordBatch::try_new(
            source_schema,
            vec![
                Arc::new(Int32Array::from(vec![4])),
                Arc::new(StringArray::from(vec!["US"])),
                Arc::new(Int64Array::from(vec![400_i64])),
            ],
        )
        .expect("source batch");
        let annotated_schema = Arc::new(Schema::new(vec![
            arrow_field_with_iceberg_id("amount", DataType::Int64, true, 3),
            arrow_field_with_iceberg_id("id", DataType::Int32, false, 1),
        ]));

        let error =
            adapt_batch(&source, &annotated_schema).expect_err("unprojected dropped column");
        assert!(
            error.to_string().contains("column count mismatch"),
            "{error}"
        );
    }

    #[test]
    fn annotate_batch_keeps_count_mismatch_error_without_iceberg_identity() {
        use arrow::array::Int32Array;
        use arrow::datatypes::{DataType, Field, Schema};
        use std::sync::Arc;

        let source = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![4]))],
        )
        .expect("source batch");
        let annotated_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("amount", DataType::Int64, true),
        ]));

        let err = adapt_batch(&source, &annotated_schema).expect_err("count mismatch");

        assert!(matches!(&err, WriteAdaptationError::Contract(_)));
        assert_eq!(
            err.to_string(),
            "Iceberg write adaptation column count mismatch: input=1 target=2"
        );
    }

    #[test]
    fn annotate_batch_reannotates_map_column_with_field_ids() {
        use arrow::array::{ArrayRef, Int64Array, MapArray, StructArray};
        use arrow::buffer::OffsetBuffer;
        use arrow::datatypes::{DataType, Field, Fields, Schema};
        use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
        use std::collections::HashMap;
        use std::sync::Arc;

        // Build a runtime MapArray with NO PARQUET:field_id metadata on its
        // inner key / value fields, mirroring execution-produced map arrays.
        let runtime_key_field = Arc::new(Field::new("key", DataType::Int64, false));
        let runtime_value_field = Arc::new(Field::new("value", DataType::Int64, true));
        let runtime_entries_struct_fields: Fields =
            vec![runtime_key_field.clone(), runtime_value_field.clone()].into();
        let runtime_entries_field = Arc::new(Field::new(
            "key_value",
            DataType::Struct(runtime_entries_struct_fields.clone()),
            false,
        ));
        let keys = Arc::new(Int64Array::from(vec![1_i64, 2, 3])) as ArrayRef;
        let values = Arc::new(Int64Array::from(vec![Some(10_i64), Some(20), None])) as ArrayRef;
        let runtime_entries = StructArray::new(
            runtime_entries_struct_fields.clone(),
            vec![keys, values],
            None,
        );
        let offsets = OffsetBuffer::new(vec![0_i32, 2, 3].into());
        let runtime_map = MapArray::try_new(
            runtime_entries_field.clone(),
            offsets,
            runtime_entries,
            None,
            false,
        )
        .expect("runtime map");
        let runtime_schema = Arc::new(Schema::new(vec![Field::new(
            "m",
            DataType::Map(runtime_entries_field.clone(), false),
            false,
        )]));
        let runtime_batch =
            RecordBatch::try_new(runtime_schema, vec![Arc::new(runtime_map)]).expect("batch");

        // Build the annotated target schema where the inner key / value
        // Fields carry PARQUET:field_id metadata. This mirrors what
        // schema_to_arrow_schema produces for an Iceberg Map column.
        let id_meta = |id: &str| -> HashMap<String, String> {
            HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())])
        };
        let target_key_field =
            Arc::new(Field::new("key", DataType::Int64, false).with_metadata(id_meta("9")));
        let target_value_field =
            Arc::new(Field::new("value", DataType::Int64, true).with_metadata(id_meta("10")));
        let target_entries_struct_fields: Fields =
            vec![target_key_field, target_value_field].into();
        let target_entries_field = Arc::new(Field::new(
            "key_value",
            DataType::Struct(target_entries_struct_fields.clone()),
            false,
        ));
        let target_map_field = Arc::new(
            Field::new(
                "m",
                DataType::Map(target_entries_field.clone(), false),
                false,
            )
            .with_metadata(id_meta("5")),
        );
        let annotated_schema = Arc::new(Schema::new(vec![target_map_field]));

        // The trivial path (RecordBatch::try_new with no rebuild) should fail
        // because the inner Struct fields differ in metadata. Our new
        // annotate_batch must succeed by deep-rebuilding the column.
        let trivial = RecordBatch::try_new(
            Arc::clone(&annotated_schema),
            runtime_batch.columns().to_vec(),
        );
        assert!(
            trivial.is_err(),
            "sanity check: strict RecordBatch::try_new should reject the runtime Map column"
        );

        let annotated =
            adapt_batch(&runtime_batch, &annotated_schema).expect("annotate map column");
        assert_eq!(annotated.num_columns(), 1);
        let out_map = annotated
            .column(0)
            .as_any()
            .downcast_ref::<MapArray>()
            .expect("MapArray");
        assert_eq!(out_map.len(), 2);
        // The output's data_type must exactly equal the target's; otherwise
        // try_new would not have returned Ok.
        assert_eq!(
            annotated.schema().field(0).data_type(),
            &DataType::Map(target_entries_field, false)
        );
        // Buffers preserved.
        let out_keys = out_map
            .keys()
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64Array keys");
        assert_eq!(out_keys.values(), &[1, 2, 3]);
        let out_values = out_map
            .values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64Array values");
        assert_eq!(out_values.value(0), 10);
        assert_eq!(out_values.value(1), 20);
        assert!(out_values.is_null(2));
    }

    #[tokio::test]
    async fn sdk_writer_and_iceberg_reader_preserve_deep_parquet_without_using_arrow_hint() {
        use crate::iceberg::spec::{
            FormatVersion, ListType, PartitionSpec, SortOrder, TableMetadataBuilder,
        };
        use arrow::array::{ArrayRef, Int64Array, ListArray};
        use arrow::buffer::OffsetBuffer;
        use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use novarocks_fs::{FileCancellation, FileProjection, FileReadContext};
        use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
        use parquet::arrow::arrow_writer::ArrowWriterOptions;
        use parquet::arrow::{ARROW_SCHEMA_META_KEY, ArrowWriter, PARQUET_FIELD_ID_META_KEY};

        let depth = novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH;
        let mut declared = Type::Primitive(PrimitiveType::Long);
        let mut values: ArrayRef = Arc::new(Int64Array::from(vec![Some(41), None, Some(-8)]));
        for index in (2..=depth).rev() {
            declared = Type::List(ListType::new(
                NestedField::optional(index as i32, "element", declared).into(),
            ));
            values = Arc::new(ListArray::new(
                Arc::new(
                    Field::new("element", values.data_type().clone(), true)
                        .with_metadata([(PARQUET_FIELD_ID_META_KEY.to_owned(), index.to_string())]),
                ),
                OffsetBuffer::new(vec![0, 1, 2, 3].into()),
                values,
                None,
            ));
        }
        let dir = tempfile::tempdir().unwrap();
        let location = format!("file://{}", dir.path().display());
        let schema = crate::iceberg::spec::Schema::builder()
            .with_fields(vec![NestedField::optional(1, "payload", declared).into()])
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            location.clone(),
            FormatVersion::V3,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let table = crate::iceberg::table::Table::builder()
            .identifier(crate::iceberg::TableIdent::from_strs(["db", "sdk_deep"]).unwrap())
            .file_io(crate::fs_io::build_file_io_for_location(
                &location,
                local_test_binding(),
            ))
            .metadata(metadata)
            .runtime(crate::iceberg::Runtime::try_current().unwrap())
            .build()
            .unwrap();
        let input_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("payload", values.data_type().clone(), true)
                .with_metadata([(PARQUET_FIELD_ID_META_KEY.to_owned(), "1".to_owned())]),
        ]));
        let batch = RecordBatch::try_new(input_schema, vec![values]).unwrap();
        let files = write_record_batches_as_data_files(&table, vec![batch.clone()])
            .await
            .unwrap();
        assert_eq!(files.len(), 1);
        let sdk_path = files[0]
            .file_path()
            .strip_prefix("file://")
            .unwrap_or(files[0].file_path());
        let footer = ParquetRecordBatchReaderBuilder::try_new_with_options(
            std::fs::File::open(sdk_path).unwrap(),
            ArrowReaderOptions::new().with_skip_arrow_metadata(true),
        )
        .unwrap();
        assert_eq!(
            footer.parquet_schema().columns()[0]
                .self_type()
                .get_basic_info()
                .id(),
            depth as i32
        );
        assert!(
            footer
                .metadata()
                .file_metadata()
                .key_value_metadata()
                .unwrap()
                .iter()
                .any(|entry| entry.key == ARROW_SCHEMA_META_KEY)
        );
        assert!(
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(sdk_path).unwrap())
                .is_err()
        );

        // Independently written data without a hint uses the same declared values.
        let unhinted = dir.path().join("external-without-hint.parquet");
        let mut writer = ArrowWriter::try_new_with_options(
            std::fs::File::create(&unhinted).unwrap(),
            batch.schema(),
            ArrowWriterOptions::new().with_skip_arrow_metadata(true),
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let runtime = tokio::runtime::Handle::current();
        let context = FileReadContext {
            turn: None,
            cancellation: FileCancellation::new(),
            deadline: None,
            runtime: Arc::new(TokioFileIoRuntime::new(runtime.clone())),
            io_spawner: Arc::new(TokioFileIoSpawner::new(runtime)),
            range: None,
        };
        for path in [sdk_path, unhinted.to_str().unwrap()] {
            let access = FsAccessResolver::new()
                .resolve_location(
                    novarocks_connector_types::StorageAccessDomainId::from_bytes([18; 32]),
                    path,
                    None,
                )
                .unwrap();
            let batches = crate::file_reader::read_parquet_batches_async(
                &access,
                path,
                Some(std::fs::metadata(path).unwrap().len()),
                FileProjection::FieldIds(vec![1]),
                context.clone(),
            )
            .await
            .unwrap();
            assert_eq!(batches.len(), 1);
            let mut leaf = batches[0].batch.column(0);
            for id in 2..=depth {
                let list = leaf.as_any().downcast_ref::<ListArray>().unwrap();
                assert_eq!(list.value_offsets(), &[0, 1, 2, 3]);
                let DataType::List(element) = list.data_type() else {
                    unreachable!()
                };
                assert_eq!(
                    element.metadata().get(PARQUET_FIELD_ID_META_KEY),
                    Some(&id.to_string())
                );
                leaf = list.values();
            }
            assert_eq!(
                leaf.as_any().downcast_ref::<Int64Array>().unwrap(),
                &Int64Array::from(vec![Some(41), None, Some(-8)]),
            );
        }
    }

    #[tokio::test]
    async fn sdk_writer_preserves_view_values_with_target_timezone_nested_ids_and_metrics() {
        use crate::iceberg::spec::{
            FormatVersion, ListType, MapType, PartitionSpec, SortOrder, TableMetadataBuilder,
        };
        use arrow::array::{
            ArrayRef, BinaryViewArray, Float64Array, Int32Array, ListArray, MapArray, StringArray,
            StringViewArray, StructArray, TimestampMicrosecondArray,
        };
        use arrow::buffer::OffsetBuffer;
        use arrow::datatypes::{DataType, Field, Fields, Schema as ArrowSchema};
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use parquet::basic::LogicalType;

        let dir = tempfile::tempdir().unwrap();
        let location = format!("file://{}", dir.path().display());
        let schema = crate::iceberg::spec::Schema::builder()
            .with_schema_id(17)
            .with_fields(vec![
                NestedField::optional(1, "ts", Type::Primitive(PrimitiveType::Timestamptz)).into(),
                NestedField::optional(
                    2,
                    "l",
                    Type::List(ListType::new(
                        NestedField::optional(3, "element", Type::Primitive(PrimitiveType::Binary))
                            .into(),
                    )),
                )
                .into(),
                NestedField::optional(
                    4,
                    "m",
                    Type::Map(MapType::new(
                        NestedField::required(5, "key", Type::Primitive(PrimitiveType::String))
                            .into(),
                        NestedField::optional(6, "value", Type::Primitive(PrimitiveType::Int))
                            .into(),
                    )),
                )
                .into(),
                NestedField::optional(7, "f", Type::Primitive(PrimitiveType::Double)).into(),
            ])
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            location.clone(),
            FormatVersion::V3,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let table = crate::iceberg::table::Table::builder()
            .identifier(crate::iceberg::TableIdent::from_strs(["db", "sdk_layout"]).unwrap())
            .file_io(crate::fs_io::build_file_io_for_location(
                &location,
                local_test_binding(),
            ))
            .metadata(metadata)
            .runtime(crate::iceberg::Runtime::try_current().unwrap())
            .build()
            .unwrap();
        let raw = [0xff, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12];
        let list_payload: ArrayRef = Arc::new(BinaryViewArray::from(vec![Some(&raw[..]), None]));
        let list: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new("item", DataType::BinaryView, true)),
            OffsetBuffer::new(vec![0, 1, 2].into()),
            list_payload.clone(),
            None,
        ));
        let map_key: ArrayRef = Arc::new(StringViewArray::from(vec![
            "Brighton Marina",
            "Björk Harbour",
        ]));
        let fields: Fields = vec![
            Arc::new(Field::new("key", DataType::Utf8View, false)),
            Arc::new(Field::new("value", DataType::Int32, true)),
        ]
        .into();
        let entries = StructArray::new(
            fields.clone(),
            vec![
                map_key.clone(),
                Arc::new(Int32Array::from(vec![Some(1), None])),
            ],
            None,
        );
        let map: ArrayRef = Arc::new(MapArray::new(
            Arc::new(Field::new("entries", DataType::Struct(fields), false)),
            OffsetBuffer::new(vec![0, 1, 2].into()),
            entries,
            None,
            false,
        ));
        let ts: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![Some(-1234567), None]));
        let float: ArrayRef = Arc::new(Float64Array::from(vec![Some(f64::NAN), None]));
        let arrays = vec![ts, list, map, float];
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(
                arrays
                    .iter()
                    .zip(["ts", "l", "m", "f"])
                    .map(|(array, name)| Field::new(name, array.data_type().clone(), true))
                    .collect::<Vec<_>>(),
            )),
            arrays,
        )
        .unwrap();
        let context = StagedWriteContext::from_table(&table).unwrap();
        let supplied = context.adapt(&batch).unwrap();
        let list = supplied
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let map = supplied
            .column(2)
            .as_any()
            .downcast_ref::<MapArray>()
            .unwrap();
        assert!(Arc::ptr_eq(list.values(), &list_payload));
        assert!(Arc::ptr_eq(map.keys(), &map_key));
        let files = write_record_batches_as_data_files(&table, vec![batch])
            .await
            .unwrap();
        assert_eq!(files.len(), 1);
        let path = files[0]
            .file_path()
            .strip_prefix("file://")
            .unwrap_or(files[0].file_path());
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(path).unwrap()).unwrap();
        let columns = reader.parquet_schema().columns();
        assert!(matches!(
            columns[0].logical_type_ref(),
            Some(LogicalType::Timestamp(value)) if value.is_adjusted_to_u_t_c
        ));
        let paths = columns
            .iter()
            .map(|column| column.path().string())
            .collect::<Vec<_>>();
        assert_eq!(
            paths,
            vec![
                "ts",
                "l.list.element",
                "m.key_value.key",
                "m.key_value.value",
                "f"
            ]
        );
        // TableMetadataBuilder assigns fresh IDs: all top-level fields precede children.
        assert_eq!(
            columns
                .iter()
                .map(|column| column.self_type().get_basic_info().id())
                .collect::<Vec<_>>(),
            vec![1, 5, 6, 7, 4]
        );
        assert_eq!(files[0].equality_ids(), None);
        assert_eq!(files[0].nan_value_counts().get(&4), Some(&1));
        assert_eq!(files[0].null_value_counts().get(&4), Some(&1));
        assert_eq!(
            files[0].lower_bounds().get(&6),
            Some(&crate::iceberg::spec::Datum::string("Björk Harbour")),
        );
        assert_eq!(
            files[0].upper_bounds().get(&6),
            Some(&crate::iceberg::spec::Datum::string("Brighton Marina")),
        );
        let batches = reader
            .build()
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let output = &batches[0];
        let ts = output
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(ts.value(0), -1234567);
        assert!(ts.is_null(1));
        let list = output
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let values = list
            .values()
            .as_any()
            .downcast_ref::<arrow::array::LargeBinaryArray>()
            .unwrap();
        assert_eq!(values.value(0), &raw);
        assert!(values.is_null(1));
        let map = output
            .column(2)
            .as_any()
            .downcast_ref::<MapArray>()
            .unwrap();
        assert_eq!(
            map.keys()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "Brighton Marina"
        );
        assert!(map.values().is_null(1));
    }
}

#[cfg(test)]
#[path = "data_writer/journal_tests.rs"]
mod journal_tests;

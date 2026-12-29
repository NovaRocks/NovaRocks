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

//! Iceberg-owned use of connector-neutral physical file I/O.

use std::num::NonZeroUsize;
use std::sync::Arc;

use arrow::array::{ArrayData, ArrayRef, make_array};
use arrow::datatypes::{DataType, Field, FieldRef};
use bytes::Bytes;
use novarocks_connector_types::ConnectorError;
use novarocks_fs::{
    BoundFile, FileBatch, FileFormat, FileIdentity, FileProjection, FileReadContext, FileReadRange,
    FileReadRequest, FileResult, FsAccessHandle, ReaderSizing, open_file_reader,
    open_file_reader_async,
};

#[path = "equality_delete.rs"]
pub mod equality_delete;

#[path = "execution_installer.rs"]
pub mod execution_installer;
#[path = "execution_payload.rs"]
pub mod execution_payload;
#[allow(
    dead_code,
    reason = "ADD FILES registration consumes the footer preview in P08"
)]
pub(crate) mod field_identity;
#[path = "variant.rs"]
pub mod variant;

/// Re-label an Arrow array with an equivalent Iceberg schema type while
/// preserving every physical buffer. Iceberg schema evolution can change
/// nested field metadata without changing the underlying Parquet layout; this
/// belongs to the connector reader, not to the execution engine.
pub fn retag_iceberg_array(array: &ArrayRef, target: &DataType) -> Result<ArrayRef, String> {
    retag_iceberg_array_data(array.to_data(), target).map(make_array)
}

fn retag_iceberg_array_data(data: ArrayData, target: &DataType) -> Result<ArrayData, String> {
    use DataType::*;

    if data.data_type() == target
        && !matches!(
            target,
            DataType::List(_) | DataType::LargeList(_) | DataType::Map(_, _) | DataType::Struct(_)
        )
    {
        return Ok(data);
    }
    let source = data.data_type().clone();
    let children = match (&source, target) {
        (Decimal128(_, source_scale), Decimal128(_, target_scale))
        | (Decimal256(_, source_scale), Decimal256(_, target_scale))
            if source_scale == target_scale =>
        {
            Vec::new()
        }
        (Timestamp(source_unit, _), Timestamp(target_unit, _)) if source_unit == target_unit => {
            Vec::new()
        }
        (Utf8, Binary) | (Binary, Utf8) => Vec::new(),
        (List(source_field), List(target_field)) => {
            let child =
                retag_iceberg_array_data(data.child_data()[0].clone(), target_field.data_type())?;
            let target = List(runtime_iceberg_field(target_field, source_field, &child));
            return rebuild_iceberg_array_data(data, &source, target, vec![child]);
        }
        (LargeList(source_field), LargeList(target_field)) => {
            let child =
                retag_iceberg_array_data(data.child_data()[0].clone(), target_field.data_type())?;
            let target = LargeList(runtime_iceberg_field(target_field, source_field, &child));
            return rebuild_iceberg_array_data(data, &source, target, vec![child]);
        }
        (Map(source_field, source_ordered), Map(target_field, target_ordered))
            if source_ordered == target_ordered =>
        {
            let child =
                retag_iceberg_array_data(data.child_data()[0].clone(), target_field.data_type())?;
            let target = Map(
                runtime_iceberg_field(target_field, source_field, &child),
                *target_ordered,
            );
            return rebuild_iceberg_array_data(data, &source, target, vec![child]);
        }
        (Struct(source_fields), Struct(target_fields))
            if data.child_data().len() == target_fields.len()
                && source_fields.len() == target_fields.len() =>
        {
            let children = target_fields
                .iter()
                .enumerate()
                .map(|(index, field)| {
                    retag_iceberg_array_data(data.child_data()[index].clone(), field.data_type())
                })
                .collect::<Result<Vec<_>, _>>()?;
            let fields = target_fields
                .iter()
                .zip(source_fields.iter())
                .zip(children.iter())
                .map(|((target_field, source_field), child)| {
                    runtime_iceberg_field(target_field, source_field, child)
                })
                .collect::<Vec<_>>();
            return rebuild_iceberg_array_data(data, &source, Struct(fields.into()), children);
        }
        _ => {
            return Err(format!(
                "Iceberg physical Arrow type cannot be metadata-retagged from {source:?} to {target:?}"
            ));
        }
    };
    rebuild_iceberg_array_data(data, &source, target.clone(), children)
}

/// Re-tag one nested child against the Iceberg schema field, widening its
/// nullability only for nulls the array actually carries.
///
/// The Parquet carrier's own `nullable` flag is not evidence of a null; the
/// Iceberg schema is this table's authority on the shape, and a MAP key it
/// declares required must stay required. The null count is the fact.
fn runtime_iceberg_field(target: &FieldRef, _source: &FieldRef, child: &ArrayData) -> FieldRef {
    let nullable = target.is_nullable() || child.null_count() > 0;
    Arc::new(
        Field::new(target.name(), child.data_type().clone(), nullable)
            .with_metadata(target.metadata().clone()),
    )
}

fn rebuild_iceberg_array_data(
    data: ArrayData,
    source: &DataType,
    target: DataType,
    children: Vec<ArrayData>,
) -> Result<ArrayData, String> {
    let mut builder = data.into_builder().data_type(target.clone());
    if !children.is_empty() {
        builder = builder.child_data(children);
    }
    builder.build().map_err(|error| {
        format!("rebuild Iceberg Arrow metadata from {source:?} to {target:?}: {error}")
    })
}

/// Preserve the connector-neutral error taxonomy at the connector's physical
/// filesystem boundary.
pub fn map_file_error(error: novarocks_fs::FileError) -> ConnectorError {
    ConnectorError::from(error)
}

pub(crate) fn corrupt_delete_content(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(
        novarocks_connector_types::ConnectorErrorKind::CorruptData,
        message,
    )
}

pub fn read_parquet_batches(
    access: &FsAccessHandle,
    path: &str,
    file_size: Option<u64>,
    projection: FileProjection,
    context: FileReadContext,
) -> Result<Vec<FileBatch>, String> {
    context.check_active().map_err(|error| error.to_string())?;
    let file = match known_size(file_size) {
        Some(size) => bind(access, path, size)?,
        None => {
            let size = context
                .runtime
                .block_on_u64(Box::pin(stat_size(bind(access, path, 0)?, context.clone())))
                .map_err(|error| error.to_string())?;
            context.check_active().map_err(|error| error.to_string())?;
            bind(access, path, size)?
        }
    };
    let mut reader = open_file_reader(whole_file_request(file, projection, context))
        .map_err(|error| error.to_string())?;
    let mut batches = Vec::new();
    while let Some(batch) = reader.next_batch().map_err(|error| error.to_string())? {
        batches.push(batch);
    }
    reader.close().map_err(|error| error.to_string())?;
    Ok(batches)
}

/// Awaited [`read_parquet_batches`]: an unknown size is a HEAD and the file
/// is read by the awaited reader, both through the source's range service
/// when the read has one.
pub async fn read_parquet_batches_async(
    access: &FsAccessHandle,
    path: &str,
    file_size: Option<u64>,
    projection: FileProjection,
    context: FileReadContext,
) -> Result<Vec<FileBatch>, String> {
    context.check_active().map_err(|error| error.to_string())?;
    let file = match known_size(file_size) {
        Some(size) => bind(access, path, size)?,
        None => {
            let size = stat_size(bind(access, path, 0)?, context.clone())
                .await
                .map_err(|error| error.to_string())?;
            context.check_active().map_err(|error| error.to_string())?;
            bind(access, path, size)?
        }
    };
    let mut reader = open_file_reader_async(whole_file_request(file, projection, context), None)
        .await
        .map_err(|error| error.to_string())?;
    let mut batches = Vec::new();
    while let Some(batch) = reader
        .next_batch()
        .await
        .map_err(|error| error.to_string())?
    {
        batches.push(batch);
    }
    reader.close().map_err(|error| error.to_string())?;
    Ok(batches)
}

/// Visit projected batches without retaining the complete delete file.
pub(crate) async fn visit_parquet_batches_async(
    access: &FsAccessHandle,
    path: &str,
    file_size: Option<u64>,
    projection: FileProjection,
    context: FileReadContext,
    sizing: ReaderSizing,
    mut visit: impl FnMut(FileBatch) -> Result<(), ConnectorError>,
) -> Result<(), ConnectorError> {
    visit_parquet_batches_cooperatively(
        access,
        path,
        file_size,
        projection,
        context,
        sizing,
        |batch| std::future::ready(visit(batch)),
    )
    .await
}

pub(crate) async fn visit_parquet_batches_cooperatively<F>(
    access: &FsAccessHandle,
    path: &str,
    file_size: Option<u64>,
    projection: FileProjection,
    context: FileReadContext,
    sizing: ReaderSizing,
    visit: impl FnMut(FileBatch) -> F,
) -> Result<(), ConnectorError>
where
    F: std::future::Future<Output = Result<(), ConnectorError>>,
{
    let file = bind_sized(access, path, file_size, &context).await?;
    let mut request = whole_file_request(file, projection, context.clone());
    request.sizing = sizing;
    let reader = open_file_reader_async(request, None)
        .await
        .map_err(map_file_error)?;
    drain_batches(reader, &context, visit).await.map(|_| ())
}

/// Visit the rows of a position-delete file that may name `target`.
///
/// Row groups are excluded by the statistics of the very `file_path` column
/// that is projected, so the footer is read first and then continued into the
/// data. The caller still compares every path.
pub(crate) async fn visit_position_deletes_of(
    access: &FsAccessHandle,
    path: &str,
    file_size: Option<u64>,
    target: &str,
    context: FileReadContext,
    (sizing, options): (ReaderSizing, novarocks_fs::FileReaderOptions),
    mut visit: impl FnMut(FileBatch) -> Result<(), ConnectorError>,
) -> Result<novarocks_fs::FileMetricsSnapshot, ConnectorError> {
    use crate::position_delete::{path_predicate, position_delete_projection};

    let file = bind_sized(access, path, file_size, &context).await?;
    let mut request = whole_file_request(file, position_delete_projection(), context.clone());
    request.sizing = sizing;
    request.options = options;
    let footer = novarocks_fs::read_parquet_footer_async(request)
        .await
        .map_err(map_file_error)?;
    let parquet = footer.metadata().file_metadata().schema_descr();
    let predicates = path_predicate(parquet, target)?.into_iter().collect();
    let reader = novarocks_fs::open_footer_read(footer, position_delete_projection(), predicates)
        .await
        .map_err(map_file_error)?;
    drain_batches(reader, &context, |batch| std::future::ready(visit(batch))).await
}

/// Bind `path` with its size, asking storage for a size the caller lacks.
async fn bind_sized(
    access: &FsAccessHandle,
    path: &str,
    file_size: Option<u64>,
    context: &FileReadContext,
) -> Result<BoundFile, ConnectorError> {
    context.check_active().map_err(map_file_error)?;
    let bind = |size| {
        access
            .bind_location(path, FileIdentity::new(path, size, None))
            .map_err(map_file_error)
    };
    let size = match known_size(file_size) {
        Some(size) => size,
        None => stat_size(bind(0)?, context.clone())
            .await
            .map_err(map_file_error)?,
    };
    bind_input(access, path, size, context)
        .await
        .map_err(map_file_error)
}

async fn bind_input(
    access: &FsAccessHandle,
    path: &str,
    size: u64,
    context: &FileReadContext,
) -> FileResult<BoundFile> {
    let file = access.bind_location(path, FileIdentity::new(path, size, None))?;
    let Some(reference) = access.page_reference() else {
        return Ok(file);
    };
    let stop = context.bounded_cancellation();
    if let Some(range) = &context.range {
        let identity = range.pin_reference(file, reference, stop).await?;
        access.bind_location(path, identity)
    } else {
        file.pin_reference(reference, &stop).await
    }
}

async fn drain_batches<F>(
    mut reader: novarocks_fs::AsyncFileBatchReader,
    context: &FileReadContext,
    mut visit: impl FnMut(FileBatch) -> F,
) -> Result<novarocks_fs::FileMetricsSnapshot, ConnectorError>
where
    F: std::future::Future<Output = Result<(), ConnectorError>>,
{
    let outcome = async {
        while let Some(batch) = reader.next_batch().await.map_err(map_file_error)? {
            context.check_active().map_err(map_file_error)?;
            visit(batch).await?;
            // Cached input may make next_batch immediately ready. Release the
            // driver after each bounded batch, preserving full artifact validation.
            tokio::task::yield_now().await;
        }
        Ok(())
    }
    .await;
    let metrics = reader.metrics_snapshot();
    let closed = reader.close().map_err(map_file_error);
    outcome.and(closed).map(|_| metrics)
}

/// Read one range of `path`.
pub async fn read_bytes_async(
    access: &FsAccessHandle,
    path: &str,
    file_size: Option<u64>,
    range: FileReadRange,
    context: &FileReadContext,
) -> Result<Bytes, String> {
    // Historical non-delete callers retain their string boundary explicitly.
    read_bytes_async_typed(access, path, file_size, range, context)
        .await
        .map_err(|error| error.to_string())
}

pub(crate) async fn read_bytes_async_typed(
    access: &FsAccessHandle,
    path: &str,
    file_size: Option<u64>,
    range: FileReadRange,
    context: &FileReadContext,
) -> Result<Bytes, ConnectorError> {
    context.check_active().map_err(map_file_error)?;
    read_range(access, path, file_size, range, context)
        .map_err(map_file_error)?
        .await
        .map_err(map_file_error)
}

fn known_size(file_size: Option<u64>) -> Option<u64> {
    file_size.filter(|size| *size > 0)
}

fn bind(access: &FsAccessHandle, path: &str, size: u64) -> Result<BoundFile, String> {
    access
        .bind_location(path, FileIdentity::new(path, size, None))
        .map_err(|error| error.to_string())
}

pub(crate) fn default_reader_sizing() -> ReaderSizing {
    let defaults = crate::catalog_config::IcebergCatalogReadConfig::default();
    ReaderSizing {
        max_read_rows: NonZeroUsize::new(defaults.max_read_rows as usize)
            .expect("catalog default row limit is nonzero"),
        max_read_bytes: defaults.max_read_bytes as u64,
    }
}

fn whole_file_request(
    file: BoundFile,
    projection: FileProjection,
    context: FileReadContext,
) -> FileReadRequest {
    FileReadRequest {
        file,
        // Iceberg metadata and the physical footer own field identities (ADR-0213).
        format: FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::SkipArrowHint),
        range: FileReadRange::WholeFile,
        projection,
        sizing: default_reader_sizing(),
        predicates: Arc::new([]),
        row_groups: None,
        options: Default::default(),
        prepared_input: None,
        context,
    }
}

/// The size of `file` in storage: a HEAD through the source's range service
/// when the read has one, under the read's cancellation and deadline.
async fn stat_size(file: BoundFile, context: FileReadContext) -> FileResult<u64> {
    let cancellation = context.bounded_cancellation();
    let Some(range) = context.range else {
        return file.stat(&cancellation).await;
    };
    let mut request = range.stat_wait(file, cancellation).await?;
    request.size_ready().await
}

/// One read of `range` of `path`. With a range service, an unknown size is
/// a HEAD first and the read is a managed request, so neither bypasses the
/// source's I/O windows; without one it is a direct read.
fn read_range(
    access: &FsAccessHandle,
    path: &str,
    file_size: Option<u64>,
    range: FileReadRange,
    context: &FileReadContext,
) -> FileResult<impl std::future::Future<Output = FileResult<Bytes>> + Send + 'static> {
    let provisional = access.bind_location(
        path,
        FileIdentity::new(path, file_size.unwrap_or_default(), None),
    )?;
    let access = access.clone();
    let path = path.to_string();
    let context = context.clone();
    Ok(async move {
        let cancellation = context.bounded_cancellation();
        if context.range.is_none() && access.page_reference().is_none() {
            return provisional.read(range, &cancellation).await;
        }
        let file = match (known_size(file_size), access.page_reference()) {
            (None, Some(novarocks_fs::FileReference::Metadata)) => match &context.range {
                Some(binding) => {
                    binding
                        .bind_metadata(&access, &path, cancellation.clone())
                        .await?
                }
                None => access.bind_metadata(&path, &cancellation).await?,
            },
            (size, _) => {
                let len = match size {
                    Some(size) => size,
                    None => stat_size(provisional, context.clone()).await?,
                };
                bind_input(&access, &path, len, &context).await?
            }
        };
        let size = file.identity().file_size();
        let range = match range {
            FileReadRange::Bounded { .. } => range,
            FileReadRange::WholeFile if size == 0 => return Ok(Bytes::new()),
            FileReadRange::WholeFile => FileReadRange::bounded(0, size)?,
        };
        let Some(binding) = context.range else {
            return file.read(range, &cancellation).await;
        };
        let mut request = binding.start_wait(file, range, cancellation).await?;
        request.result_ready().await
    })
}

#[cfg(test)]
pub(crate) mod tests;

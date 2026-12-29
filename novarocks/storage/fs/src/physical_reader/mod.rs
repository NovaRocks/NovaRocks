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

mod chunk_reader;
mod orc;
pub use orc::{OrcFileFacts, OrcFooterRead, OrcStripe, OrcType, read_orc_footer_async};
mod parquet;
mod range_io;

use std::sync::Arc;

use crate::{
    FileBatch, FileBatchReader, FileError, FileFormat, FileMetricsSnapshot, FileProjection,
    FileReadRequest, FileResult, ParquetLeafPredicate,
};

const ORC_SUSPENSION: &str = "ORC physical reads are suspended; restore support after orc-rust releases Arrow 60 and Zstd 0.14 support.";

pub fn open_file_reader(request: FileReadRequest) -> FileResult<Box<dyn FileBatchReader>> {
    open_file_reader_with_parquet_inspection(request, None)
}

/// Open a physical reader using a previously inspected, provenance-bound
/// Parquet footer when one is available for this exact file.
pub fn open_file_reader_with_parquet_inspection(
    request: FileReadRequest,
    inspection: Option<&ParquetMetadataInspection>,
) -> FileResult<Box<dyn FileBatchReader>> {
    request.context.check_active()?;
    match request.format {
        FileFormat::Parquet(policy) => Ok(Box::new(parquet::ParquetPhysicalReader::try_new(
            request, policy, inspection,
        )?)),
        FileFormat::Orc => Err(FileError::unsupported(ORC_SUSPENSION)),
    }
}

/// Opens a Parquet reader for a caller that must not block: its footer, page
/// indexes and data ranges are awaited through the source's range service,
/// and the decoder runs on the awaiting task. ORC physical reads are suspended
/// until orc-rust releases support for Arrow 60 and Zstd 0.14.
pub async fn open_file_reader_async(
    request: FileReadRequest,
    inspection: Option<&ParquetMetadataInspection>,
) -> FileResult<AsyncFileBatchReader> {
    request.context.check_active()?;
    let FileFormat::Parquet(policy) = request.format else {
        return Err(FileError::unsupported(ORC_SUSPENSION));
    };
    Ok(AsyncFileBatchReader {
        inner: parquet::ParquetPhysicalReader::try_new_async(request, policy, inspection).await?,
    })
}

/// Reads the footer of `request`'s Parquet file and stops there. The caller
/// binds its projection and predicates against the footer and passes them to
/// [`open_footer_read`]; the ones in `request` are not used.
pub async fn read_parquet_footer_async(request: FileReadRequest) -> FileResult<ParquetFooterRead> {
    let FileFormat::Parquet(policy) = request.format else {
        return Err(FileError::invalid(
            "reading a Parquet footer requires Parquet format",
        ));
    };
    ParquetFooterRead::try_new(request, policy).await
}

/// Continue a footer read into its data.
pub async fn open_footer_read(
    footer: ParquetFooterRead,
    projection: FileProjection,
    predicates: Arc<[ParquetLeafPredicate]>,
) -> FileResult<AsyncFileBatchReader> {
    Ok(AsyncFileBatchReader {
        inner: footer.open(projection, predicates).await?,
    })
}

/// A physical reader whose input is awaited rather than fetched on a
/// blocked thread; the awaited counterpart of a [`FileBatchReader`].
pub struct AsyncFileBatchReader {
    inner: parquet::ParquetPhysicalReader,
}

impl AsyncFileBatchReader {
    /// The next batch returned by the decoder, or `None` at the end.
    pub async fn next_batch(&mut self) -> FileResult<Option<FileBatch>> {
        self.inner.next_batch_async().await
    }

    pub fn close(&mut self) -> FileResult<()> {
        self.inner.close()
    }

    pub fn metrics_snapshot(&self) -> FileMetricsSnapshot {
        self.inner.metrics_snapshot()
    }

    pub fn reader_batch_rows(&self) -> Option<usize> {
        self.inner.reader_batch_rows()
    }

    /// Decoder field layout before applying the request's root projection.
    /// Absent when no rows were selected and no decoder was built.
    pub fn decoder_file_schema(&self) -> Option<&arrow::datatypes::SchemaRef> {
        self.inner.decoder_file_schema.as_ref()
    }
}

pub use parquet::{
    MAX_PARQUET_INSPECTION_PHYSICAL_COLUMNS, MAX_PARQUET_INSPECTION_ROW_GROUPS,
    MAX_PARQUET_INSPECTION_STATISTIC_CELLS, MAX_PARQUET_INSPECTION_STATISTIC_VALUE_BYTES,
    ParquetColumnStatistics, ParquetFooterRead, ParquetMetadataInspection, ParquetPhysicalColumn,
    ParquetPhysicalType, ParquetRowGroupLayout, ParquetStatisticsSortOrder, ParquetStatisticsValue,
    inspect_parquet_metadata, inspect_parquet_metadata_async,
    inspect_parquet_metadata_from_prepared, parquet_footer_range, plan_parquet_input_ranges,
};

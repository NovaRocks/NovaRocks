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
        FileFormat::Orc => Err(FileError::unsupported(
            "ORC requires the asynchronous file reader",
        )),
    }
}

/// Await input on the bound range service and decode on the calling task.
pub async fn open_file_reader_async(
    request: FileReadRequest,
    inspection: Option<&ParquetMetadataInspection>,
) -> FileResult<AsyncFileBatchReader> {
    request.context.check_active()?;
    match request.format {
        FileFormat::Parquet(policy) => Ok(AsyncFileBatchReader {
            inner: FormatReader::Parquet(Box::new(
                parquet::ParquetPhysicalReader::try_new_async(request, policy, inspection).await?,
            )),
        }),
        FileFormat::Orc => {
            if inspection.is_some() {
                return Err(FileError::invalid(
                    "ORC does not accept a Parquet inspection",
                ));
            }
            let projection = request.projection.clone();
            open_orc_footer_read(
                read_orc_footer_async(request, false).await?,
                projection,
                true,
                &[],
            )
        }
    }
}

/// Bind physical roots after inspecting the same authorized ORC file.
/// Direct readers always request positions. Connectors can omit them for
/// whole-file scans without any consumers of physical row numbers.
/// Timestamp leaves use Decimal128(38,9) for exact epoch nanoseconds with
/// Trino 484's negative-second adjustment already applied. Use the original
/// ORC type ID to distinguish local timestamps from UTC instants.
/// Predicates name directly comparable physical roots. They only exclude
/// stripes. The caller must still filter the rows of every surviving batch.
pub fn open_orc_footer_read(
    footer: OrcFooterRead,
    projection: FileProjection,
    positions: bool,
    predicates: &[crate::OrcRootPredicate],
) -> FileResult<AsyncFileBatchReader> {
    Ok(AsyncFileBatchReader {
        inner: FormatReader::Orc(Box::new(orc::Reader::open(
            footer, projection, positions, predicates,
        )?)),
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
        inner: FormatReader::Parquet(Box::new(footer.open(projection, predicates).await?)),
    })
}

/// A physical reader whose input is awaited rather than fetched on a
/// blocked thread; the awaited counterpart of a [`FileBatchReader`].
pub struct AsyncFileBatchReader {
    inner: FormatReader,
}

enum FormatReader {
    Parquet(Box<parquet::ParquetPhysicalReader>),
    Orc(Box<orc::Reader>),
}

impl AsyncFileBatchReader {
    /// The next batch returned by the decoder, or `None` at the end.
    pub async fn next_batch(&mut self) -> FileResult<Option<FileBatch>> {
        match &mut self.inner {
            FormatReader::Parquet(reader) => reader.next_batch_async().await,
            FormatReader::Orc(reader) => reader.next_batch().await,
        }
    }

    pub fn close(&mut self) -> FileResult<()> {
        match &mut self.inner {
            FormatReader::Parquet(reader) => reader.close(),
            FormatReader::Orc(reader) => {
                reader.close();
                Ok(())
            }
        }
    }

    pub fn metrics_snapshot(&self) -> FileMetricsSnapshot {
        match &self.inner {
            FormatReader::Parquet(reader) => reader.metrics_snapshot(),
            FormatReader::Orc(reader) => reader.metrics_snapshot(),
        }
    }

    pub fn reader_batch_rows(&self) -> Option<usize> {
        match &self.inner {
            FormatReader::Parquet(reader) => reader.reader_batch_rows(),
            FormatReader::Orc(reader) => reader.reader_batch_rows(),
        }
    }

    /// Decoder field layout before delivery reordering and repetition.
    /// ORC exposes the unique selected roots in physical order.
    pub fn decoder_file_schema(&self) -> Option<&arrow::datatypes::SchemaRef> {
        match &self.inner {
            FormatReader::Parquet(reader) => reader.decoder_file_schema.as_ref(),
            FormatReader::Orc(reader) => reader.schema(),
        }
    }
}

pub use parquet::{
    MAX_PARQUET_INSPECTION_PHYSICAL_COLUMNS, MAX_PARQUET_INSPECTION_ROW_GROUPS,
    MAX_PARQUET_INSPECTION_STATISTIC_CELLS, MAX_PARQUET_INSPECTION_STATISTIC_VALUE_BYTES,
    ParquetColumnStatistics, ParquetFooterRead, ParquetLeafBatch, ParquetLeafColumn,
    ParquetLeafFooter, ParquetLeafOptions, ParquetLeafReader, ParquetLeafValues,
    ParquetMetadataInspection, ParquetPhysicalColumn, ParquetPhysicalType, ParquetRowGroupLayout,
    ParquetStatisticsSortOrder, ParquetStatisticsValue, inspect_parquet_metadata,
    inspect_parquet_metadata_async, inspect_parquet_metadata_from_prepared, parquet_footer_range,
    plan_parquet_input_ranges,
};

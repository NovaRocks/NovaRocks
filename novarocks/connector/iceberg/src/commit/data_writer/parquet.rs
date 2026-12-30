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

//! The SDK rebuilds Arrow fields on file open, losing the UUID annotation,
//! and cannot index Variant statistics. Keep the SDK rolling writer and
//! partition handling, supplying the physical writer for these schemas.

use crate::file_reader::field_identity::ResolvedParquetLeaf;
use crate::iceberg::{
    Error, ErrorKind, Result,
    io::{FileWrite, OutputFile},
    spec::{
        DataContentType, DataFileBuilder, DataFileFormat, PrimitiveType, SchemaRef as TableSchema,
        Struct, Type,
    },
    writer::{
        CurrentFileStatus,
        file_writer::{FileWriter, FileWriterBuilder, ParquetWriter, ParquetWriterBuilder},
    },
};
use crate::schema_mapping::field_id_for_arrow_field;
use arrow::record_batch::RecordBatch;
use arrow_schema::{DataType, FieldRef, Schema, SchemaRef};
use bytes::Bytes;
use futures::future::BoxFuture;
use parquet::arrow::{AsyncArrowWriter, async_writer::AsyncFileWriter};
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::properties::WriterProperties;
use std::sync::Arc;

#[derive(Clone)]
pub(super) enum DataParquetBuilder {
    Sdk(ParquetWriterBuilder),
    Annotated {
        table: TableSchema,
        schema: SchemaRef,
        props: WriterProperties,
    },
}

// Design: ADR-0460 (docs/adr/ADR-0460-preserve-iceberg-logical-types-and-retained-field-identity.md)
impl DataParquetBuilder {
    pub(super) fn new(
        props: WriterProperties,
        table: TableSchema,
        schema: &SchemaRef,
    ) -> std::result::Result<Self, String> {
        if !table.field_id_to_fields().values().any(|field| {
            matches!(
                field.field_type.as_ref(),
                Type::Primitive(PrimitiveType::Uuid) | Type::Variant(_)
            )
        }) {
            return Ok(Self::Sdk(ParquetWriterBuilder::new(props, table)));
        }
        let fields = schema
            .fields()
            .iter()
            .map(|field| annotate(field, &table))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
        Ok(Self::Annotated {
            table,
            schema,
            props,
        })
    }
}

fn annotate(field: &FieldRef, table: &TableSchema) -> std::result::Result<FieldRef, String> {
    let mut result = field.as_ref().clone();
    match field.data_type() {
        DataType::FixedSizeBinary(16) => {
            let id = field_id_for_arrow_field(field)?
                .ok_or_else(|| format!("missing Iceberg field ID for {}", field.name()))?;
            let source = table
                .field_by_id(id)
                .ok_or_else(|| format!("unknown Iceberg field ID {id}"))?;
            if matches!(
                source.field_type.as_ref(),
                Type::Primitive(PrimitiveType::Uuid)
            ) {
                result
                    .try_with_extension_type(arrow_schema::extension::Uuid)
                    .map_err(|error| error.to_string())?;
            }
        }
        DataType::List(item) => result.set_data_type(DataType::List(annotate(item, table)?)),
        DataType::Map(entries, sorted) => {
            result.set_data_type(DataType::Map(annotate(entries, table)?, *sorted))
        }
        DataType::Struct(fields) => {
            let fields = fields
                .iter()
                .map(|child| annotate(child, table))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            result.set_data_type(DataType::Struct(fields.into()));
        }
        _ => return Ok(field.clone()),
    }
    Ok(Arc::new(result))
}

struct Output(Box<dyn FileWrite>);

impl AsyncFileWriter for Output {
    fn write(&mut self, bytes: Bytes) -> BoxFuture<'_, ParquetResult<()>> {
        Box::pin(async move {
            self.0
                .write(bytes)
                .await
                .map_err(|e| ParquetError::External(Box::new(e)))
        })
    }

    fn complete(&mut self) -> BoxFuture<'_, ParquetResult<()>> {
        Box::pin(async move {
            self.0
                .close()
                .await
                .map(|_| ())
                .map_err(|e| ParquetError::External(Box::new(e)))
        })
    }
}

pub(super) enum DataParquetWriter {
    Sdk(Box<ParquetWriter>),
    Annotated(Box<Annotated>),
}

pub(super) struct Annotated {
    writer: AsyncArrowWriter<Output>,
    path: String,
    table: TableSchema,
    rows: usize,
}

fn parquet_error(error: ParquetError) -> Error {
    Error::new(ErrorKind::Unexpected, "write Iceberg Parquet data file").with_source(error)
}

impl FileWriterBuilder for DataParquetBuilder {
    type R = DataParquetWriter;
    async fn build(&self, file: OutputFile) -> Result<Self::R> {
        match self {
            Self::Sdk(builder) => Ok(DataParquetWriter::Sdk(Box::new(builder.build(file).await?))),
            Self::Annotated {
                table,
                schema,
                props,
            } => {
                let writer = AsyncArrowWriter::try_new(
                    Output(file.writer().await?),
                    schema.clone(),
                    Some(props.clone()),
                )
                .map_err(parquet_error)?;
                Ok(DataParquetWriter::Annotated(Box::new(Annotated {
                    writer,
                    path: file.location().to_owned(),
                    table: table.clone(),
                    rows: 0,
                })))
            }
        }
    }
}

impl CurrentFileStatus for DataParquetWriter {
    fn current_file_path(&self) -> String {
        match self {
            Self::Sdk(w) => w.current_file_path(),
            Self::Annotated(w) => w.path.clone(),
        }
    }
    fn current_row_num(&self) -> usize {
        match self {
            Self::Sdk(w) => w.current_row_num(),
            Self::Annotated(w) => w.rows,
        }
    }
    fn current_written_size(&self) -> usize {
        match self {
            Self::Sdk(w) => w.current_written_size(),
            Self::Annotated(w) => w.writer.bytes_written() + w.writer.in_progress_size(),
        }
    }
}

impl FileWriter for DataParquetWriter {
    async fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        match self {
            Self::Sdk(w) => w.write(batch).await,
            Self::Annotated(w) => {
                w.writer.write(batch).await.map_err(parquet_error)?;
                w.rows += batch.num_rows();
                Ok(())
            }
        }
    }

    async fn close(self) -> Result<Vec<DataFileBuilder>> {
        let mut file = match self {
            Self::Annotated(w) => w,
            Self::Sdk(w) => return w.close().await,
        };
        let metadata = file.writer.finish().await.map_err(parquet_error)?;
        // Only user fields have IDs. Variant encoding leaves must not
        // contribute bounds for the enclosing Variant field.
        let leaves = metadata
            .file_metadata()
            .schema_descr()
            .columns()
            .iter()
            .map(|column| {
                let info = column.self_type().get_basic_info();
                ResolvedParquetLeaf {
                    field_id: info.has_id().then(|| info.id()),
                    repeated: column.max_rep_level() > 0,
                }
            })
            .collect();
        let metrics =
            crate::parquet_metrics::analyze_footer_metrics(&metadata, &leaves, &file.table)
                .and_then(|plan| plan.materialize())
                .map_err(|e| Error::new(ErrorKind::DataInvalid, e.to_string()))?;
        let mut builder = DataFileBuilder::default();
        builder
            .content(DataContentType::Data)
            .file_path(file.path)
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::empty())
            .record_count(metrics.record_count)
            .file_size_in_bytes(file.writer.bytes_written() as u64)
            .column_sizes(metrics.column_sizes)
            .value_counts(metrics.value_counts)
            .null_value_counts(metrics.null_value_counts)
            .lower_bounds(metrics.lower_bounds)
            .upper_bounds(metrics.upper_bounds)
            .split_offsets(super::super::write_io::collect_split_offsets(&metadata));
        Ok(vec![builder])
    }
}

#[cfg(test)]
#[path = "parquet/tests.rs"]
mod tests;

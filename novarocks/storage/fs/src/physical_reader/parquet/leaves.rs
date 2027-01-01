// SPDX-License-Identifier: Apache-2.0

//! Some logical types cannot be represented by the Arrow interpretation of a
//! Parquet file (e.g. a year-2500 INT96). Deliver the original leaf streams
//! together, before narrowing, with one record budget per row group.
use super::*;
use parquet::column::reader::{ColumnReader, get_column_reader};
use parquet::data_type::{ByteArray, FixedLenByteArray, Int96};
use parquet::file::serialized_reader::SerializedPageReader;

#[derive(Debug)]
pub enum ParquetLeafValues {
    Boolean(Vec<bool>),
    Int32(Vec<i32>),
    Int64(Vec<i64>),
    Int96(Vec<Int96>),
    Float(Vec<f32>),
    Double(Vec<f64>),
    Binary(Vec<ByteArray>),
    Fixed(Vec<FixedLenByteArray>),
}

#[derive(Debug)]
pub struct ParquetLeafColumn {
    /// Only non-null values, in definition order.
    pub values: ParquetLeafValues,
    /// Implicit zero levels are omitted when the corresponding maximum is zero.
    pub definitions: Vec<i16>,
    pub repetitions: Vec<i16>,
}

#[derive(Debug)]
pub struct ParquetLeafBatch {
    pub first_row: u64,
    pub rows: usize,
    /// In the exact order requested by the caller.
    pub columns: Vec<ParquetLeafColumn>,
}

pub struct ParquetLeafReader {
    open: ReaderOpen,
    metadata: Arc<ParquetMetaData>,
    options: FileReaderOptions,
    context: FileReadContext,
    leaves: Vec<usize>,
    groups: VecDeque<(usize, PositionSpan)>,
    columns: Vec<ColumnReader>,
    batch_rows: usize,
}

impl ParquetFooterRead {
    /// Apply necessary domains bound to this footer's physical leaves. As
    /// with the Arrow reader, the predicates are supplied after the footer.
    /// Selection still uses the original split range and row-group ordinals.
    pub fn open_leaves_with_predicates(
        mut self,
        leaves: Vec<usize>,
        predicates: Arc<[ParquetLeafPredicate]>,
    ) -> FileResult<ParquetLeafReader> {
        self.request.predicates = predicates;
        self.open_leaves(leaves)
    }

    /// Continue this read using the file's physical leaf ordinals. Only
    /// whole row groups within the split participate. The caller binds the
    /// leaves against this footer, including any nested projection.
    pub fn open_leaves(self, leaves: Vec<usize>) -> FileResult<ParquetLeafReader> {
        let Self {
            request,
            open,
            footer,
        } = self;
        let metadata = footer.metadata().clone();
        let schema = metadata.file_metadata().schema_descr();
        if leaves.iter().any(|&leaf| leaf >= schema.num_columns()) {
            return Err(FileError::invalid("Unknown Parquet leaf"));
        }
        request.context.check_active()?;
        let groups = open
            .selected_groups(&request, &metadata)?
            .into_iter()
            .map(|g| g.ordinal)
            .collect::<Vec<_>>();
        let batch_rows =
            representation::leaf_batch_rows(&metadata, &groups, &leaves, request.sizing);
        let rows = rows_to_read(&metadata, &groups, None)?;
        Ok(ParquetLeafReader {
            open,
            metadata,
            options: request.options,
            context: request.context,
            leaves,
            groups: rows.row_groups.into_iter().zip(rows.positions).collect(),
            columns: Vec::new(),
            batch_rows,
        })
    }
}

impl ParquetLeafReader {
    pub fn metrics_snapshot(&self) -> FileMetricsSnapshot {
        self.open.metrics.snapshot()
    }

    pub fn reader_batch_rows(&self) -> usize {
        self.batch_rows
    }

    /// Compressed input for the group containing the next batch. Callers
    /// can reserve this before any data request, even for the first group.
    pub fn next_group_bytes(&self) -> u64 {
        let Some(&(group, _)) = self.groups.front() else {
            return 0;
        };
        let group = self.metadata.row_group(group);
        self.leaves.iter().fold(0u64, |total, &leaf| {
            total.saturating_add(group.column(leaf).compressed_size() as u64)
        })
    }

    async fn load_group(&mut self, index: usize, rows: usize) -> FileResult<()> {
        let group = self.metadata.row_group(index);
        let ranges = self
            .leaves
            .iter()
            .map(|&leaf| {
                let (start, len) = group.column(leaf).byte_range();
                Ok(start..start.checked_add(len).ok_or_else(|| {
                    FileError::new(FileErrorKind::Corrupt, "Parquet chunk range overflow")
                })?)
            })
            .collect::<FileResult<Vec<_>>>()?;
        let data =
            read_decoder_ranges_async(&self.open.chunk_reader, &ranges, self.options).await?;
        for (&leaf, bytes) in self.leaves.iter().zip(data) {
            self.context.check_active()?;
            // Each Bytes starts at the dictionary (if present) or the first
            // data page. Sequential page reading only needs this local range.
            let chunk = group
                .column(leaf)
                .clone()
                .into_builder()
                .set_data_page_offset(0)
                .set_dictionary_page_offset(None)
                .build()
                .map_err(|e| parquet_error("bind Parquet chunk", e))?;
            let pages = SerializedPageReader::new(Arc::new(bytes), &chunk, rows, None)
                .map_err(|e| parquet_error("open Parquet pages", e))?;
            self.columns
                .push(get_column_reader(chunk.column_descr_ptr(), Box::new(pages)));
        }
        Ok(())
    }

    pub async fn next_batch(&mut self) -> FileResult<Option<ParquetLeafBatch>> {
        self.context.cooperate().await?;
        let Some(&(group, span)) = self.groups.front() else {
            return Ok(None);
        };
        let began = Instant::now();
        if self.columns.is_empty() && !self.leaves.is_empty() {
            self.load_group(group, span.remaining).await?;
        }
        let rows = self.batch_rows.min(span.remaining);
        let mut columns = Vec::with_capacity(self.columns.len());
        let schema = self.metadata.file_metadata().schema_descr();
        for (&leaf, reader) in self.leaves.iter().zip(&mut self.columns) {
            self.context.check_active()?;
            let field = schema.column(leaf);
            columns.push(read_column(
                reader,
                rows,
                field.max_def_level(),
                field.max_rep_level(),
            )?);
        }
        if rows == span.remaining {
            self.groups.pop_front();
            self.columns.clear();
        } else {
            let current = &mut self.groups.front_mut().expect("current row group").1;
            current.next += rows as u64;
            current.remaining -= rows;
        }
        self.open
            .metrics
            .record_decode(rows, began.elapsed().as_nanos());
        self.open.metrics.record_delivery();
        Ok(Some(ParquetLeafBatch {
            first_row: span.next,
            rows,
            columns,
        }))
    }
}

fn read_column(
    reader: &mut ColumnReader,
    rows: usize,
    def: i16,
    rep: i16,
) -> FileResult<ParquetLeafColumn> {
    let mut definitions = Vec::new();
    let mut repetitions = Vec::new();
    macro_rules! read {
        ($reader:expr, $variant:ident) => {{
            let mut values = Vec::new();
            let (records, _, _) = $reader
                .read_records(
                    rows,
                    (def > 0).then_some(&mut definitions),
                    (rep > 0).then_some(&mut repetitions),
                    &mut values,
                )
                .map_err(|e| parquet_error("decode Parquet leaf", e))?;
            if records != rows {
                return Err(FileError::new(
                    FileErrorKind::Corrupt,
                    "Parquet leaf ended before the row group",
                ));
            }
            ParquetLeafValues::$variant(values)
        }};
    }
    use ColumnReader::*;
    let values = match reader {
        BoolColumnReader(r) => read!(r, Boolean),
        Int32ColumnReader(r) => read!(r, Int32),
        Int64ColumnReader(r) => read!(r, Int64),
        Int96ColumnReader(r) => read!(r, Int96),
        FloatColumnReader(r) => read!(r, Float),
        DoubleColumnReader(r) => read!(r, Double),
        ByteArrayColumnReader(r) => read!(r, Binary),
        FixedLenByteArrayColumnReader(r) => read!(r, Fixed),
    };
    // The decoder counts values only at the maximum definition level.
    // A malformed level above that maximum must not index the dense values.
    if definitions.iter().any(|&level| !(0..=def).contains(&level))
        || repetitions.iter().any(|&level| !(0..=rep).contains(&level))
    {
        return Err(FileError::new(
            FileErrorKind::Corrupt,
            "Parquet level exceeds the column schema",
        ));
    }
    Ok(ParquetLeafColumn {
        values,
        definitions,
        repetitions,
    })
}

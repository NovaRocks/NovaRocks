// SPDX-License-Identifier: Apache-2.0

//! Some logical types cannot be represented by the Arrow interpretation of a
//! Parquet file (e.g. a year-2500 INT96). Deliver the original leaf streams
//! together, before narrowing, with one record budget per row group.
mod footer;
mod input;
mod pruning;
use super::*;
pub use footer::{ParquetLeafFooter, ParquetLeafOptions};
use std::ops::Range;

fn corrupt(message: &'static str) -> FileError {
    FileError::new(FileErrorKind::Corrupt, message)
}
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
    groups: VecDeque<Group>,
    max_page_read_size: u64,
    columns: Vec<ColumnReader>,
    plan: Option<input::Plan>,
    batch_rows: usize,
}

struct Group {
    ordinal: usize,
    first: u64,
    rows: usize,
    partial: bool,
    cursor: usize,
    kept: VecDeque<Range<usize>>,
}

impl ParquetLeafFooter {
    pub fn metadata(&self) -> &Arc<ParquetMetaData> {
        self.inner.metadata()
    }

    /// The caller binds both projected and filtering leaves against this
    /// footer. Predicates prune row groups and pages, never individual rows.
    pub async fn open_leaves(
        self,
        leaves: Vec<usize>,
        predicates: Arc<[ParquetLeafPredicate]>,
    ) -> FileResult<ParquetLeafReader> {
        let ParquetFooterRead {
            mut request,
            open,
            footer,
        } = self.inner;
        request.predicates = predicates;
        let metadata = footer.metadata();
        let schema = metadata.file_metadata().schema_descr();
        if leaves.iter().any(|&leaf| leaf >= schema.num_columns()) {
            return Err(FileError::invalid("Unknown Parquet leaf"));
        }
        request.context.check_active()?;
        let mut groups = Vec::new();
        for group in select_row_groups(
            metadata,
            request.range,
            request.row_groups.as_deref(),
            &request.predicates,
        )? {
            if pruning::possible(&open, &request, self.options, metadata, group.ordinal).await? {
                groups.push(group);
            }
        }
        open.metrics
            .record_row_group_selection(metadata.num_row_groups(), groups.len());
        let judge = request.options.enable_parquet_reader_page_index
            && groups.iter().any(|g| !g.page_predicates.is_empty());
        let mut metadata = metadata.clone();
        let mut pages = PageRows::default();
        if judge {
            if let Some(wanted) = PageIndexLeaves::wanted(
                &metadata,
                &groups,
                &request.predicates,
                leaves.iter().copied(),
            ) {
                metadata = IndexedFooter::load(
                    &footer,
                    &open.chunk_reader,
                    &wanted,
                    &request.context,
                    open.policy,
                )
                .await?
                .metadata_for(&wanted)?
                .metadata()
                .clone();
            }
            pages = page_rows(&metadata, &groups, &request.predicates, &leaves)?;
            open.metrics.record_page_index(
                pages.fallback,
                pages.rows_considered,
                pages.rows_pruned,
            );
        }
        let first = row_group_first_rows(&metadata)?;
        let mut selected = VecDeque::new();
        for group in groups {
            let ordinal = group.ordinal;
            let rows = row_count(&metadata, ordinal)?;
            let ranges = pages.kept.remove(&ordinal);
            let partial = ranges.is_some();
            let kept = ranges
                .map(VecDeque::from)
                .unwrap_or_else(|| std::iter::once(0..rows).collect());
            if !kept.is_empty() {
                selected.push_back(Group {
                    ordinal,
                    first: first[ordinal],
                    rows,
                    partial,
                    cursor: 0,
                    kept,
                });
            }
        }
        let ordinals = selected.iter().map(|g| g.ordinal).collect::<Vec<_>>();
        let batch_rows =
            representation::leaf_batch_rows(&metadata, &ordinals, &leaves, request.sizing);
        Ok(ParquetLeafReader {
            open,
            metadata,
            options: request.options,
            context: request.context,
            leaves,
            groups: selected,
            columns: Vec::new(),
            plan: None,
            batch_rows,
            max_page_read_size: self.options.max_page_read_size,
        })
    }
}

impl ParquetLeafReader {
    pub fn metadata_bytes(&self) -> u64 {
        self.metadata.memory_size() as u64
    }

    pub fn metrics_snapshot(&self) -> FileMetricsSnapshot {
        self.open.metrics.snapshot()
    }

    pub fn reader_batch_rows(&self) -> usize {
        self.batch_rows
    }

    pub async fn next_batch(&mut self) -> FileResult<Option<ParquetLeafBatch>> {
        self.context.cooperate().await?;
        if self.groups.is_empty() {
            return Ok(None);
        }
        let began = Instant::now();
        if self.columns.is_empty() && !self.leaves.is_empty() {
            self.load_group().await?;
        }
        let group = &mut self.groups[0];
        let range = &mut group.kept[0];
        let first_row = group.first + range.start as u64;
        let rows = self.batch_rows.min(range.len());
        let mut columns = Vec::with_capacity(self.columns.len());
        let schema = self.metadata.file_metadata().schema_descr();
        for (&leaf, reader) in self.leaves.iter().zip(&mut self.columns) {
            self.context.check_active()?;
            let field = schema.column(leaf);
            columns.push(read_column(
                reader,
                range.start - group.cursor,
                rows,
                field.max_def_level(),
                field.max_rep_level(),
            )?);
        }
        range.start += rows;
        group.cursor = range.start;
        if range.start == range.end {
            group.kept.pop_front();
        }
        if group.kept.is_empty() {
            self.groups.pop_front();
            self.columns.clear();
            self.plan = None;
        }
        self.open
            .metrics
            .record_decode(rows, began.elapsed().as_nanos());
        self.open.metrics.record_delivery();
        Ok(Some(ParquetLeafBatch {
            first_row,
            rows,
            columns,
        }))
    }
}

fn read_column(
    reader: &mut ColumnReader,
    skip: usize,
    rows: usize,
    def: i16,
    rep: i16,
) -> FileResult<ParquetLeafColumn> {
    let mut definitions = Vec::new();
    let mut repetitions = Vec::new();
    macro_rules! read {
        ($reader:expr, $variant:ident) => {{
            if skip != 0
                && $reader
                    .skip_records(skip)
                    .map_err(|e| parquet_error("skip Parquet records", e))?
                    != skip
            {
                return Err(corrupt("Parquet leaf ended in a skipped interval"));
            }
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

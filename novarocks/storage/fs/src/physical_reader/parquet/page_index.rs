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

//! Loading the page indexes of the leaves a read names, and turning them into
//! the rows worth decoding.

use std::collections::{BTreeSet, HashMap};
use std::ops::Range;
use std::sync::Arc;

use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::file::metadata::{
    ColumnChunkMask, PageIndexPolicy, ParquetMetaData, ParquetMetaDataPushDecoder,
    ParquetMetaDataReader,
};
use parquet::file::page_index::offset_index::PageLocation;

use super::leaf_facts::LeafTranslation;
use super::{SelectedRowGroup, decode_metadata, parquet_error, row_count};
use crate::physical_reader::chunk_reader::BoundChunkReader;
use crate::{
    FileError, FileErrorKind, FileReadContext, FileResult, ParquetInterpretationPolicy,
    ParquetLeafPredicate,
};

/// The leaves whose indexes one load asks for, over every row group.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct PageIndexLeaves {
    /// Leaves whose pages are judged.
    column_index: BTreeSet<usize>,
    /// Leaves whose pages are judged or read.
    offset_index: BTreeSet<usize>,
}

impl PageIndexLeaves {
    /// The indexes `predicates` and the projected leaves need, or `None` when
    /// no selected group has a predicate whose pages the file indexes.
    pub(super) fn wanted(
        metadata: &ParquetMetaData,
        groups: &[SelectedRowGroup],
        predicates: &[ParquetLeafPredicate],
        projected_leaves: impl IntoIterator<Item = usize>,
    ) -> Option<Self> {
        let registered = groups.iter().any(|group| {
            group.page_predicates.iter().any(|&index| {
                let column = metadata
                    .row_group(group.ordinal)
                    .column(predicates[index].leaf());
                column.column_index_range().is_some() && column.offset_index_range().is_some()
            })
        });
        registered.then(|| {
            // Every predicate leaf, not only those this open judges: the loaded
            // copy is shared by later opens that judge other row groups.
            let column_index = predicates
                .iter()
                .map(ParquetLeafPredicate::leaf)
                .collect::<BTreeSet<_>>();
            let offset_index = projected_leaves
                .into_iter()
                .chain(column_index.iter().copied())
                .collect();
            Self {
                column_index,
                offset_index,
            }
        })
    }

    fn covers(&self, wanted: &Self) -> bool {
        self.column_index.is_superset(&wanted.column_index)
            && self.offset_index.is_superset(&wanted.offset_index)
    }

    fn masks(&self) -> (ColumnChunkMask, ColumnChunkMask) {
        (
            ColumnChunkMask::columns(self.column_index.iter().copied()),
            ColumnChunkMask::columns(self.offset_index.iter().copied()),
        )
    }
}

/// A footer with the page indexes that were asked for. The leaves are kept so
/// that an index the file lacks is told apart from one nobody requested.
#[derive(Debug)]
pub(super) struct IndexedFooter {
    metadata: ArrowReaderMetadata,
    leaves: PageIndexLeaves,
}

impl IndexedFooter {
    pub(super) fn metadata_for(&self, wanted: &PageIndexLeaves) -> FileResult<ArrowReaderMetadata> {
        if !self.leaves.covers(wanted) {
            return Err(FileError::new(
                FileErrorKind::Internal,
                "Parquet page indexes were loaded for other leaves than this read needs",
            ));
        }
        Ok(self.metadata.clone())
    }

    pub(super) fn load_blocking(
        footer: &ArrowReaderMetadata,
        chunk_reader: &BoundChunkReader,
        leaves: &PageIndexLeaves,
        policy: ParquetInterpretationPolicy,
    ) -> FileResult<Self> {
        let (column_index, offset_index) = leaves.masks();
        let mut reader =
            ParquetMetaDataReader::new_with_metadata(footer.metadata().as_ref().clone())
                .with_page_index_policy(PageIndexPolicy::Optional)
                .with_column_index_mask(column_index)
                .with_offset_index_mask(offset_index);
        reader
            .read_page_indexes(&chunk_reader.without_cache())
            .map_err(|error| parquet_error("load Parquet page indexes", error))?;
        let metadata = reader
            .finish()
            .map_err(|error| parquet_error("finish Parquet page indexes", error))?;
        Self::bind(metadata, leaves, policy)
    }

    /// Awaited [`Self::load_blocking`]: the same single page-index range.
    pub(super) async fn load(
        footer: &ArrowReaderMetadata,
        chunk_reader: &BoundChunkReader,
        leaves: &PageIndexLeaves,
        context: &FileReadContext,
        policy: ParquetInterpretationPolicy,
    ) -> FileResult<Self> {
        let (column_index, offset_index) = leaves.masks();
        let mut decoder = ParquetMetaDataPushDecoder::try_new_with_metadata(
            chunk_reader.file_size(),
            footer.metadata().as_ref().clone(),
        )
        .map_err(|error| parquet_error("load Parquet page indexes", error))?
        .with_page_index_policy(PageIndexPolicy::Optional)
        .with_column_index_mask(column_index)
        .with_offset_index_mask(offset_index);
        let metadata = decode_metadata(
            &mut decoder,
            &chunk_reader.without_cache(),
            context,
            "load Parquet page indexes",
        )
        .await?;
        Self::bind(metadata, leaves, policy)
    }

    fn bind(
        metadata: ParquetMetaData,
        leaves: &PageIndexLeaves,
        policy: ParquetInterpretationPolicy,
    ) -> FileResult<Self> {
        let metadata = ArrowReaderMetadata::try_new(
            Arc::new(metadata),
            policy
                .arrow_options()
                .with_page_index_policy(PageIndexPolicy::Optional),
        )
        .map_err(|error| parquet_error("bind Parquet page indexes", error))?;
        Ok(Self {
            metadata,
            leaves: leaves.clone(),
        })
    }
}

/// The rows of each selected group that its page indexes cannot rule out.
#[derive(Debug, Default)]
pub(super) struct PageRows {
    /// Rows kept, by row-group ordinal. A group that is absent keeps them all;
    /// an empty list keeps none.
    pub(super) kept: HashMap<usize, Vec<Range<usize>>>,
    /// Some page or column was kept only for lack of evidence.
    pub(super) fallback: bool,
    pub(super) rows_considered: u64,
    pub(super) rows_pruned: u64,
}

/// Judge the pages of every column still worth it, each column on its own, and
/// keep the rows all of them admit. A column without a complete index narrows
/// nothing and leaves the others to do so.
pub(super) fn page_rows(
    metadata: &ParquetMetaData,
    groups: &[SelectedRowGroup],
    predicates: &[ParquetLeafPredicate],
    projected_leaves: &[usize],
) -> FileResult<PageRows> {
    let translations = predicates
        .iter()
        .map(|predicate| LeafTranslation::new(metadata, predicate))
        .collect::<FileResult<Vec<_>>>()?;
    let indexes = metadata.page_index();
    let mut result = PageRows::default();
    for group in groups {
        let rows = row_count(metadata, group.ordinal)?;
        let mut checked = BTreeSet::new();
        let mut kept = std::iter::once(0..rows).collect::<Vec<_>>();
        if !group.page_predicates.is_empty() {
            result.rows_considered += rows as u64;
        }
        for &index in &group.page_predicates {
            let predicate = &predicates[index];
            let leaf = predicate.leaf();
            let Some((columns, offsets)) = indexes.and_then(|indexes| {
                indexes
                    .column_index(group.ordinal, leaf)
                    .zip(indexes.offset_index(group.ordinal, leaf))
            }) else {
                result.fallback = true;
                continue;
            };
            let locations = offsets.page_locations();
            let starts = page_starts(locations, rows, group.ordinal, leaf)?;
            checked.insert(leaf);
            if usize::try_from(columns.num_pages()) != Ok(starts.len()) {
                return Err(corrupt_index(
                    group.ordinal,
                    leaf,
                    "its column and offset indexes list different pages",
                ));
            }
            let mut admitted = Vec::<Range<usize>>::new();
            for (page, &start) in starts.iter().enumerate() {
                let facts = translations[index].page(columns, page)?;
                result.fallback |= !facts.has_both_bounds();
                if !facts.judge(predicate)?.overlaps {
                    continue;
                }
                let end = starts.get(page + 1).copied().unwrap_or(rows);
                match admitted.last_mut() {
                    Some(previous) if previous.end == start => previous.end = end,
                    _ => admitted.push(start..end),
                }
            }
            kept = intersect_ranges(&kept, &admitted);
            if kept.is_empty() {
                break;
            }
        }
        let kept_rows = kept.iter().map(ExactSizeIterator::len).sum::<usize>();
        result.rows_pruned += (rows - kept_rows) as u64;
        // The decoder skips by page starts in every projected column, so an
        // index it would follow must be sound even when no predicate read it.
        if !kept.is_empty()
            && let Some(indexes) = indexes
        {
            for &leaf in projected_leaves {
                if !checked.contains(&leaf)
                    && let Some(offsets) = indexes.offset_index(group.ordinal, leaf)
                {
                    page_starts(offsets.page_locations(), rows, group.ordinal, leaf)?;
                }
            }
        }
        if kept_rows != rows {
            result.kept.insert(group.ordinal, kept);
        }
    }
    Ok(result)
}

/// The first row of each page of a nonempty column chunk, in order.
fn page_starts(
    locations: &[PageLocation],
    rows: usize,
    row_group: usize,
    leaf: usize,
) -> FileResult<Vec<usize>> {
    let starts = locations
        .iter()
        .map(|location| usize::try_from(location.first_row_index))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| corrupt_index(row_group, leaf, "a page starts at a negative row"))?;
    if starts.first() != Some(&0) {
        return Err(corrupt_index(
            row_group,
            leaf,
            "its first page does not start at row zero",
        ));
    }
    if starts.windows(2).any(|pair| pair[1] <= pair[0]) {
        return Err(corrupt_index(
            row_group,
            leaf,
            "its pages do not start at increasing rows",
        ));
    }
    if starts.last().is_some_and(|&last| last >= rows) {
        return Err(corrupt_index(
            row_group,
            leaf,
            "its last page starts past the end of the row group",
        ));
    }
    Ok(starts)
}

fn corrupt_index(row_group: usize, leaf: usize, reason: &str) -> FileError {
    FileError::new(
        FileErrorKind::Corrupt,
        format!("Parquet page index of row group {row_group}, leaf {leaf} is invalid: {reason}"),
    )
}

fn intersect_ranges(left: &[Range<usize>], right: &[Range<usize>]) -> Vec<Range<usize>> {
    let mut result = Vec::new();
    let (mut left_index, mut right_index) = (0, 0);
    while left_index < left.len() && right_index < right.len() {
        let start = left[left_index].start.max(right[right_index].start);
        let end = left[left_index].end.min(right[right_index].end);
        if start < end {
            result.push(start..end);
        }
        if left[left_index].end <= right[right_index].end {
            left_index += 1;
        } else {
            right_index += 1;
        }
    }
    result
}

/// White-box: an index cell that the footer registers but the loaded provider
/// lacks, and which cells a load decodes, are not visible through a reader.
#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Int32Array, RecordBatch};
    use novarocks_connector_types::{Bound, ConnectorValueType};
    use novarocks_connector_types::{ConnectorValue, Domain, Range as ValueRange, ValueSet};
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::page_index::PageIndexBuilder;
    use parquet::file::properties::WriterProperties;

    /// `leaves` equal INT32 columns with one row per page, one group per slice.
    fn file(leaves: usize, groups: &[&[i32]]) -> bytes::Bytes {
        let batches = groups.iter().map(|group| {
            RecordBatch::try_from_iter((0..leaves).map(|leaf| {
                let values: ArrayRef = Arc::new(Int32Array::from(group.to_vec()));
                (format!("c{leaf}"), values)
            }))
            .unwrap()
        });
        let batches = batches.collect::<Vec<_>>();
        let properties = WriterProperties::builder()
            .set_data_page_row_count_limit(1)
            .set_write_batch_size(1)
            .build();
        let mut bytes = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut bytes, batches[0].schema(), Some(properties)).unwrap();
        for batch in &batches {
            writer.write(batch).unwrap();
            writer.flush().unwrap();
        }
        writer.close().unwrap();
        bytes.into()
    }

    fn between(leaf: usize, low: i32, high: i32) -> ParquetLeafPredicate {
        let end = |value| Bound::Inclusive(ConnectorValue::Integer(value));
        let range = ValueRange::try_new(ConnectorValueType::Integer, end(low), end(high)).unwrap();
        let values = ValueSet::of_ranges(ConnectorValueType::Integer, vec![range]).unwrap();
        ParquetLeafPredicate::new(leaf, Domain::new(values, false))
    }

    fn parse(
        file: &bytes::Bytes,
        column_index: ColumnChunkMask,
        offset_index: ColumnChunkMask,
    ) -> ParquetMetaData {
        ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Optional)
            .with_column_index_mask(column_index)
            .with_offset_index_mask(offset_index)
            .parse_and_finish(file)
            .unwrap()
    }

    fn selected(
        metadata: &ParquetMetaData,
        predicate: &ParquetLeafPredicate,
    ) -> Vec<SelectedRowGroup> {
        super::super::select_row_groups(
            metadata,
            crate::FileReadRange::WholeFile,
            None,
            std::slice::from_ref(predicate),
        )
        .unwrap()
    }

    #[test]
    fn an_absent_cell_keeps_its_own_group_whole() {
        let file = file(1, &[&[0, 1], &[2, 3]]);
        let metadata = parse(&file, ColumnChunkMask::all(), ColumnChunkMask::all());
        let predicate = between(0, 1, 2);
        let groups = selected(&metadata, &predicate);
        assert_eq!(groups.len(), 2);
        let complete = metadata.page_index().unwrap().clone();
        for (column_index, offset_index) in [(true, false), (false, true), (false, false)] {
            let mut partial = PageIndexBuilder::new(2, 1);
            for group in 0..2 {
                if group == 0 || column_index {
                    partial
                        .try_put_column_index(
                            complete.column_index(group, 0).unwrap().clone(),
                            group,
                            0,
                        )
                        .unwrap();
                }
                if group == 0 || offset_index {
                    partial
                        .try_put_offset_index(
                            complete.offset_index(group, 0).unwrap().clone(),
                            group,
                            0,
                        )
                        .unwrap();
                }
            }
            let metadata = metadata
                .clone()
                .into_builder()
                .set_page_index(Some(Arc::new(partial.build())))
                .build();
            let rows =
                page_rows(&metadata, &groups, std::slice::from_ref(&predicate), &[0]).unwrap();
            assert!(rows.fallback);
            assert_eq!(rows.kept[&0], std::iter::once(1..2).collect::<Vec<_>>());
            assert!(!rows.kept.contains_key(&1), "the second group stays whole");
            assert_eq!((rows.rows_considered, rows.rows_pruned), (4, 1));
        }
    }

    #[test]
    fn a_load_decodes_only_the_leaves_it_names() {
        let file = file(6, &[&[0, 1], &[2, 3]]);
        let footer = parse(&file, ColumnChunkMask::none(), ColumnChunkMask::none());
        let predicates = [between(4, 1, 2)];
        let groups = selected(&footer, &predicates[0]);
        let wanted = PageIndexLeaves::wanted(&footer, &groups, &predicates, [1]).unwrap();
        let (column_index, offset_index) = wanted.masks();
        let metadata = parse(&file, column_index, offset_index);
        let indexes = metadata.page_index().unwrap();
        for group in 0..2 {
            for leaf in 0..6 {
                let present = (
                    indexes.column_index(group, leaf).is_some(),
                    indexes.offset_index(group, leaf).is_some(),
                );
                assert_eq!(present, (leaf == 4, leaf == 4 || leaf == 1), "leaf {leaf}");
            }
        }

        // A cell nobody asked for must not pass for one the file lacks.
        let indexed =
            IndexedFooter::bind(metadata, &wanted, ParquetInterpretationPolicy::UseArrowHint)
                .unwrap();
        assert!(indexed.metadata_for(&wanted).is_ok());
        for (predicate, projected) in [(4, 2), (3, 1)] {
            let other = [between(predicate, 1, 2)];
            let other = PageIndexLeaves::wanted(&footer, &groups, &other, [projected]).unwrap();
            assert_eq!(
                indexed.metadata_for(&other).unwrap_err().kind(),
                FileErrorKind::Internal
            );
        }
    }

    #[test]
    fn the_first_page_starts_at_row_zero() {
        let starts = |rows: &[i64]| {
            let locations = rows
                .iter()
                .map(|&first_row_index| PageLocation {
                    offset: 0,
                    compressed_page_size: 0,
                    first_row_index,
                })
                .collect::<Vec<_>>();
            page_starts(&locations, 4, 0, 0).map_err(|error| error.kind())
        };
        assert_eq!(starts(&[0, 2]), Ok(vec![0, 2]));
        assert_eq!(starts(&[1, 2]), Err(FileErrorKind::Corrupt));
        assert_eq!(starts(&[-1, 2]), Err(FileErrorKind::Corrupt));
    }
}

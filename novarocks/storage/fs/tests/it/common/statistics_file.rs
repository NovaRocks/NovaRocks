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

//! Real Parquet files whose footer and page indexes are rewritten to state
//! chosen facts about unchanged data pages.

use std::io::Write;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int32Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::page_index::PageIndexBuilder;
use parquet::file::metadata::{
    OffsetIndexBuilder, PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader,
    ParquetMetaDataWriter, RowGroupMetaData,
};
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use parquet::file::properties::{WriterProperties, WriterPropertiesBuilder};
use parquet::file::statistics::Statistics;
use parquet::file::writer::TrackedWrite;
use parquet::schema::types::ColumnPath;

use super::Fixture;
use super::receipts::RangeReceipts;

/// Which order the footer declares for its columns' statistics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeclaredOrders {
    ByType,
    /// No declaration at all, as older writers leave it.
    Missing,
    /// One leaf declares an order this reader does not know.
    UnknownFor(usize),
}

/// The facts of a file that may be edited, by row group and leaf.
pub struct FileFacts {
    pub row_groups: Vec<RowGroupMetaData>,
    pub column_index: Vec<Vec<Option<ColumnIndexMetaData>>>,
    pub offset_index: Vec<Vec<Option<OffsetIndexMetaData>>>,
}

impl FileFacts {
    pub fn set_statistics(&mut self, group: usize, leaf: usize, statistics: Statistics) {
        let mut columns = self.row_groups[group].columns().to_vec();
        columns[leaf] = columns[leaf]
            .clone()
            .into_builder()
            .set_statistics(statistics)
            .build()
            .expect("column chunk");
        self.row_groups[group] = self.row_groups[group]
            .clone()
            .into_builder()
            .set_column_metadata(columns)
            .build()
            .expect("row group");
    }

    /// Replace where the index says each page of one column chunk starts.
    pub fn set_page_starts(&mut self, group: usize, leaf: usize, starts: &[i64]) {
        let mut builder = OffsetIndexBuilder::new();
        let pages = self.offset_index[group][leaf]
            .as_ref()
            .expect("offset index")
            .page_locations();
        // The builder derives each start from the previous one and its length.
        assert!(starts.first().is_none_or(|&first| first == 0));
        for (page, &start) in starts.iter().enumerate() {
            let next = starts.get(page + 1).copied().unwrap_or(start);
            builder.append_row_count(next - start);
            builder.append_offset_and_size(pages[page].offset, pages[page].compressed_page_size);
        }
        self.offset_index[group][leaf] = Some(builder.build());
    }
}

pub fn read_facts(file: &Bytes) -> ParquetMetaData {
    ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Optional)
        .parse_and_finish(file)
        .expect("fixture footer")
}

/// Rewrite the facts of `file` in place of its own, and prove that they read
/// back as declared.
pub fn restate(file: &Bytes, orders: DeclaredOrders, edit: impl FnOnce(&mut FileFacts)) -> Bytes {
    let metadata = read_facts(file);
    let leaves = metadata.file_metadata().schema_descr().num_columns();
    let groups = metadata.num_row_groups();
    let indexes = metadata.page_index().cloned();
    let mut facts = FileFacts {
        row_groups: metadata.row_groups().to_vec(),
        column_index: (0..groups)
            .map(|group| {
                (0..leaves)
                    .map(|leaf| indexes.as_ref()?.column_index(group, leaf).cloned())
                    .collect()
            })
            .collect(),
        offset_index: (0..groups)
            .map(|group| {
                (0..leaves)
                    .map(|leaf| indexes.as_ref()?.offset_index(group, leaf).cloned())
                    .collect()
            })
            .collect(),
    };
    edit(&mut facts);
    let mut indexes = PageIndexBuilder::new(groups, leaves);
    for group in 0..groups {
        for leaf in 0..leaves {
            if let Some(index) = facts.column_index[group][leaf].take() {
                indexes
                    .try_put_column_index(index, group, leaf)
                    .expect("index cell");
            }
            if let Some(index) = facts.offset_index[group][leaf].take() {
                indexes
                    .try_put_offset_index(index, group, leaf)
                    .expect("index cell");
            }
        }
    }
    let metadata = metadata
        .into_builder()
        .set_row_groups(facts.row_groups)
        .set_page_index(Some(Arc::new(indexes.build())))
        .build();
    // The new indexes and footer follow the old file; every offset it already
    // had still holds.
    let mut bytes = Vec::new();
    let mut tracked = TrackedWrite::new(&mut bytes);
    tracked.write_all(file).expect("copy data pages");
    // A removed index must not leave its old location registered.
    ParquetMetaDataWriter::new_with_tracked(tracked, &metadata)
        .with_preserve_page_index_locations(false)
        .finish()
        .expect("restated footer");
    declare_orders(&mut bytes, leaves, orders);
    Bytes::from(bytes)
}

fn declare_orders(bytes: &mut Vec<u8>, leaves: usize, orders: DeclaredOrders) {
    use parquet::basic::ColumnOrder;

    // The writer always declares the type-defined order, as the footer's last
    // Thrift field: a list of one three-byte union per leaf, then the stop.
    assert!(leaves < 15, "a longer list has another header");
    let end = bytes.len() - 8;
    let start = end - (2 + 3 * leaves + 1);
    let mut declared = vec![0x19, (leaves as u8) << 4 | 0x0c];
    declared.extend([0x1c, 0, 0].repeat(leaves));
    declared.push(0);
    assert_eq!(&bytes[start..end], declared, "encoded column orders");
    match orders {
        DeclaredOrders::ByType => {}
        DeclaredOrders::Missing => {
            let length = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap());
            let length = length - (2 + 3 * leaves as u32);
            bytes.drain(start..end - 1);
            let end = bytes.len() - 8;
            bytes[end..end + 4].copy_from_slice(&length.to_le_bytes());
        }
        DeclaredOrders::UnknownFor(leaf) => bytes[start + 2 + 3 * leaf] = 0x4c,
    }
    let metadata = read_facts(&Bytes::copy_from_slice(bytes));
    for leaf in 0..leaves {
        let order = metadata.file_metadata().column_order(leaf);
        match orders {
            DeclaredOrders::Missing => assert_eq!(order, ColumnOrder::UNDEFINED),
            DeclaredOrders::UnknownFor(unknown) if unknown == leaf => {
                assert_eq!(order, ColumnOrder::UNKNOWN);
            }
            _ => assert!(matches!(order, ColumnOrder::TYPE_DEFINED_ORDER(_))),
        }
    }
}

/// Make one column index state no NULL count for any of its pages.
pub fn without_page_null_counts(file: &Bytes, group: usize, leaf: usize) -> Bytes {
    let metadata = read_facts(file);
    let range = metadata
        .row_group(group)
        .column(leaf)
        .column_index_range()
        .expect("column index");
    let pages = metadata
        .page_index()
        .and_then(|indexes| indexes.column_index(group, leaf))
        .expect("column index")
        .num_pages() as usize;
    let mut bytes = file.to_vec();
    // The counts are the last field: header, list header, one small varint per
    // page, stop. Stopping at the header leaves the field out.
    let header = range.end as usize - (pages + 3);
    assert_eq!(bytes[header], 0x19);
    assert_eq!(bytes[header + 1], (pages as u8) << 4 | 0x06);
    bytes[header] = 0;
    let file = Bytes::from(bytes);
    let metadata = read_facts(&file);
    let index = metadata
        .page_index()
        .and_then(|indexes| indexes.column_index(group, leaf))
        .expect("column index");
    assert!((0..pages).all(|page| index.null_count(page).is_none()));
    file
}

pub struct IntColumn<'a> {
    pub name: &'a str,
    pub nullable: bool,
    pub page_rows: usize,
}

pub fn column(name: &str, page_rows: usize) -> IntColumn<'_> {
    IntColumn {
        name,
        nullable: true,
        page_rows,
    }
}

/// Write INT32 columns, one row group per element of `groups`, each column with
/// its own page length.
pub fn int_file(columns: &[IntColumn<'_>], groups: &[Vec<Vec<Option<i32>>>]) -> Bytes {
    let schema = Arc::new(Schema::new(
        columns
            .iter()
            .map(|column| Field::new(column.name, DataType::Int32, column.nullable))
            .collect::<Vec<_>>(),
    ));
    let properties = columns.iter().fold(properties(), |properties, column| {
        properties
            .set_column_data_page_row_count_limit(ColumnPath::from(column.name), column.page_rows)
    });
    let groups = groups
        .iter()
        .map(|group| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                group
                    .iter()
                    .map(|values| Arc::new(Int32Array::from(values.clone())) as ArrayRef)
                    .collect(),
            )
            .expect("fixture row group")
        })
        .collect::<Vec<_>>();
    write_groups(&groups, properties.build())
}

/// Uncompressed plain pages cut exactly at the row limits.
pub fn properties() -> WriterPropertiesBuilder {
    WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_write_batch_size(1)
}

pub fn write_groups(groups: &[RecordBatch], properties: WriterProperties) -> Bytes {
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, groups[0].schema(), Some(properties))
        .expect("Parquet writer");
    for group in groups {
        writer.write(group).expect("write row group");
        writer.flush().expect("flush row group");
    }
    writer.close().expect("close Parquet");
    Bytes::from(bytes)
}

pub fn values(values: &[i32]) -> Vec<Option<i32>> {
    values.iter().copied().map(Some).collect()
}

/// A stored file whose reads are recorded.
pub fn stored(bytes: &Bytes) -> (Fixture, RangeReceipts) {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("statistics.parquet");
    std::fs::write(&path, bytes).expect("store fixture");
    let mut fixture = Fixture::from_path(directory, path);
    let receipts = RangeReceipts::default();
    let access = receipts.record_into(fixture.file.access());
    fixture.file = access
        .bind(0, fixture.file.identity().clone())
        .expect("bind recorded fixture");
    (fixture, receipts)
}

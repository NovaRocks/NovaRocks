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

//! Which row groups and pages a static leaf condition leaves to read.
//!
//! Every expectation is worked out by hand from the rows a file holds and the
//! statistics it publishes. The condition only narrows what is read, so a kept
//! group or page may still hold rows that do not satisfy it.

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanArray, Date32Array, Float32Array, Float64Array, Int32Array, Int64Array,
    StringArray, Time64MicrosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use novarocks_connector_types::{Bound, ConnectorValue, ConnectorValueType, Domain};
use novarocks_fs::{
    AsyncFileBatchReader, FileBatch, FileErrorKind, FileFormat, FileMetricsSnapshot,
    FileProjection, FileReadRange, FileReadRequest, FileResult, ParquetInterpretationPolicy,
    ParquetLeafPredicate, ParquetMetadataInspection, inspect_parquet_metadata, open_file_reader,
    open_file_reader_async,
};
use parquet::data_type::ByteArray;
use parquet::file::metadata::ColumnIndexBuilder;
use parquet::file::statistics::Statistics;

use crate::common::statistics_file::{
    DeclaredOrders, IntColumn, column, int_file, properties, read_facts, restate, stored, values,
    without_page_null_counts, write_groups,
};
use crate::common::{Fixture, between, collect, segments};

const PARQUET: FileFormat = FileFormat::Parquet(ParquetInterpretationPolicy::UseArrowHint);

struct Read {
    positions: Vec<u64>,
    batches: Vec<FileBatch>,
    metrics: FileMetricsSnapshot,
}

fn request(
    fixture: &Fixture,
    predicates: &[ParquetLeafPredicate],
    page_index: bool,
) -> FileReadRequest {
    let mut request = fixture.request(PARQUET, FileProjection::All, 1024, 1 << 20);
    request.predicates = predicates.into();
    request.options.enable_parquet_reader_page_index = page_index;
    request
}

/// Read through the blocking and the awaited entry, which must agree.
fn read_request(fixture: &Fixture, request: FileReadRequest) -> FileResult<Read> {
    let awaited = fixture.io.handle().block_on(async {
        let mut reader = open_file_reader_async(request.clone(), None).await?;
        let mut batches = Vec::new();
        while let Some(batch) = reader.next_batch().await? {
            batches.push(batch);
        }
        Ok::<_, novarocks_fs::FileError>((positions(&batches), reader.metrics_snapshot()))
    });
    let mut reader = match open_file_reader(request) {
        Ok(reader) => reader,
        Err(error) => {
            assert_eq!(awaited.err().map(|error| error.kind()), Some(error.kind()));
            return Err(error);
        }
    };
    let batches = collect(reader.as_mut())?;
    let read = Read {
        positions: positions(&batches),
        batches,
        metrics: reader.metrics_snapshot(),
    };
    let (awaited, metrics) = awaited?;
    assert_eq!(awaited, read.positions);
    assert_eq!(page_counts(&metrics), page_counts(&read.metrics));
    assert_eq!(metrics.row_groups_pruned, read.metrics.row_groups_pruned);
    Ok(read)
}

fn read(fixture: &Fixture, predicates: &[ParquetLeafPredicate], page_index: bool) -> Read {
    read_request(fixture, request(fixture, predicates, page_index)).expect("read fixture")
}

fn positions(batches: &[FileBatch]) -> Vec<u64> {
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .physical_row_positions
                .as_ref()
                .expect("positions")
                .values()
                .to_vec()
        })
        .collect()
}

/// Attempts, fallbacks, rows considered and rows pruned by page indexes.
fn page_counts(metrics: &FileMetricsSnapshot) -> (u64, u64, u64, u64) {
    (
        metrics.page_index_attempts,
        metrics.page_index_fallbacks,
        metrics.page_index_rows_considered,
        metrics.page_index_rows_pruned,
    )
}

fn int_values(read: &Read, column: usize) -> Vec<Option<i32>> {
    read.batches
        .iter()
        .flat_map(|batch| {
            batch
                .batch
                .column(column)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("INT32 column")
                .iter()
                .collect::<Vec<_>>()
        })
        .collect()
}

fn int(value: i32) -> ConnectorValue {
    ConnectorValue::Integer(value)
}

fn at_least(leaf: usize, value: ConnectorValue) -> ParquetLeafPredicate {
    between(leaf, Some(value), None)
}

fn equal(leaf: usize, value: i32) -> ParquetLeafPredicate {
    between(leaf, Some(int(value)), Some(int(value)))
}

fn only_null(leaf: usize) -> ParquetLeafPredicate {
    ParquetLeafPredicate::new(leaf, Domain::only_null(ConnectorValueType::Integer))
}

/// `[1, 3] OR [25, 28]`, and NULL when asked for.
fn days(null_allowed: bool) -> ParquetLeafPredicate {
    let closed = |low, high| (Bound::Inclusive(int(low)), Bound::Inclusive(int(high)));
    segments(0, [closed(1, 3), closed(25, 28)], null_allowed)
}

fn day_groups() -> Vec<Vec<Vec<Option<i32>>>> {
    vec![
        vec![values(&[10, 15, 20])],
        vec![values(&[1, 3, 4])],
        vec![vec![None; 3]],
        vec![values(&[24, 25, 28])],
    ]
}

#[test]
fn row_groups_survive_only_when_a_segment_or_null_can_match() {
    let file = int_file(&[column("d_dom", 3)], &day_groups());
    let (fixture, _) = stored(&file);

    let kept = read(&fixture, &[days(false)], false);
    assert_eq!(kept.positions, [3, 4, 5, 9, 10, 11]);
    assert_eq!(kept.metrics.row_groups_pruned, 2);
    let with_null = read(&fixture, &[days(true)], false);
    assert_eq!(with_null.positions, [3, 4, 5, 6, 7, 8, 9, 10, 11]);
    assert_eq!(with_null.metrics.row_groups_pruned, 1);

    // The groups a caller plans with are the groups a reader then opens.
    let inspection = inspect(&fixture);
    let candidates = |predicate| {
        inspection
            .candidate_row_groups(FileReadRange::WholeFile, &[predicate])
            .expect("candidates")
    };
    assert_eq!(candidates(days(false)), [1, 3]);
    assert_eq!(candidates(days(true)), [1, 2, 3]);
}

#[test]
fn an_unknown_null_count_keeps_only_groups_that_can_hold_null() {
    for nullable in [true, false] {
        let columns = [IntColumn {
            name: "v",
            nullable,
            page_rows: 3,
        }];
        let file = int_file(&columns, &[vec![values(&[10, 15, 20])]]);
        let file = restate(&file, DeclaredOrders::ByType, |facts| {
            facts.set_statistics(
                0,
                0,
                Statistics::int32(Some(10), Some(20), None, None, false),
            );
        });
        let (fixture, _) = stored(&file);
        let kept = read(&fixture, &[only_null(0)], false).positions;
        assert_eq!(kept.len(), if nullable { 3 } else { 0 });
    }
}

#[test]
fn a_missing_bound_leaves_only_its_own_side_open() {
    let file = int_file(&[column("v", 3)], &[vec![values(&[10, 15, 25])]]);
    let file = restate(&file, DeclaredOrders::ByType, |facts| {
        facts.set_statistics(
            0,
            0,
            Statistics::int32(None, Some(25), None, Some(0), false),
        );
    });
    let (fixture, _) = stored(&file);
    let above = |low| segments(0, [(low, Bound::Unbounded)], false);
    let kept = |predicate| read(&fixture, &[predicate], false).positions.len();
    assert_eq!(kept(above(Bound::Exclusive(int(25)))), 0);
    assert_eq!(kept(above(Bound::Inclusive(int(25)))), 3);
    // Nothing is known below, so a condition there cannot exclude the group.
    assert_eq!(kept(between(0, None, Some(int(-1)))), 3);
}

/// A column promoted from `int` to `long` keeps INT32 statistics in its older
/// files. They bound the promoted values exactly, whatever the literal's size.
#[test]
fn int32_statistics_bound_a_promoted_bigint_column() {
    let groups = [vec![values(&[0, 1, 2, 3])], vec![values(&[4, 5, 6, 7])]];
    let (fixture, _) = stored(&int_file(&[column("v", 4)], &groups));
    let big = ConnectorValue::BigInt;
    let kept = |predicate| read(&fixture, &[predicate], false).positions;
    assert_eq!(kept(at_least(0, big(4))), [4, 5, 6, 7]);
    assert_eq!(kept(at_least(0, big(3))).len(), 8, "an equal end matches");
    assert_eq!(kept(at_least(0, big(i64::from(i32::MAX) + 1))).len(), 0);
    assert_eq!(
        kept(between(0, None, Some(big(i64::from(i32::MAX) + 1)))).len(),
        8
    );
}

/// Narrow integers are stored as INT32. A bound the column's own type cannot
/// hold says nothing about its values.
#[test]
fn int32_statistics_bound_a_smallint_column_where_they_fit() {
    let groups = [
        vec![values(&[0, 1, 2, 3])],
        vec![values(&[4, 5, 6, 7])],
        vec![values(&[10, 11, 12, 40_000])],
    ];
    let (fixture, _) = stored(&int_file(&[column("v", 4)], &groups));
    let small = ConnectorValue::SmallInt;
    let kept = |predicate| read(&fixture, &[predicate], false).positions;
    assert_eq!(kept(at_least(0, small(8))), [8, 9, 10, 11]);
    assert_eq!(kept(at_least(0, small(7))), [4, 5, 6, 7, 8, 9, 10, 11]);
    assert_eq!(
        kept(between(0, None, Some(small(9)))),
        [0, 1, 2, 3, 4, 5, 6, 7]
    );
    // The upper end is open, not wrapped to a negative number.
    assert_eq!(kept(at_least(0, small(i16::MAX))), [8, 9, 10, 11]);
}

#[test]
fn time_bounds_need_the_same_unit_and_time_zone() {
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("date", Arc::new(Date32Array::from(vec![10, 20]))),
        ("time", Arc::new(Time64MicrosecondArray::from(vec![10, 20]))),
        (
            "us",
            Arc::new(TimestampMicrosecondArray::from(vec![10, 20])),
        ),
        (
            "us_utc",
            Arc::new(TimestampMicrosecondArray::from(vec![10, 20]).with_timezone("UTC")),
        ),
        (
            "ms",
            Arc::new(TimestampMillisecondArray::from(vec![10, 20])),
        ),
        ("plain", Arc::new(Int64Array::from(vec![10, 20]))),
    ];
    let names = columns.iter().map(|(name, _)| *name).collect::<Vec<_>>();
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let (fixture, _) = stored(&write_groups(&[batch], properties().build()));
    for (value, usable) in [
        (ConnectorValue::Date(21), "date"),
        (ConnectorValue::TimeMicros(21), "time"),
        (ConnectorValue::TimestampMicros(21), "us"),
        (ConnectorValue::TimestampTzMicros(21), "us_utc"),
        (ConnectorValue::TimestampMillis(21), "ms"),
        (ConnectorValue::BigInt(21), "plain"),
    ] {
        for (leaf, name) in names.iter().enumerate() {
            let kept = read(&fixture, &[at_least(leaf, value.clone())], false);
            assert_eq!(
                kept.positions.is_empty(),
                *name == usable,
                "{value:?} against {name}"
            );
        }
    }
}

/// Two INT32 groups, [0, 3] and [4, 7] without and with NULL, beside a BOOLEAN
/// column that is false in the first group and true in the second.
fn ordered_file(deprecated: bool, orders: DeclaredOrders) -> Fixture {
    let schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Int32, true),
        Field::new("flag", DataType::Boolean, true),
    ]));
    let group = |values: Vec<Option<i32>>, flag| {
        let rows = values.len();
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(values)),
                Arc::new(BooleanArray::from(vec![flag; rows])),
            ],
        )
        .unwrap()
    };
    let file = write_groups(
        &[
            group(values(&[0, 1, 2, 3]), false),
            group(vec![Some(4), None, Some(6), Some(7)], true),
        ],
        properties().build(),
    );
    let file = restate(&file, orders, |facts| {
        if deprecated {
            for (group, low, high, nulls) in [(0, 0, 3, 0), (1, 4, 7, 1)] {
                facts.set_statistics(
                    group,
                    0,
                    Statistics::int32(Some(low), Some(high), None, Some(nulls), true),
                );
            }
        }
    });
    assert_eq!(
        read_facts(&file)
            .row_group(0)
            .column(0)
            .statistics()
            .unwrap()
            .is_min_max_deprecated(),
        deprecated
    );
    stored(&file).0
}

#[test]
fn an_unknown_order_disables_bounds_but_not_null_counts() {
    let flag = |value| ConnectorValue::Boolean(value);
    for (deprecated, orders, bounds) in [
        (false, DeclaredOrders::ByType, true),
        (false, DeclaredOrders::Missing, true),
        (false, DeclaredOrders::UnknownFor(0), false),
        // The oldest fields are defined as signed whatever the footer says.
        (true, DeclaredOrders::UnknownFor(0), true),
        (true, DeclaredOrders::Missing, true),
    ] {
        let fixture = ordered_file(deprecated, orders);
        let kept = |predicate| read(&fixture, &[predicate], false).positions.len();
        let case = format!("deprecated={deprecated} {orders:?}");
        assert_eq!(
            kept(at_least(0, int(4))),
            if bounds { 4 } else { 8 },
            "{case}"
        );
        assert_eq!(kept(only_null(0)), 4, "{case}");
        assert_eq!(
            kept(between(1, Some(flag(true)), Some(flag(true)))),
            4,
            "{case}: another column's order does not matter"
        );
    }
}

/// Statistics on text are trusted only under a declared unsigned order.
#[test]
fn text_bounds_need_a_declared_unsigned_order() {
    let batch = |value: &str| {
        RecordBatch::try_from_iter([(
            "path",
            Arc::new(StringArray::from(vec![value, value])) as ArrayRef,
        )])
        .unwrap()
    };
    let file = write_groups(&[batch("a"), batch("é")], properties().build());
    let text = |value: &str| ConnectorValue::Varchar(value.into());
    for (deprecated, orders, expected) in [
        (false, DeclaredOrders::ByType, 2),
        (false, DeclaredOrders::Missing, 4),
        (false, DeclaredOrders::UnknownFor(0), 4),
        (true, DeclaredOrders::ByType, 4),
    ] {
        let file = restate(&file, orders, |facts| {
            if deprecated {
                for (group, value) in ["a", "é"].into_iter().enumerate() {
                    let end = || Some(ByteArray::from(value));
                    facts.set_statistics(
                        group,
                        0,
                        Statistics::byte_array(end(), end(), None, Some(0), true),
                    );
                }
            }
        });
        let (fixture, _) = stored(&file);
        let predicate = [between(0, Some(text("é")), Some(text("é")))];
        // Text never asks for page indexes, so the switch changes nothing.
        for page_index in [false, true] {
            let kept = read(&fixture, &predicate, page_index);
            assert_eq!(kept.positions.len(), expected, "{deprecated} {orders:?}");
            assert_eq!(page_counts(&kept.metrics), (0, 0, 0, 0));
        }
    }
}

/// Floating-point bounds may hide NaN, and the two zeros compare equal, so no
/// group is excluded by them. The oracle compares the original values.
#[test]
fn floating_point_groups_are_never_excluded_by_bounds() {
    let groups: &[&[f64]] = &[
        &[f64::NAN, f64::NAN],
        &[f64::NAN, -2.0, 3.0, f64::NAN],
        &[-0.0, 0.0],
        &[-9.0, -7.0],
    ];
    let original = groups.concat();
    let batches = groups
        .iter()
        .map(|group| {
            RecordBatch::try_from_iter([
                (
                    "f32",
                    Arc::new(Float32Array::from_iter_values(
                        group.iter().map(|&value| value as f32),
                    )) as ArrayRef,
                ),
                ("f64", Arc::new(Float64Array::from(group.to_vec()))),
            ])
            .unwrap()
        })
        .collect::<Vec<_>>();
    let properties = properties().set_data_page_row_count_limit(2).build();
    let (fixture, _) = stored(&write_groups(&batches, properties));
    for leaf in [0, 1] {
        let zero = if leaf == 0 {
            ConnectorValue::Real(0.0)
        } else {
            ConnectorValue::Double(0.0)
        };
        let below = segments(
            leaf,
            [(Bound::Unbounded, Bound::Exclusive(zero.clone()))],
            false,
        );
        type RowCheck = fn(f64) -> bool;
        let conditions: [(_, RowCheck); 3] = [
            (between(leaf, Some(zero.clone()), Some(zero.clone())), |v| {
                v == 0.0
            }),
            (at_least(leaf, zero), |v| v >= 0.0),
            (below, |v| v < 0.0),
        ];
        for (predicate, matches) in conditions {
            for page_index in [false, true] {
                let kept = read(&fixture, std::slice::from_ref(&predicate), page_index);
                assert_eq!(kept.metrics.row_groups_pruned, 0);
                let matched = |positions: &mut dyn Iterator<Item = u64>| {
                    positions
                        .filter(|&row| matches(original[row as usize]))
                        .collect::<Vec<_>>()
                };
                assert_eq!(
                    matched(&mut kept.positions.iter().copied()),
                    matched(&mut (0..original.len() as u64)),
                );
            }
        }
    }
}

/// The same facts lead to the same rows whether a group or a page states them.
#[test]
fn a_page_is_judged_like_a_row_group() {
    let parts = [
        vec![Some(10), Some(15), Some(20)],
        vec![Some(1), Some(3), Some(4)],
        vec![None; 3],
        vec![Some(24), None, Some(28)],
    ];
    let as_groups = parts
        .iter()
        .map(|part| vec![part.clone()])
        .collect::<Vec<_>>();
    let as_pages = vec![vec![parts.concat()]];
    let (groups, _) = stored(&int_file(&[column("v", 3)], &as_groups));
    let (pages, _) = stored(&int_file(&[column("v", 3)], &as_pages));
    let small = |value| ConnectorValue::SmallInt(value);
    let conditions = [
        days(false),
        days(true),
        only_null(0),
        at_least(0, int(20)),
        segments(0, [(Bound::Exclusive(int(20)), Bound::Unbounded)], false),
        between(0, None, Some(int(3))),
        equal(0, 22),
        between(0, Some(small(2)), Some(small(9))),
        between(0, Some(ConnectorValue::BigInt(28)), None),
    ];
    for predicate in conditions {
        let by_group = read(&groups, std::slice::from_ref(&predicate), false);
        let by_page = read(&pages, std::slice::from_ref(&predicate), true);
        assert_eq!(by_page.positions, by_group.positions, "{predicate:?}");
        let written = parts.concat();
        assert_eq!(
            int_values(&by_page, 0),
            by_page
                .positions
                .iter()
                .map(|&row| written[row as usize])
                .collect::<Vec<_>>()
        );
    }
}

#[test]
fn reversed_bounds_are_a_format_error_in_a_group_and_in_a_page() {
    let file = int_file(&[column("v", 2)], &[vec![values(&[1, 2, 8, 9])]]);
    let in_group = restate(&file, DeclaredOrders::ByType, |facts| {
        facts.set_statistics(
            0,
            0,
            Statistics::int32(Some(9), Some(1), None, Some(0), false),
        );
    });
    let in_page = restate(&file, DeclaredOrders::ByType, |facts| {
        facts.column_index[0][0] = Some(int_index(&[Some((2, 1)), Some((8, 9))], &[0, 0]));
    });
    for (file, page_index) in [(in_group, false), (in_page, true)] {
        let (fixture, _) = stored(&file);
        let error = read_request(
            &fixture,
            request(&fixture, &[at_least(0, int(5))], page_index),
        )
        .err()
        .expect("contradictory statistics");
        assert_eq!(error.kind(), FileErrorKind::Corrupt);
    }
}

/// A column index over INT32 pages; a page without bounds holds only NULL.
fn int_index(
    pages: &[Option<(i32, i32)>],
    nulls: &[i64],
) -> parquet::file::page_index::column_index::ColumnIndexMetaData {
    let mut builder = ColumnIndexBuilder::new(parquet::basic::Type::INT32);
    for (page, &nulls) in pages.iter().zip(nulls) {
        let (low, high) = page.map_or((Vec::new(), Vec::new()), |(low, high)| {
            (low.to_le_bytes().to_vec(), high.to_le_bytes().to_vec())
        });
        builder.append(page.is_none(), low, high, nulls, None);
    }
    builder.build().expect("column index")
}

/// `(a < 5 OR a > 20) AND b = 1` over twelve rows whose columns are cut into
/// pages at different rows: `a` every four, `b` every three.
fn two_columns(b: [i32; 12], b_page_rows: usize) -> Bytes {
    let a = [1, 1, 1, 1, 10, 10, 10, 10, 21, 21, 21, 21];
    int_file(
        &[column("a", 4), column("b", b_page_rows)],
        &[vec![values(&a), values(&b)]],
    )
}

const B: [i32; 12] = [0, 0, 0, 1, 1, 1, 1, 1, 1, 2, 2, 2];

fn a_and_b() -> [ParquetLeafPredicate; 2] {
    [
        segments(
            0,
            [
                (Bound::Unbounded, Bound::Exclusive(int(5))),
                (Bound::Exclusive(int(20)), Bound::Unbounded),
            ],
            false,
        ),
        equal(1, 1),
    ]
}

#[test]
fn each_column_narrows_rows_by_its_own_pages() {
    let file = two_columns(B, 3);
    let only_a = [0, 1, 2, 3, 8, 9, 10, 11];
    let no_column_index = restate(&file, DeclaredOrders::ByType, |facts| {
        facts.column_index[0][1] = None;
    });
    let no_offset_index = restate(&file, DeclaredOrders::ByType, |facts| {
        facts.offset_index[0][1] = None;
    });
    let disjoint = two_columns([0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2], 4);
    let cases = [
        ("both", file, &[3, 8][..], (1, 0, 12, 10)),
        ("no ColumnIndex", no_column_index, &only_a, (1, 1, 12, 4)),
        ("no OffsetIndex", no_offset_index, &only_a, (1, 1, 12, 4)),
        ("no common row", disjoint, &[], (1, 0, 12, 12)),
    ];
    for (case, file, expected, counts) in cases {
        let (fixture, _) = stored(&file);
        let kept = read(&fixture, &a_and_b(), true);
        assert_eq!(kept.positions, expected, "{case}");
        assert_eq!(page_counts(&kept.metrics), counts, "{case}");
        if case != "no common row" {
            let matching = kept
                .positions
                .iter()
                .zip(int_values(&kept, 0))
                .zip(int_values(&kept, 1))
                .filter(|((_, a), b)| a.is_some_and(|a| !(5..=20).contains(&a)) && *b == Some(1))
                .map(|((&row, _), _)| row)
                .collect::<Vec<_>>();
            assert_eq!(matching, [3, 8], "{case}: the caller's own row check");
        }
        // With the switch off the statistics of pages do not matter at all.
        let whole = read(&fixture, &a_and_b(), false);
        assert_eq!(whole.positions.len(), 12);
        assert_eq!(page_counts(&whole.metrics), (0, 0, 0, 0));
    }
}

#[test]
fn pages_follow_segments_null_and_missing_facts() {
    // Pages: [1, 2], [10, 11], all NULL, [27, NULL].
    let rows = vec![
        Some(1),
        Some(2),
        Some(10),
        Some(11),
        None,
        None,
        Some(27),
        None,
    ];
    let file = int_file(&[column("v", 2)], &[vec![rows]]);
    let (fixture, _) = stored(&file);
    assert_eq!(read(&fixture, &[days(false)], true).positions, [0, 1, 6, 7]);
    assert_eq!(
        read(&fixture, &[days(true)], true).positions,
        [0, 1, 4, 5, 6, 7]
    );
    assert_eq!(
        read(&fixture, &[only_null(0)], true).positions,
        [4, 5, 6, 7]
    );

    // Without counts any page may hold NULL.
    let index = |nulls: &[i64]| {
        let pages = [Some((1, 2)), Some((10, 11)), None, Some((27, 27))];
        int_index(&pages, nulls)
    };
    let uncounted = restate(&file, DeclaredOrders::ByType, |facts| {
        facts.column_index[0][0] = Some(index(&[0, 0, 2, 1]));
    });
    let (fixture, _) = stored(&without_page_null_counts(&uncounted, 0, 0));
    assert_eq!(read(&fixture, &[only_null(0)], true).positions.len(), 8);
    assert_eq!(read(&fixture, &[days(false)], true).positions, [0, 1, 6, 7]);

    // A count equal to the page's rows does not make it a NULL page: only the
    // index's marker does, and here it says there are values.
    let contradicting = restate(&file, DeclaredOrders::ByType, |facts| {
        facts.column_index[0][0] = Some(index(&[2, 0, 2, 1]));
    });
    let (fixture, _) = stored(&contradicting);
    assert_eq!(read(&fixture, &[days(false)], true).positions, [0, 1, 6, 7]);
}

#[test]
fn a_page_without_usable_bounds_keeps_only_itself() {
    // The middle page's upper bound does not fit the SMALLINT column.
    let rows = values(&[1, 2, 10, 40_000, 5, 6, 30, 31]);
    let (fixture, _) = stored(&int_file(&[column("v", 2)], &[vec![rows]]));
    let kept = read(&fixture, &[at_least(0, ConnectorValue::SmallInt(20))], true);
    assert_eq!(kept.positions, [2, 3, 6, 7]);
    assert_eq!(page_counts(&kept.metrics), (1, 1, 8, 4));
}

#[test]
fn a_column_the_group_already_satisfies_needs_no_index() {
    let file = int_file(
        &[column("x", 4), column("b", 4)],
        &[vec![
            values(&[10, 11, 12, 13, 14, 15, 16, 17]),
            values(&[0, 0, 0, 0, 1, 1, 1, 1]),
        ]],
    );
    let file = restate(&file, DeclaredOrders::ByType, |facts| {
        facts.column_index[0][0] = None;
    });
    let (fixture, _) = stored(&file);
    let kept = read(&fixture, &[at_least(0, int(10)), equal(1, 1)], true);
    assert_eq!(kept.positions, [4, 5, 6, 7]);
    assert_eq!(page_counts(&kept.metrics), (1, 0, 8, 4));
}

#[test]
fn an_unregistered_index_is_one_attempt_and_one_fallback() {
    let file = int_file(&[column("v", 2)], &[vec![values(&[1, 2, 8, 9])]]);
    let file = restate(&file, DeclaredOrders::ByType, |facts| {
        facts.column_index[0][0] = None;
        facts.offset_index[0][0] = None;
    });
    let (fixture, _) = stored(&file);
    let kept = read(&fixture, &[at_least(0, int(8))], true);
    assert_eq!(kept.positions, [0, 1, 2, 3]);
    assert_eq!(page_counts(&kept.metrics), (1, 1, 4, 0));
}

#[test]
fn a_projected_column_is_read_whole_only_without_an_offset_index() {
    // Eight pages of 4 KiB per column, so a page read and a chunk read differ.
    let rows = (0..8192).map(Some).collect::<Vec<_>>();
    let file = int_file(
        &[column("a", 1024), column("p", 1024)],
        &[vec![rows.clone(), rows]],
    );
    assert!(file.len() as u64 > novarocks_fs::SMALL_FILE_PROBE_MAX_BYTES);
    let facts = read_facts(&file);
    let (start, length) = facts.row_group(0).column(1).byte_range();
    for missing_offset_index in [true, false] {
        let file = restate(&file, DeclaredOrders::ByType, |facts| {
            facts.column_index[0][1] = None;
            if missing_offset_index {
                facts.offset_index[0][1] = None;
            }
        });
        let (fixture, receipts) = stored(&file);
        let mut request = request(&fixture, &[between(0, None, Some(int(1000)))], true);
        request.options.coalesce_reads = false;
        let mut reader = open_file_reader(request).unwrap();
        receipts.take();
        let batches = collect(reader.as_mut()).unwrap();
        assert_eq!(positions(&batches), (0..1024).collect::<Vec<_>>());
        let read = receipts
            .take()
            .into_iter()
            .filter(|range| range.start >= start && range.end <= start + length)
            .map(|range| range.end - range.start)
            .sum::<u64>();
        assert_eq!(read == length, missing_offset_index);
        assert!(read > 0);
    }
}

#[test]
fn absolute_positions_count_the_rows_of_skipped_groups() {
    let columns = [column("a", 4), column("b", 3)];
    let a = values(&[1, 1, 1, 1, 10, 10, 10, 10, 21, 21, 21, 21]);
    // The first group is excluded by its own statistics.
    let first = vec![values(&[10; 100]), values(&[1; 100])];
    let (fixture, _) = stored(&int_file(&columns, &[first, vec![a.clone(), values(&B)]]));
    assert_eq!(read(&fixture, &a_and_b(), true).positions, [103, 108]);

    // The middle group is excluded by its pages: no row satisfies both.
    let columns = [column("a", 4), column("b", 4)];
    let common = values(&[1, 1, 1, 1, 0, 0, 0, 0, 2, 2, 2, 2]);
    let disjoint = values(&[0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2]);
    let (fixture, _) = stored(&int_file(
        &columns,
        &[
            vec![a.clone(), common.clone()],
            vec![a.clone(), disjoint],
            vec![a, common],
        ],
    ));
    let kept = read(&fixture, &a_and_b(), true);
    assert_eq!(kept.positions, [0, 1, 2, 3, 24, 25, 26, 27]);
    assert_eq!(page_counts(&kept.metrics), (1, 0, 36, 28));
}

#[test]
fn unsound_page_starts_are_format_errors() {
    let file = int_file(
        &[column("a", 2), column("p", 2)],
        &[vec![values(&[1, 2, 8, 9, 10, 11]), values(&[0; 6])]],
    );
    // Leaf 0 is judged; leaf 1 is only decoded.
    let bad: [&[i64]; 5] = [&[], &[0, 0, 4], &[0, 4, 2], &[0, 2, 6], &[0, 2]];
    for (leaf, starts) in bad
        .iter()
        .flat_map(|starts| [(0, *starts), (1, *starts)])
        // A decoded column has no other index to disagree with.
        .filter(|(leaf, starts)| *leaf == 0 || starts.len() != 2)
    {
        let file = restate(&file, DeclaredOrders::ByType, |facts| {
            facts.set_page_starts(0, leaf, starts);
        });
        let (fixture, _) = stored(&file);
        let predicate = [at_least(0, int(8))];
        let error = read_request(&fixture, request(&fixture, &predicate, true))
            .err()
            .unwrap_or_else(|| panic!("leaf {leaf} pages {starts:?} must be refused"));
        assert_eq!(error.kind(), FileErrorKind::Corrupt);
        // The switch off means the damaged index is never looked at.
        assert_eq!(read(&fixture, &predicate, false).positions.len(), 6);
    }
}

fn inspect(fixture: &Fixture) -> ParquetMetadataInspection {
    let request = fixture.request(PARQUET, FileProjection::All, 1024, 1 << 20);
    inspect_parquet_metadata(
        fixture.file.clone(),
        request.context,
        ParquetInterpretationPolicy::UseArrowHint,
    )
    .expect("inspect fixture")
}

/// The days of `day_groups`, each row repeated and widened by a payload so
/// that the file is well past the size read whole for its footer.
fn wide_days(
    first: i32,
    last: i32,
) -> (
    Fixture,
    crate::common::receipts::RangeReceipts,
    std::ops::Range<u64>,
) {
    let groups = [[10, 15, 20], [1, 3, first], [last, 25, 28]].map(|days| {
        let rows = days
            .into_iter()
            .flat_map(|day| std::iter::repeat_n(day, 512))
            .collect::<Vec<_>>();
        let payload = (0..rows.len())
            .map(|row| format!("{row:0>64}"))
            .collect::<Vec<_>>();
        RecordBatch::try_from_iter([
            ("d_dom", Arc::new(Int32Array::from(rows)) as ArrayRef),
            ("payload", Arc::new(StringArray::from(payload))),
        ])
        .unwrap()
    });
    let file = write_groups(
        &groups,
        properties().set_data_page_row_count_limit(512).build(),
    );
    assert!(file.len() as u64 > novarocks_fs::SMALL_FILE_PROBE_MAX_BYTES);
    let facts = read_facts(&file);
    let ranges = facts
        .row_groups()
        .iter()
        .flat_map(|group| group.columns())
        .flat_map(|column| [column.column_index_range(), column.offset_index_range()])
        .map(|range| range.expect("the writer publishes both indexes"))
        .collect::<Vec<_>>();
    let start = ranges.iter().map(|range| range.start).min().unwrap();
    let end = ranges.iter().map(|range| range.end).max().unwrap();
    let (fixture, receipts) = stored(&file);
    (fixture, receipts, start..end)
}

fn touches(reads: &[std::ops::Range<u64>], region: &std::ops::Range<u64>) -> usize {
    reads
        .iter()
        .filter(|read| read.start < region.end && region.start < read.end)
        .count()
}

async fn open(
    fixture: &Fixture,
    inspection: &ParquetMetadataInspection,
    groups: &[usize],
) -> FileResult<AsyncFileBatchReader> {
    let mut request = request(fixture, &[days(false)], true);
    request.row_groups = Some(groups.to_vec());
    open_file_reader_async(request, Some(inspection)).await
}

#[test]
fn indexes_are_read_only_when_a_kept_group_has_pages_to_exclude() {
    // [1, 4] and [24, 28] stick out of the two segments; [1, 3] and [25, 28]
    // lie within them, so every page would be kept.
    for (first, last, worthwhile) in [(4, 24, true), (2, 26, false)] {
        let (fixture, receipts, region) = wide_days(first, last);
        let inspection = inspect(&fixture);
        receipts.take();
        let batches = fixture.io.handle().block_on(async {
            let mut reader = open(&fixture, &inspection, &[0, 1, 2]).await.unwrap();
            assert_eq!(
                touches(&receipts.take(), &region),
                usize::from(worthwhile),
                "one read for the indexes, or none"
            );
            let counts = page_counts(&reader.metrics_snapshot());
            assert_eq!(counts.0, u64::from(worthwhile));
            let mut batches = Vec::new();
            while let Some(batch) = reader.next_batch().await.unwrap() {
                batches.push(batch);
            }
            batches
        });
        let matching = |batches: &[FileBatch]| {
            let days = [1, 2, 3, 25, 26, 27, 28];
            batches
                .iter()
                .flat_map(|batch| {
                    let values = batch.batch.column(0).as_any();
                    let values = values.downcast_ref::<Int32Array>().unwrap();
                    let rows = batch.physical_row_positions.as_ref().unwrap();
                    values
                        .values()
                        .iter()
                        .zip(rows.values())
                        .filter(|(day, _)| days.contains(day))
                        .map(|(_, &row)| row)
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        };
        let whole = read(&fixture, &[days(false)], false);
        assert_eq!(matching(&batches), matching(&whole.batches));
    }
}

#[test]
fn one_inspection_reads_the_indexes_once_when_first_needed() {
    // Group 1 is covered by the condition; group 2 is not.
    let (fixture, receipts, region) = wide_days(2, 24);
    let inspection = inspect(&fixture);
    receipts.take();
    fixture.io.handle().block_on(async {
        for (group, reads) in [(1, 0), (2, 1), (2, 0), (1, 0)] {
            open(&fixture, &inspection, &[group]).await.unwrap();
            assert_eq!(touches(&receipts.take(), &region), reads, "group {group}");
        }
    });
}

#[test]
fn a_failed_index_load_is_retried_by_the_next_open() {
    let (fixture, receipts, region) = wide_days(4, 24);
    let inspection = inspect(&fixture);
    fixture.io.handle().block_on(async {
        receipts.fail_with(Some(opendal::ErrorKind::Unexpected));
        assert!(open(&fixture, &inspection, &[1]).await.is_err());
        receipts.fail_with(None);
        receipts.take();
        let reader = open(&fixture, &inspection, &[1]).await.unwrap();
        assert_eq!(touches(&receipts.take(), &region), 1);
        assert_eq!(page_counts(&reader.metrics_snapshot()), (1, 0, 1536, 512));
    });
}

fn leaf_options() -> novarocks_fs::ParquetLeafOptions {
    novarocks_fs::ParquetLeafOptions {
        small_file_threshold: 0,
        footer_read_size: 8,
        max_footer_read_size: 1 << 20,
        max_page_read_size: 1 << 20,
        use_bloom_filter: true,
    }
}

fn raw_leaves(
    fixture: &Fixture,
    request: FileReadRequest,
    options: novarocks_fs::ParquetLeafOptions,
    leaves: Vec<usize>,
) -> FileResult<(Vec<novarocks_fs::ParquetLeafBatch>, FileMetricsSnapshot)> {
    fixture.io.handle().block_on(async {
        let predicates = request.predicates.clone();
        let mut reader = options
            .read_footer(request)
            .await?
            .open_leaves(leaves, predicates)
            .await?;
        let mut batches = vec![];
        while let Some(batch) = reader.next_batch().await? {
            batches.push(batch);
        }
        Ok((batches, reader.metrics_snapshot()))
    })
}

fn staggered_pages() -> Bytes {
    use parquet::data_type::Int32Type;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;
    let mut bytes = Vec::new();
    let schema = parse_message_type(
        "message data { required int32 a; required int32 b; required int32 id; }",
    )
    .unwrap();
    let props = properties()
        // Each explicit write is one mini-batch of at least 20 rows.
        // Let its row count close the page without byte-budget subdivision.
        .set_data_page_row_count_limit(20)
        .set_write_batch_size(100)
        .build();
    let mut writer =
        SerializedFileWriter::new(&mut bytes, Arc::new(schema), Arc::new(props)).unwrap();
    let mut group = writer.next_row_group().unwrap();
    for (leaf, ends) in [&[40, 100][..], &[25, 70, 100], &[20, 40, 60, 80, 100]]
        .into_iter()
        .enumerate()
    {
        let mut col = group.next_column().unwrap().unwrap();
        let mut start = 0;
        for &end in ends {
            let values = (start..end)
                .map(|i| match leaf {
                    0 => i32::from(i == 10 || i == 32),
                    1 => i32::from(i == 32 || i == 69),
                    _ => i,
                })
                .collect::<Vec<_>>();
            col.typed::<Int32Type>()
                .write_batch(&values, None, None)
                .unwrap();
            start = end;
        }
        col.close().unwrap();
    }
    group.close().unwrap();
    writer.close().unwrap();
    Bytes::from(bytes)
}

#[test]
fn raw_leaf_pages_intersect_on_row_numbers_and_fetch_only_overlapping_pages() {
    use novarocks_fs::ParquetLeafValues::Int32;
    let file = staggered_pages();
    let facts = read_facts(&file);
    let pages = facts.page_index().unwrap();
    for (leaf, starts) in [&[0, 40][..], &[0, 25, 70], &[0, 20, 40, 60, 80]]
        .into_iter()
        .enumerate()
    {
        let actual = pages
            .offset_index(0, leaf)
            .unwrap()
            .page_locations()
            .iter()
            .map(|p| p.first_row_index)
            .collect::<Vec<_>>();
        assert_eq!(actual, starts);
    }
    let payload = &pages.offset_index(0, 2).unwrap().page_locations()[1];
    let expected =
        payload.offset as u64..payload.offset as u64 + payload.compressed_page_size as u64;
    let (begin, length) = facts.row_group(0).column(2).byte_range();
    let predicates = [equal(0, 1), equal(1, 1)];
    for (index, coalesce, small) in [
        (true, false, false),
        (false, false, false),
        (true, true, false),
        (true, false, true),
    ] {
        let (fixture, receipts) = stored(&file);
        let mut req = request(&fixture, &predicates, index);
        req.sizing.max_read_rows = 7.try_into().unwrap();
        req.options.coalesce_reads = coalesce;
        let mut options = leaf_options();
        if small {
            options.small_file_threshold = file.len() as u64;
        }
        let (batches, metrics) = raw_leaves(&fixture, req.clone(), options, vec![2, 0, 1]).unwrap();
        let mut candidates = vec![];
        let mut matches = vec![];
        for batch in batches {
            assert!(batch.rows <= 7);
            let [id, a, b] = &batch.columns[..] else {
                panic!("columns")
            };
            let (Int32(id), Int32(a), Int32(b)) = (&id.values, &a.values, &b.values) else {
                panic!("physical type")
            };
            for i in 0..batch.rows {
                assert_eq!(id[i] as u64, batch.first_row + i as u64);
                candidates.push(id[i]);
                if a[i] == 1 && b[i] == 1 {
                    matches.push(id[i]);
                }
            }
        }
        assert_eq!(matches, [32]);
        assert_eq!(
            candidates,
            if index { 25..40 } else { 0..100 }.collect::<Vec<_>>()
        );
        assert_eq!(metrics.page_index_rows_pruned, if index { 85 } else { 0 });
        if small {
            assert_eq!(metrics.read_requests, 1);
        } else if !coalesce && index {
            let payload_reads = receipts
                .take()
                .into_iter()
                .filter(|range| range.start < begin + length && range.end > begin)
                .collect::<Vec<_>>();
            assert_eq!(payload_reads, std::slice::from_ref(&expected));
        }
        let (empty, _) = raw_leaves(&fixture, req, options, vec![]).unwrap();
        assert!(empty.iter().all(|batch| batch.columns.is_empty()));
        assert_eq!(
            empty.iter().map(|b| b.rows).sum::<usize>(),
            candidates.len()
        );
    }
}

#[test]
fn leaf_skips_keep_positions_aligned_with_and_without_projected_offsets() {
    let file = two_columns(B, 3);
    for missing in [false, true] {
        let file = restate(&file, DeclaredOrders::ByType, |facts| {
            if missing {
                facts.offset_index[0][1] = None;
            }
        });
        let (fixture, _) = stored(&file);
        let (batches, _) = raw_leaves(
            &fixture,
            request(&fixture, &a_and_b(), true),
            leaf_options(),
            vec![1],
        )
        .unwrap();
        let actual = batches
            .into_iter()
            .flat_map(|batch| {
                let novarocks_fs::ParquetLeafValues::Int32(values) = &batch.columns[0].values
                else {
                    panic!("expected integers")
                };
                values
                    .iter()
                    .enumerate()
                    .map(|(i, v)| (batch.first_row + i as u64, *v))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let rows = if missing {
            vec![0, 1, 2, 3, 8, 9, 10, 11]
        } else {
            vec![3, 8]
        };
        assert_eq!(
            actual,
            rows.into_iter()
                .map(|r| (r, B[r as usize]))
                .collect::<Vec<_>>()
        );
    }
}

#[test]
fn dictionary_and_bloom_distinguish_gaps_inside_min_max_without_eliminating_nulls() {
    use novarocks_fs::ParquetLeafPredicate;
    for dictionary in [false, true] {
        let batch = RecordBatch::try_from_iter([(
            "n",
            Arc::new(Int32Array::from(vec![Some(1), None, Some(9)])) as ArrayRef,
        )])
        .unwrap();
        let props = properties()
            .set_dictionary_enabled(dictionary)
            .set_bloom_filter_enabled(!dictionary)
            .build();
        let file = write_groups(&[batch], props);
        let (fixture, _) = stored(&file);
        let gap = ParquetLeafPredicate::new(
            0,
            Domain::new(Domain::single_value(int(5)).unwrap().values().clone(), true),
        );
        for (pred, bloom, read) in [
            (equal(0, 5), true, false),
            (equal(0, 5), false, !dictionary),
            (equal(0, 9), true, true),
            (gap, true, true),
        ] {
            let mut options = leaf_options();
            options.use_bloom_filter = bloom;
            let (batches, metrics) = raw_leaves(
                &fixture,
                request(&fixture, &[pred], false),
                options,
                vec![0],
            )
            .unwrap();
            assert_eq!(
                !batches.is_empty(),
                read,
                "dictionary={dictionary}, bloom={bloom}"
            );
            assert_eq!(metrics.row_groups_pruned, u64::from(!read));
        }
    }
}

#[test]
fn leaf_footer_and_uncompressed_page_limits_fail_before_delivery() {
    let file = staggered_pages();
    let (fixture, _) = stored(&file);
    for index in [false, true] {
        let read = |options| {
            raw_leaves(
                &fixture,
                request(&fixture, &[equal(0, 1)], index),
                options,
                vec![0],
            )
        };
        let mut options = leaf_options();
        options.max_footer_read_size = 8;
        assert!(
            read(options)
                .unwrap_err()
                .to_string()
                .contains("max-footer-read-size")
        );
        let mut options = leaf_options();
        options.max_page_read_size = 8;
        assert!(
            read(options)
                .unwrap_err()
                .to_string()
                .contains("max-page-read-size")
        );
    }
}

// An Arrow predicate sees a decoded projection. The physical leaf reader
// cannot consume that callback: its caller still needs original INT96 values
// and the repetition/definition levels of the selected records.
#[test]
fn a_single_matching_row_inside_every_page_candidate_does_not_imply_late_materialization() {
    use novarocks_fs::ParquetLeafValues::Binary;
    use parquet::arrow::ProjectionMask;
    use parquet::arrow::arrow_reader::{
        ArrowPredicateFn, ParquetRecordBatchReaderBuilder, RowFilter,
    };
    let keys = vec![0, 2, 0, 2, 1, 2, 0, 2, 0];
    let texts = (0..keys.len())
        .map(|i| format!("{i}:{}", "x".repeat(4096)))
        .collect::<Vec<_>>();
    let batch = RecordBatch::try_from_iter([
        ("k", Arc::new(Int32Array::from(keys.clone())) as ArrayRef),
        (
            "wide",
            Arc::new(StringArray::from_iter_values(&texts)) as ArrayRef,
        ),
    ])
    .unwrap();
    for dictionary in [false, true] {
        let props = properties()
            .set_data_page_row_count_limit(3)
            .set_column_dictionary_enabled("wide".into(), dictionary)
            .build();
        let file = write_groups(std::slice::from_ref(&batch), props);
        assert_eq!(
            read_facts(&file)
                .row_group(0)
                .column(1)
                .dictionary_page_offset()
                .is_some(),
            dictionary
        );
        let builder = ParquetRecordBatchReaderBuilder::try_new(file.clone()).unwrap();
        let projection = ProjectionMask::leaves(builder.parquet_schema(), [0]);
        let predicate = ArrowPredicateFn::new(projection, |input: RecordBatch| {
            let k = input
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            Ok(BooleanArray::from_iter(k.iter().map(|v| v.map(|v| v == 1))))
        });
        let arrow = builder
            .with_row_filter(RowFilter::new(vec![Box::new(predicate)]))
            .build()
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(arrow, [batch.slice(4, 1)]);
        let (fixture, _) = stored(&file);
        let (batches, metrics) = raw_leaves(
            &fixture,
            request(&fixture, &[equal(0, 1)], true),
            leaf_options(),
            vec![1],
        )
        .unwrap();
        assert_eq!(metrics.page_index_rows_pruned, 0);
        assert_eq!(metrics.rows_decoded, 9);
        let mut positions = Vec::new();
        for batch in batches {
            let Binary(values) = &batch.columns[0].values else {
                panic!("expected physical binary")
            };
            for (offset, value) in values.iter().enumerate() {
                let i = batch.first_row as usize + offset;
                assert_eq!(value.data(), texts[i].as_bytes());
                positions.push(i);
            }
        }
        assert_eq!(positions, (0..9).collect::<Vec<_>>());
        positions.retain(|&i| keys[i] == 1);
        assert_eq!(positions, [4]);
    }
}

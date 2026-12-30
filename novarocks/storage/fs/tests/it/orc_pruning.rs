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

//! Compare the same physical inputs with and without stripe constraints.
//! The residual predicate and the deleted file position are independent
//! of both the ORC metadata parser and the reader's choice of stripes.

use crate::common::orc::{Object, fixture, request};
use arrow::array::Int64Array;
use novarocks_connector_types::{
    Bound, ConnectorValue, ConnectorValueType, Domain, Range, ValueSet,
};
use novarocks_fs::{
    FileProjection, FileReadRange, OrcRootPredicate, open_orc_footer_read, read_orc_footer_async,
};
use std::sync::Arc;

fn longs(low: Bound, high: Bound) -> Domain {
    let ty = ConnectorValueType::BigInt;
    let range = Range::try_new(ty, low, high).unwrap();
    Domain::new(ValueSet::of_ranges(ty, vec![range]).unwrap(), false)
}

#[test]
fn stripe_selection_saves_exact_stream_reads_and_keeps_absolute_delete_positions() {
    let local = fixture("orders");
    let handle = local.io.handle();
    let at_least = |n| {
        longs(
            Bound::Inclusive(ConnectorValue::BigInt(n)),
            Bound::Unbounded,
        )
    };
    for (retain, bound, skipped) in [
        (false, None, 0),
        (true, None, 0),
        (true, Some(11), 0),
        (true, Some(13), 1),
        (true, Some(15), 2),
    ] {
        let object = Object::new("large_tail", false);
        let mut req = request(&local);
        req.file = object.file.clone();
        req.options.coalesce_reads = true;
        let footer = handle.block_on(read_orc_footer_async(req, retain)).unwrap();
        assert_eq!(footer.metrics_snapshot().bytes_read, 65984);
        let predicates: Vec<_> = bound
            .into_iter()
            .map(|n| OrcRootPredicate::new(2, at_least(n)))
            .collect();
        let mut reader = open_orc_footer_read(
            footer,
            FileProjection::RootIndices(vec![2, 1]),
            true,
            &predicates,
        )
        .unwrap();
        let mut rows = Vec::new();
        while let Some(batch) = handle.block_on(reader.next_batch()).unwrap() {
            let values = |i| {
                batch
                    .batch
                    .column(i)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
            };
            let ids = values(0);
            let totals = values(1);
            let positions = batch.physical_row_positions.as_ref().unwrap();
            for row in 0..ids.len() {
                let pos = positions.value(row);
                if ids.value(row) >= bound.unwrap_or(13) && pos != 2 {
                    rows.push((ids.value(row), totals.value(row), pos));
                }
            }
        }
        let expected = match bound {
            Some(11) => vec![(11, 1100, 0), (12, 1200, 1), (14, 1400, 3)],
            Some(15) => vec![],
            _ => vec![(14, 1400, 3)],
        };
        assert_eq!(rows, expected);
        let metrics = reader.metrics_snapshot();
        let actual = Arc::clone(&object.requests);
        drop(object);
        let mut ranges = vec![50127..66511, 527..50127];
        // Each merged request includes 51 index bytes, 10 data bytes and
        // 72 bytes of gaps. The 129-byte StripeFooter is a separate GET.
        if skipped == 0 {
            ranges.extend([136..265, 3..136]);
        }
        if skipped < 2 {
            ranges.extend([398..527, 265..398]);
        }
        assert_eq!(*actual.lock().unwrap(), ranges);
        assert_eq!(metrics.read_requests, ranges.len() as u64);
        assert_eq!(
            metrics.bytes_read,
            ranges.iter().map(|r| r.len() as u64).sum::<u64>()
        );
        assert_eq!(metrics.rows_decoded, (2 - skipped) * 2);
        assert_eq!(metrics.orc_stripes_considered, 2);
        assert_eq!(metrics.orc_stripes_pruned, skipped);
        assert_eq!(metrics.orc_stripes_opened, 2 - skipped);
        assert_eq!(metrics.row_groups_pruned, 0);
    }
}

#[test]
fn missing_minimum_and_noncontiguous_stripes_keep_their_original_rows() {
    use ConnectorValue::BigInt;
    let file = fixture("pruning");
    let handle = file.io.handle();
    let ends =
        ValueSet::of_values(ConnectorValueType::BigInt, vec![BigInt(-4), BigInt(10)]).unwrap();
    for (domain, expected, skipped) in [
        (
            longs(Bound::Unbounded, Bound::Exclusive(BigInt(0))),
            vec![(-4, 0), (1, 1)],
            2,
        ),
        (
            Domain::new(ends, false),
            vec![(-4, 0), (1, 1), (9, 4), (10, 5)],
            1,
        ),
    ] {
        let footer = handle
            .block_on(read_orc_footer_async(request(&file), true))
            .unwrap();
        let mut reader = open_orc_footer_read(
            footer,
            FileProjection::All,
            true,
            &[OrcRootPredicate::new(0, domain)],
        )
        .unwrap();
        let mut rows = vec![];
        while let Some(batch) = handle.block_on(reader.next_batch()).unwrap() {
            let ids = batch
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let positions = batch.physical_row_positions.unwrap();
            rows.extend(
                ids.values()
                    .iter()
                    .copied()
                    .zip(positions.values().iter().copied()),
            );
        }
        assert_eq!(rows, expected);
        assert_eq!(reader.metrics_snapshot().orc_stripes_pruned, skipped);
    }
}

#[test]
fn optional_statistics_preserve_boolean_bucket_presence_and_compression() {
    for (name, skipped) in [
        ("bool_stripe_true", 1),
        ("bool_stripe_true_zlib", 1),
        ("bool_stripe_absent", 0),
        ("bool_stripe_absent_zlib", 0),
        ("bool_stripe_zero", 1),
        ("no_stats", 0),
    ] {
        let file = fixture(name);
        let handle = file.io.handle();
        let footer = handle
            .block_on(read_orc_footer_async(request(&file), true))
            .unwrap();
        let domain = Domain::single_value(ConnectorValue::Boolean(false)).unwrap();
        let mut reader = open_orc_footer_read(
            footer,
            FileProjection::All,
            false,
            &[OrcRootPredicate::new(0, domain)],
        )
        .unwrap();
        let first = handle.block_on(reader.next_batch()).unwrap();
        assert_eq!(first.is_none(), skipped == 1, "{name}");
        assert_eq!(
            reader.metrics_snapshot().orc_stripes_pruned,
            skipped,
            "{name}"
        );
    }
}

#[test]
fn unvisited_stripes_and_directory_only_batches_claim_no_opened_streams() {
    let file = fixture("orders");
    let handle = file.io.handle();
    for bounded in [false, true] {
        let mut req = request(&file);
        if bounded {
            req.range = FileReadRange::Bounded {
                offset: 265,
                length: 696,
            };
        }
        let footer = handle.block_on(read_orc_footer_async(req, true)).unwrap();
        let mut reader =
            open_orc_footer_read(footer, FileProjection::RootIndices(vec![]), false, &[]).unwrap();
        let batch = handle.block_on(reader.next_batch()).unwrap().unwrap();
        assert!(batch.physical_row_positions.is_none());
        assert_eq!(batch.batch.num_rows(), 2);
        reader.close().unwrap();
        let m = reader.metrics_snapshot();
        assert_eq!(
            (
                m.orc_stripes_considered,
                m.orc_stripes_pruned,
                m.orc_stripes_opened,
                m.rows_decoded
            ),
            (1, 0, 0, 0)
        );
    }
}

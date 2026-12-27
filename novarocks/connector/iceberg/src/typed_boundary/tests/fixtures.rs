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

//! Common inputs and independent expectations for the two split-open paths.
use super::super::*;
use crate::iceberg::spec::{DataContentType, DataFile, DataFileBuilder, Datum};
use crate::typed_read::{IcebergReadSplit, IcebergRuntimeRelation};
use novarocks_connector_api::connector::read_stack::{
    ConnectorReadConstraint, ConnectorReadDynamicFilterSnapshot, ConnectorReadSplit,
    ConnectorSplitBatch, ConnectorSplitOpenRequest, ConnectorSplitSource,
    adapter::ReadRuntimeAdapter,
};
use novarocks_connector_types::{Bound, ConnectorValue, Domain, Range, ValueSet};

/// Wait on this thread for the next batch, as the coordinator's jobs do.
pub(crate) fn next_batch(
    source: &mut dyn ConnectorSplitSource,
    max_size: usize,
    filter: &ConnectorReadDynamicFilterSnapshot,
) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
    futures::executor::block_on(std::future::poll_fn(|cx| {
        source.poll_next_batch(cx, max_size, filter)
    }))
}

pub(crate) fn data_files(location: &str) -> Vec<DataFile> {
    [("L", vec![0, 1]), ("M", vec![4, 5]), ("H", vec![7, 9, 10])]
        .into_iter()
        .map(|(name, rows)| {
            let count = rows.len() as u64;
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(format!("{location}/data/{name}.parquet"))
                .file_format(DataFileFormat::Parquet)
                .partition(Struct::empty())
                .record_count(count)
                .file_size_in_bytes(128)
                .value_counts(HashMap::from([(1, count)]))
                .null_value_counts(HashMap::from([(1, 0)]))
                .lower_bounds(HashMap::from([(1, Datum::long(*rows.first().unwrap()))]))
                .upper_bounds(HashMap::from([(1, Datum::long(*rows.last().unwrap()))]))
                .split_offsets(Some(if name == "H" { vec![4, 70] } else { vec![4] }))
                .build()
                .unwrap()
        })
        .collect()
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Selection {
    Extremes,
    Combined,
    Dynamic,
    Middle,
    EveryFile,
    All,
    Gap,
    Empty,
}
pub(crate) const CASES: [Selection; 8] = [
    Selection::Extremes,
    Selection::Combined,
    Selection::Dynamic,
    Selection::Middle,
    Selection::EveryFile,
    Selection::All,
    Selection::Gap,
    Selection::Empty,
];

fn points(values: &[i64]) -> Domain {
    Domain::new(
        ValueSet::of_values(
            ConnectorValueType::BigInt,
            values.iter().copied().map(ConnectorValue::BigInt).collect(),
        )
        .unwrap(),
        false,
    )
}
fn interval(low: Bound, high: Bound) -> Range {
    Range::try_new(ConnectorValueType::BigInt, low, high).unwrap()
}
fn ranges(values: Vec<Range>) -> Domain {
    Domain::new(
        ValueSet::of_ranges(ConnectorValueType::BigInt, values).unwrap(),
        false,
    )
}

impl Selection {
    pub(crate) fn request(
        self,
        adapter: &ReadRuntimeAdapter<IcebergTypedBoundary>,
        session: ConnectorSession,
        table: &IcebergTableHandle,
        snapshot: i64,
    ) -> (
        ConnectorSplitOpenRequest,
        ConnectorReadDynamicFilterSnapshot,
    ) {
        use Bound::{Inclusive, Unbounded};
        use ConnectorValue::BigInt;
        // Every split of this request reads the scan handle's domain.
        assert_eq!(
            table.read_domain().unwrap().endpoint().snapshot_id(),
            snapshot
        );
        let column =
            IcebergColumnHandle::base_column_of(&table.parse_table_schema().unwrap(), 1).unwrap();
        assert_eq!(column.base_column_identity().name(), "id");
        let table = if matches!(self, Self::Combined) {
            let effective = TupleDomain::with_column_domains(BTreeMap::from([(
                column.clone(),
                points(&[1, 5, 9]),
            )]))
            .unwrap();
            let filtered = table
                .apply_filter(&Constraint::of_summary(effective.clone()))
                .unwrap()
                .into_handle();
            assert_eq!(filtered.effective_predicate().unwrap(), effective);
            filtered
        } else {
            assert!(table.effective_predicate().unwrap().is_all());
            table.clone()
        };
        let id = adapter.wrap_column(column);
        let on_id = |domain| {
            TupleDomain::with_column_domains(BTreeMap::from([(id.clone(), domain)])).unwrap()
        };
        let low = interval(Unbounded, Inclusive(BigInt(1)));
        let offer = match self {
            Self::Extremes | Self::Dynamic => on_id(ranges(vec![
                low.clone(),
                interval(Inclusive(BigInt(9)), Unbounded),
            ])),
            Self::Combined | Self::EveryFile => on_id(points(&[1, 4, 9])),
            Self::Middle => on_id(points(&[4])),
            Self::Gap => on_id(points(&[3])),
            Self::All => TupleDomain::all(),
            Self::Empty => TupleDomain::none(),
        };
        let (columns, filter) = if matches!(self, Self::Dynamic) {
            (
                BTreeSet::from([id.clone()]),
                ConnectorReadDynamicFilterSnapshot::new(on_id(ranges(vec![low])), true),
            )
        } else {
            (
                BTreeSet::new(),
                ConnectorReadDynamicFilterSnapshot::all_complete(),
            )
        };
        let request = ConnectorSplitOpenRequest::new(
            session,
            adapter.wrap_table(IcebergRuntimeRelation::Table(table)),
            vec![Assignment::try_new("id", id, ConnectorValueType::BigInt).unwrap()],
            columns,
            ConnectorReadConstraint::of_summary(offer),
        );
        (request, filter)
    }

    pub(crate) fn check(
        self,
        adapter: &ReadRuntimeAdapter<IcebergTypedBoundary>,
        source: &mut dyn ConnectorSplitSource,
        filter: &ConnectorReadDynamicFilterSnapshot,
        location: &str,
    ) {
        let kept: &[&str] = match self {
            Self::Extremes | Self::Combined => &["L", "H"],
            Self::Dynamic => &["L"],
            Self::Middle => &["M"],
            Self::All | Self::EveryFile => &["L", "M", "H"],
            Self::Gap | Self::Empty => &[],
        };
        let mut actual = Vec::new();
        loop {
            let batch = next_batch(source, 1, filter).unwrap();
            let end = batch.no_more_splits();
            for split in batch.into_splits() {
                let IcebergReadSplit::Data(data) = adapter.split(&split).unwrap() else {
                    panic!("expected data split")
                };
                assert_eq!(
                    data.file_statistics_domain().is_all(),
                    !matches!(self, Self::Dynamic)
                );
                actual.push((data.path().to_owned(), data.start(), data.length()));
            }
            if end {
                break;
            }
        }
        let path = |name: &str| format!("{location}/data/{name}.parquet");
        let mut expected = Vec::new();
        for &file in kept {
            if file == "H" {
                expected.extend([(path(file), 4, 66), (path(file), 70, 58)])
            } else {
                expected.push((path(file), 4, 124))
            }
        }
        actual.sort();
        expected.sort();
        assert_eq!(actual, expected, "{self:?}");
        assert_eq!(
            source.profile_snapshot().files_pruned,
            u64::from(matches!(self, Self::Dynamic))
        );
    }
}

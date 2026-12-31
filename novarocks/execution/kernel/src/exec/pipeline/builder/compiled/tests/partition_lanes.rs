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

//! Run the frozen distribution, sort and analytic program through real drivers.
use super::super::{
    family_fixture::{int64_rows, pipeline_ends, run, run_measured},
    window_fixture::{Arg, Call, Key, LaneLayout, Shape, compile, installed_catalog, lane_package},
};
use novarocks_local_program::ProgramNodeKind;
use std::num::NonZeroU64;

#[test]
fn a_single_source_routes_stably_and_counts_full_keys_per_lane() {
    let rows: Vec<_> = [(1, 101), (2, 201), (1, 102), (2, 202), (1, 103), (3, 301)]
        .map(|(key, id)| vec![Some(0), Some(key), Some(id)])
        .into();
    let catalog = installed_catalog();
    let shape = Shape {
        partition: vec![0, 1],
        order: vec![],
        calls: vec![Call::window("row_number", &[])],
    };
    for limit in [None, NonZeroU64::new(2)] {
        // All SQL partitions deliberately land in one destination.
        let package = lane_package(
            &rows,
            3,
            &shape,
            &catalog,
            4,
            None,
            LaneLayout {
                hash: vec![0],
                counter: Some(limit),
                ..Default::default()
            },
        );
        let program = compile(package, &catalog, 4);
        let graph = super::assemble(&program, Default::default(), 4).unwrap();
        let pipeline = graph
            .pipelines
            .iter()
            .find(|p| p.factories.iter().any(|f| f.name() == "ROW_NUMBER"))
            .unwrap();
        assert_eq!(pipeline.dop, 4);
        assert!(
            pipeline.factories[0]
                .name()
                .starts_with("LOCAL_EXCHANGE_SOURCE")
        );
        assert!(graph.pipelines.iter().any(|p| {
            p.dop == 1
                && p.factories
                    .iter()
                    .any(|f| f.name().starts_with("LOCAL_EXCHANGE_SINK"))
        }));
        assert!(super::assemble(&program, Default::default(), 1).is_err());
        let (chunks, operators) = run_measured(&program);
        // The lanes gather for the one root sink. That gather belongs to no
        // plan node, so the counter itself stays the visible end of its lanes.
        let counted = if limit.is_some() { 5 } else { 6 };
        assert_eq!(
            pipeline_ends(&operators),
            [(2, false, counted), (4, true, 6)]
        );
        let actual = int64_rows(&chunks);
        let expected = rows
            .iter()
            .zip([1, 1, 2, 2, 3, 1])
            .filter(|(_, n)| limit.is_none() || *n <= 2)
            .map(|(row, n)| {
                let mut row = row.clone();
                row.push(Some(n));
                row
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
    }
}

#[test]
fn partition_equality_survives_descending_and_permuted_physical_keys() {
    let catalog = installed_catalog();
    let key = |column, ascending| Key {
        column,
        ascending,
        nulls_first: false,
    };
    let shape = Shape {
        partition: vec![0, 1],
        order: vec![key(2, true)],
        calls: vec![Call::window("lag", &[Arg::Column(2)])],
    };
    for (physical_partition, rows) in [
        (
            vec![key(0, true), key(1, false)],
            [(1, 2, 1), (1, 1, 1), (1, 1, 2)],
        ),
        (
            vec![key(1, true), key(0, true)],
            [(2, 1, 1), (1, 2, 1), (1, 2, 2)],
        ),
    ] {
        let rows = rows.map(|(a, b, c)| vec![Some(a), Some(b), Some(c)]);
        let package = lane_package(
            &rows,
            3,
            &shape,
            &catalog,
            1,
            None,
            LaneLayout {
                physical_partition,
                ..Default::default()
            },
        );
        let program = compile(package, &catalog, 1);
        let actual = int64_rows(&run(&program));
        let expected = rows
            .into_iter()
            .zip([None, None, Some(1)])
            .map(|(mut row, lag)| {
                row.push(lag);
                row
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        let analytic = program
            .graph()
            .nodes()
            .iter()
            .find(|n| matches!(n.kind(), ProgramNodeKind::Analytic { .. }))
            .unwrap();
        assert_eq!(analytic.stream().ordering.len(), 3);
    }
}

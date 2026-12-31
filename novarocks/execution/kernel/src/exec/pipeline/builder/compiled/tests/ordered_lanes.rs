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

//! Run frozen lane sorts and ordered merges through real drivers.
use super::super::{
    family_fixture::{
        cell, compile, constant_sources, int64, int64_rows, package, pipeline_ends, run,
        run_measured, values,
    },
    sort_tests::{A_ASC_NULLS_LAST, A_DESC_NULLS_FIRST, Key, sort_expr},
};
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_local_program::LocalProgram;
use novarocks_physical_plan::{
    ConstantPools, FragmentId, LocalExchange, NodeId, OrderingKey, SortMode,
};
use novarocks_scalar_types::EvaluationDemand;
use std::{num::NonZeroU64, sync::Arc};

/// `Values(a, b) -> spread -> Sort(Lanes) by a -> MergeLanes`. Routing by `b`
/// puts rows on every lane, so the merge has real choices to make.
fn program(
    rows: &[(Option<i64>, i64)],
    by_key: bool,
    key: Key,
    limit: Option<NonZeroU64>,
    dop: usize,
) -> Arc<LocalProgram> {
    let sources = constant_sources::Sources::new();
    let mut builder = constant_sources::FragmentBuilder::new(FragmentId::new(62), &sources);
    let [source, spread, sort, merge] = [0, 1, 2, 3].map(NodeId::new);
    let rows = rows
        .iter()
        .map(|(a, b)| vec![cell(*a), cell(Some(*b))])
        .collect::<Vec<_>>();
    let columns = values(&mut builder, source, &[int64(true), int64(false)], &rows);
    let action = if by_key {
        LocalExchange::HashToLanes(Box::from([columns[1]]))
    } else {
        LocalExchange::BatchesToLanes
    };
    builder.add_local_exchange(spread, source, action).unwrap();
    let expr = builder
        .unit(sort)
        .unwrap()
        .add(None, int64(true), ExprKind::input(columns[0]))
        .unwrap();
    let root = builder
        .unit(sort)
        .unwrap()
        .root(expr, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    let order = sort_expr(root, key);
    let keys = Box::from([OrderingKey {
        value: columns[0],
        direction: order.direction,
        null_ordering: order.null_ordering,
    }]);
    builder
        .add_sort(sort, spread, Box::from([order]), SortMode::Lanes)
        .unwrap();
    builder
        .add_local_exchange(merge, sort, LocalExchange::MergeLanes { keys, limit })
        .unwrap();
    compile(
        package(
            builder,
            merge,
            ConstantPools::empty(),
            u32::try_from(dop).unwrap(),
        ),
        dop,
    )
}

fn rows() -> Vec<(Option<i64>, i64)> {
    (0..16)
        .map(|id| ((id % 5 != 0).then_some(id * 7 % 11), id))
        .collect()
}

#[test]
fn every_width_and_spread_returns_the_whole_sorted_input() {
    let rows = rows();
    for (key, descending) in [(A_ASC_NULLS_LAST, false), (A_DESC_NULLS_FIRST, true)] {
        // `None` sorts after every value ascending and before it descending.
        let mut expected = rows.iter().map(|row| row.0).collect::<Vec<_>>();
        expected.sort_by_key(|a| (a.is_none(), *a));
        if descending {
            expected.reverse();
        }
        for (dop, by_key) in [(1, false), (2, false), (2, true), (4, false), (4, true)] {
            let actual = int64_rows(&run(&program(&rows, by_key, key, None, dop)));
            assert_eq!(
                actual.iter().map(|row| row[0]).collect::<Vec<_>>(),
                expected,
                "width {dop}, hash {by_key}"
            );
            let mut ids = actual.iter().map(|row| row[1].unwrap()).collect::<Vec<_>>();
            ids.sort_unstable();
            assert_eq!(ids, (0..16).collect::<Vec<_>>());
        }
    }
}

#[test]
fn lanes_and_their_merge_are_handoffs_before_the_task_output() {
    let program = program(&rows(), false, A_ASC_NULLS_LAST, None, 4);
    let (_, operators) = run_measured(&program);
    assert_eq!(
        pipeline_ends(&operators),
        [(1, true, 16), (3, false, 16), (3, true, 16)]
    );
}

#[test]
fn a_bounded_merge_keeps_the_leading_rows_at_every_width() {
    let rows = rows();
    let mut expected = rows.iter().map(|row| row.0).collect::<Vec<_>>();
    expected.sort_by_key(|a| (a.is_none(), *a));
    expected.truncate(5);
    for dop in [1, 4] {
        let actual = run(&program(
            &rows,
            dop > 1,
            A_ASC_NULLS_LAST,
            NonZeroU64::new(5),
            dop,
        ));
        assert_eq!(
            int64_rows(&actual)
                .iter()
                .map(|row| row[0])
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn empty_lanes_end_the_merge_without_a_row() {
    assert!(int64_rows(&run(&program(&[], true, A_ASC_NULLS_LAST, None, 4))).is_empty());
}

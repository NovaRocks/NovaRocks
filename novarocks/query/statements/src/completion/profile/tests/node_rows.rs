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

//! What each plan node produced, worked out from the pipelines of a Task.
use super::*;
use novarocks_execution_types::OperatorPosition;
use std::collections::BTreeMap;

/// The operators of one pipeline from its source on, as plan node and output.
fn pipeline(id: u64, operators: &[(i32, u64)]) -> Vec<OperatorStats> {
    (0..)
        .zip(operators)
        .map(|(operator_id, &(node, rows))| {
            // The same label everywhere: only the place tells two apart.
            OperatorStats::new(node, SafeDetail::new("operator").unwrap())
                .with_position(OperatorPosition {
                    pipeline_id: id,
                    operator_id,
                })
                .with_output_rows(rows)
        })
        .collect()
}

/// A pipeline whose end only feeds another pipeline of its Task.
fn handing_over(id: u64, operators: &[(i32, u64)]) -> Vec<OperatorStats> {
    let mut rows = pipeline(id, operators);
    let last = rows.pop().unwrap();
    rows.push(last.with_local_handoff(true));
    rows
}

fn reports(tasks: Vec<Vec<Vec<OperatorStats>>>) -> Vec<FinalTaskInfo> {
    (1..)
        .zip(tasks)
        .map(|(task, pipelines)| {
            let mut operators = pipelines.concat();
            // A report orders its operators by node and name, not by place.
            operators.reverse();
            finished_task_info(2, task, operators)
        })
        .collect()
}

fn node_rows(reports: &[FinalTaskInfo]) -> BTreeMap<i32, Option<i64>> {
    let fragment = FragmentId::new(7);
    let mut builder = ProfileTerminalBuilder::new();
    for report in reports {
        builder.apply_report(report, fragment).unwrap();
    }
    collect_per_fragment_actuals(&builder.finish().into_profiles())[&fragment]
        .iter()
        .map(|(&node, metrics)| (node, metrics.reported_output_rows()))
        .collect()
}

fn rows_of(pipelines: Vec<Vec<OperatorStats>>) -> BTreeMap<i32, Option<i64>> {
    node_rows(&reports(vec![pipelines]))
}

fn expect<const N: usize>(rows: [(i32, i64); N]) -> BTreeMap<i32, Option<i64>> {
    rows.map(|(node, rows)| (node, Some(rows))).into()
}

#[test]
fn a_two_stage_aggregation_reports_its_groups_and_not_its_steps() {
    // 120 rows make 12 partial groups and 4 final ones.
    let rows = rows_of(vec![
        handing_over(0, &[(1, 120), (2, 12), (2, 12)]),
        pipeline(4, &[(2, 12), (2, 4), (3, 4)]),
    ]);
    assert_eq!(rows, expect([(1, 120), (2, 4), (3, 4)]));
}

#[test]
fn an_outer_join_counts_matched_and_unmatched_rows_once_behind_its_exchange() {
    // The probe finds 7 matches, and 3 rows of the build side stay alone. Both
    // reach the next node through one local exchange of the join.
    let rows = rows_of(vec![
        handing_over(0, &[(1, 5), (3, 5)]),
        handing_over(4, &[(2, 9), (3, 7), (3, 7)]),
        handing_over(8, &[(3, 3), (3, 3)]),
        handing_over(12, &[(3, 10), (4, 10)]),
        pipeline(16, &[(4, 10), (5, 1)]),
    ]);
    assert_eq!(rows, expect([(1, 5), (2, 9), (3, 10), (4, 10), (5, 1)]));
}

#[test]
fn receivers_of_a_join_a_union_and_a_set_add_nothing_to_their_node() {
    let build_side = vec![
        handing_over(0, &[(1, 50), (3, 50)]),
        pipeline(4, &[(2, 8), (3, 6)]),
    ];
    assert_eq!(rows_of(build_side), expect([(1, 50), (2, 8), (3, 6)]));
    // Without a match the node still says zero, not the 50 it took in.
    let no_match = vec![
        handing_over(0, &[(1, 50), (3, 50)]),
        pipeline(4, &[(2, 8), (3, 0)]),
    ];
    assert_eq!(rows_of(no_match), expect([(1, 50), (2, 8), (3, 0)]));

    let union_all = vec![
        handing_over(0, &[(1, 5), (3, 5), (3, 5)]),
        handing_over(4, &[(2, 6), (3, 6), (3, 6)]),
        pipeline(8, &[(3, 11)]),
    ];
    assert_eq!(rows_of(union_all), expect([(1, 5), (2, 6), (3, 11)]));

    let distinct = vec![
        handing_over(0, &[(1, 5), (3, 5)]),
        handing_over(4, &[(2, 6), (3, 6)]),
        handing_over(8, &[(3, 4), (3, 4)]),
        handing_over(12, &[(3, 0), (3, 0)]),
        pipeline(16, &[(3, 4)]),
    ];
    assert_eq!(rows_of(distinct), expect([(1, 5), (2, 6), (3, 4)]));
}

#[test]
fn the_end_of_a_task_counts_whether_or_not_its_sink_belongs_to_the_node() {
    // The sender of a remote exchange has the node it sends for.
    let sent = vec![pipeline(0, &[(1, 100), (2, 10), (2, 10)])];
    assert_eq!(rows_of(sent), expect([(1, 100), (2, 10)]));
    // The sink of the result has no plan node and leaves no row at all.
    let delivered = vec![pipeline(0, &[(1, 100), (2, 10)])];
    assert_eq!(rows_of(delivered), expect([(1, 100), (2, 10)]));
    // Neither does the gather of several drivers in front of one sink.
    let gathered = vec![
        handing_over(1, &[(1, 100), (1, 100)]),
        pipeline(6, &[(1, 100), (2, 10)]),
    ];
    assert_eq!(rows_of(gathered), expect([(1, 100), (2, 10)]));
}

#[test]
fn tasks_with_different_pipelines_add_up_by_node() {
    let wide = vec![
        handing_over(1, &[(1, 100), (2, 100)]),
        pipeline(6, &[(2, 100), (3, 7)]),
    ];
    let narrow = vec![pipeline(0, &[(1, 20), (3, 2)])];
    let rows = node_rows(&reports(vec![wide, narrow]));
    assert_eq!(rows, expect([(1, 120), (2, 100), (3, 9)]));
}

#[test]
fn a_task_without_a_report_leaves_the_rows_of_the_others() {
    let fragment = FragmentId::new(7);
    let mut builder = ProfileTerminalBuilder::new();
    let [report] = &reports(vec![vec![pipeline(0, &[(1, 20), (2, 3)])]])[..] else {
        unreachable!()
    };
    builder.apply_report(report, fragment).unwrap();
    builder.apply_missing_task_information(fragment, public_task(2, 9));
    let actuals = collect_per_fragment_actuals(&builder.finish().into_profiles());
    assert_eq!(actuals[&fragment][&1].reported_output_rows(), Some(20));
    assert_eq!(actuals[&fragment][&2].reported_output_rows(), Some(3));
}

#[test]
fn a_clipped_report_or_an_unknown_part_makes_the_sum_unknown_instead_of_small() {
    let whole = vec![pipeline(0, &[(1, 20), (2, 3)])];
    let mut tasks = reports(vec![whole.clone(), whole.clone()]);
    // The end of this pipeline is missing, so node 1 may not be its end.
    tasks[1] = FinalTaskInfo::new(tasks[1].key(), pipeline(0, &[(1, 20)]), true);
    assert_eq!(node_rows(&tasks), [(1, None), (2, None)].into());

    let mut unknown = pipeline(0, &[(1, 20)]);
    unknown.push(
        OperatorStats::new(2, SafeDetail::new("operator").unwrap()).with_position(
            OperatorPosition {
                pipeline_id: 0,
                operator_id: 1,
            },
        ),
    );
    let rows = node_rows(&reports(vec![whole, vec![unknown]]));
    assert_eq!(rows, [(1, Some(40)), (2, None)].into());
}

#[test]
fn rows_without_a_place_stand_for_themselves() {
    let loose =
        |rows| OperatorStats::new(1, SafeDetail::new("operator").unwrap()).with_output_rows(rows);
    let rows = rows_of(vec![
        vec![loose(4), loose(5)],
        pipeline(0, &[(1, 1), (2, 6)]),
    ]);
    assert_eq!(rows, expect([(1, 10), (2, 6)]));
}

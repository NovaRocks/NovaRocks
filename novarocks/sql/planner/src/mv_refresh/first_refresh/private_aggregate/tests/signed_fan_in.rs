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

use super::*;
use crate::compiler::SqlMvRelationOccurrenceId;

const FAN_IN: &str = "SELECT region, count(*) AS n, sum(amount) AS total FROM
    (SELECT region, amount FROM ice.db.fact_east
     UNION ALL SELECT region, amount FROM ice.db.fact_west
     UNION ALL SELECT region, amount FROM ice.db.fact) u GROUP BY region";

#[test]
fn private_aggregate_signed_fan_in_reduces_exact_windows_once() {
    let (query, catalog, layout) = fixture_with_sql(FAN_IN);
    assert!(fan_in::private_aggregate_fan_in_incremental_available(
        sql_catalog![Collection, Value, Mv, Aggregate],
        &query,
        &layout
    ));
    let pin = SqlMvSnapshotPin::from_entries_for_tests(&[
        (0, "ice.db.fact_east", 41, "east"),
        (1, "ice.db.fact_west", 71, "west"),
        (2, "ice.db.fact", 81, "last"),
    ])
    .with_captured_sources();
    let mut windows = [
        window(0, "fact_east", 40, 41, true),
        window(1, "fact_west", 70, 71, false),
        window(2, "fact", 80, 81, true),
    ];
    let target = state_target(&catalog);
    let catalog = SqlPlannerTableSnapshot::new(&catalog);
    let analyze = |windows: &[join_delta_source::SqlMvPrivateAggregateSourceWindow]| {
        let artifact = prepare_private_aggregate_state_build(
            sql_catalog![Collection, Value, Mv, Aggregate],
            &query,
            &pin,
            &layout,
            Some("ice"),
            "db",
        )
        .unwrap();
        assert!(artifact.has_exact_aggregate_fan_in);
        super::super::super::analyze_private_aggregate_producer(
            artifact.physical,
            PrivateAggregateComputation::FanInIncremental {
                layout: layout.clone(),
                windows: windows.to_vec(),
                target: target.clone(),
            },
            context(&catalog),
        )
    };

    fn inspect(node: &LogicalPlanNode, scans: &mut Vec<(u32, i64, i64)>, sums: &mut usize) {
        match &node.kind {
            LogicalPlanKind::Scan(scan) => {
                let ScanSource::Sql(source) = &scan.table.source;
                match source.kind {
                    SqlScanKind::Delta {
                        from_snapshot_id,
                        to_snapshot_id,
                    } => scans.push((
                        source.mv_occurrence.unwrap().get(),
                        from_snapshot_id,
                        to_snapshot_id,
                    )),
                    _ => assert_eq!(source.table.table, "state", "only the old T is read"),
                }
            }
            LogicalPlanKind::Aggregate(aggregate) => {
                *sums += aggregate
                    .aggregates
                    .iter()
                    .filter(|call| call.name == "__mv_sum_delta")
                    .count();
            }
            _ => {}
        }
        for child in &node.children {
            inspect(child, scans, sums);
        }
    }
    let mut analyzed = analyze(&windows).unwrap();
    let (mut scans, mut sums) = (Vec::new(), 0);
    inspect(
        analyzed.logical_plan_mut_for_mv_partition_sources(),
        &mut scans,
        &mut sums,
    );
    assert_eq!(scans, [(0, 40, 41), (2, 80, 81)]);
    assert_eq!(sums, 1, "one aggregate combines all changed leaves");
    let optimized = optimize(analyzed);
    crate::planner::optimizer_bridge::to_physical_plan(
        &optimized.optimized_tree,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    windows.swap(0, 1);
    let error = analyze(&windows)
        .err()
        .expect("ordered windows are required");
    assert!(
        error.to_string().contains("exact ordered window"),
        "{error}"
    );
}

fn window(
    occurrence: u32,
    name: &str,
    from: i64,
    to: i64,
    has_delta: bool,
) -> join_delta_source::SqlMvPrivateAggregateSourceWindow {
    join_delta_source::SqlMvPrivateAggregateSourceWindow {
        occurrence: SqlMvRelationOccurrenceId::new(occurrence),
        table: TableIdentity::new("ice", "db", name),
        qualifier: name.into(),
        from_snapshot: from,
        to_snapshot: to,
        has_delta,
        equivalent_context_from: (!has_delta).then_some(from),
    }
}

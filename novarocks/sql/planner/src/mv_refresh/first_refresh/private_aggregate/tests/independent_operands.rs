// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;

#[derive(Default)]
struct DeltaShape {
    delta_scans: usize,
    operand_tags: usize,
    signed_sums: usize,
    signed_decimal_averages: usize,
}

fn inspect(plan: &LogicalPlanNode, shape: &mut DeltaShape) {
    match &plan.kind {
        LogicalPlanKind::Scan(scan) => {
            let ScanSource::Sql(source) = &scan.table.source;
            if matches!(source.kind, SqlScanKind::Delta { .. }) {
                shape.delta_scans += 1;
            }
        }
        LogicalPlanKind::Values(values)
            if values
                .columns
                .first()
                .is_some_and(|column| column.name == "_mv_delta_operand_id") =>
        {
            shape.operand_tags = values.rows.len();
        }
        LogicalPlanKind::Aggregate(aggregate) => {
            for call in &aggregate.aggregates {
                let counter = match call.name.as_str() {
                    "__mv_sum_delta" => &mut shape.signed_sums,
                    "__mv_avg_decimal_delta" => &mut shape.signed_decimal_averages,
                    _ => continue,
                };
                let (arguments, _, _) = call.source.logical_parts().unwrap();
                let [_, weight] = arguments else {
                    panic!("expected one original operand and its signed weight");
                };
                assert!(matches!(weight.kind, ExprKind::Case { .. }));
                assert!(!weight.value_type.nullable());
                *counter += 1;
            }
        }
        _ => {}
    }
    for child in &plan.children {
        inspect(child, shape);
    }
}

#[test]
fn private_aggregate_independent_operands_cancel_per_value_with_one_signed_scan() {
    let (query, catalog, layout) = fixture_with_sql(
        "SELECT region, count(*) AS n, sum(amount) AS amount, sum(fee) AS fees, \
                count(flag) AS known, bool_and(flag) AS all_flags, avg(precise) AS mean \
         FROM ice.db.fact GROUP BY region",
    );
    assert!(
        private_aggregate_plan_availability(
            sql_catalog![Collection, Value, Mv, Aggregate],
            &query,
            &layout
        )
        .can_apply_incremental()
    );
    let artifact = prepare_private_aggregate_state_build(
        sql_catalog![Collection, Value, Mv, Aggregate],
        &query,
        &SqlMvSnapshotPin::default().with_captured_sources(),
        &layout,
        Some("ice"),
        "db",
    )
    .unwrap();
    let target = state_target(&catalog);
    let catalog = SqlPlannerTableSnapshot::new(&catalog);
    let mut analyzed = super::super::super::analyze_private_aggregate_producer(
        artifact.physical,
        PrivateAggregateComputation::Incremental {
            layout,
            source: StateWindow {
                table: TableIdentity::new("ice", "db", "fact"),
                from: 42,
                to: 43,
            },
            target,
        },
        context(&catalog),
    )
    .unwrap();
    let mut shape = DeltaShape::default();
    inspect(
        analyzed.logical_plan_mut_for_mv_partition_sources(),
        &mut shape,
    );
    assert_eq!(shape.delta_scans, 1);
    assert_eq!(shape.operand_tags, 4);
    assert_eq!(shape.signed_sums, 2);
    assert_eq!(shape.signed_decimal_averages, 1);
    optimize(analyzed);
}

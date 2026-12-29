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
use crate::mv_refresh::first_refresh::{
    SqlMvPrivateAggregateSourceWindow, analyze_private_aggregate_state_append_only_extrema,
};
use novarocks_connector_api::connector::{
    ConnectorChangeWindowFacts, ConnectorChangeWindowNegativeWeight,
    ConnectorChangeWindowPartitionImpact, ConnectorChangeWindowVolume,
};

#[test]
fn private_append_extrema_uses_one_signed_window_and_ready_only_witnesses() {
    let (query, catalog, layout) = fixture_with_sql(
        "SELECT region, min(value) AS lo, max(k) AS hi, min(value) AS repeat_lo, sum(amount) AS total \
         FROM ice.db.fact GROUP BY region",
    );
    assert!(private_aggregate_append_only_extrema_available(
        sql_catalog![Collection, Value, Mv, Aggregate],
        &query,
        &layout
    ));
    assert!(
        !private_aggregate_plan_availability(
            sql_catalog![Collection, Value, Mv, Aggregate],
            &query,
            &layout
        )
        .can_apply_incremental()
    );
    let (unproved_query, _, unproved_layout) =
        fixture_with_sql("SELECT max(floating_key) AS hi FROM ice.db.fact");
    assert!(!private_aggregate_append_only_extrema_available(
        sql_catalog![Collection, Value, Mv, Aggregate],
        &unproved_query,
        &unproved_layout,
    ));

    let make_artifact = || {
        prepare_private_aggregate_state_build(
            sql_catalog![Collection, Value, Mv, Aggregate],
            &query,
            &SqlMvSnapshotPin::default().with_captured_sources(),
            &layout,
            Some("ice"),
            "db",
        )
        .unwrap()
    };
    let target = state_target(&catalog);
    let catalog = SqlPlannerTableSnapshot::new(&catalog);
    let source = SqlMvPrivateAggregateSourceWindow {
        occurrence: crate::compiler::SqlMvRelationOccurrenceId::new(9),
        table: TableIdentity::new("ice", "db", "fact"),
        qualifier: "fact".into(),
        from_snapshot: 42,
        to_snapshot: 43,
        has_delta: true,
        equivalent_context_from: None,
    };
    let unknown_negative = ConnectorChangeWindowFacts::Difference {
        negative_weight: ConnectorChangeWindowNegativeWeight::Possible,
        partition_impact: ConnectorChangeWindowPartitionImpact::Unavailable,
        volume: ConnectorChangeWindowVolume {
            source_event_rows_upper_bound: 1,
            source_data_file_bytes: 1,
        },
    };
    assert!(matches!(
        analyze_private_aggregate_state_append_only_extrema(
            make_artifact(),
            &source,
            &unknown_negative,
            &target,
            Vec::new(),
            context(&catalog),
        ),
        Err(SqlCompileError::InvalidRequest(_)),
    ));

    let private = PrivateAggregateComputation::AppendOnlyExtrema {
        layout: layout.clone(),
        source: StateWindow {
            table: source.table,
            from: source.from_snapshot,
            to: source.to_snapshot,
        },
        occurrence: source.occurrence,
        target,
    };
    let mut analyzed = super::super::super::analyze_private_aggregate_producer(
        make_artifact().physical,
        private,
        context(&catalog),
    )
    .unwrap();
    let plan = analyzed.logical_plan_mut_for_mv_partition_sources();
    let mut delta_scans = 0;
    let mut extrema_delta = Vec::new();
    let mut append_apply = Vec::new();
    let mut nodes = vec![&*plan];
    while let Some(node) = nodes.pop() {
        match &node.kind {
            LogicalPlanKind::Scan(scan) => {
                let ScanSource::Sql(bound) = &scan.table.source;
                if let SqlScanKind::Delta {
                    from_snapshot_id,
                    to_snapshot_id,
                } = bound.kind
                {
                    assert_eq!(bound.mv_occurrence, Some(source.occurrence));
                    assert_eq!((from_snapshot_id, to_snapshot_id), (42, 43));
                    delta_scans += 1;
                }
            }
            LogicalPlanKind::Aggregate(aggregate) => {
                extrema_delta.extend(
                    aggregate
                        .aggregates
                        .iter()
                        .map(|call| call.name.as_str())
                        .filter(|name| matches!(*name, "__mv_min_delta" | "__mv_max_delta")),
                );
            }
            LogicalPlanKind::Project(project) => {
                append_apply.extend(project.items.iter().filter_map(|item| {
                    let ExprKind::FunctionCall { binding, .. } = &item.expr.kind else {
                        return None;
                    };
                    let identity = binding.function_id.as_str();
                    matches!(
                        identity,
                        "builtin.scalar/__mv_min_append_apply/v1"
                            | "builtin.scalar/__mv_max_append_apply/v1",
                    )
                    .then_some(identity)
                }));
            }
            _ => {}
        }
        nodes.extend(&node.children);
    }
    extrema_delta.sort_unstable();
    append_apply.sort_unstable();
    assert_eq!(delta_scans, 1);
    assert_eq!(extrema_delta, ["__mv_max_delta", "__mv_min_delta"]);
    assert_eq!(
        append_apply,
        [
            "builtin.scalar/__mv_max_append_apply/v1",
            "builtin.scalar/__mv_min_append_apply/v1",
        ]
    );
    optimize(analyzed);
}

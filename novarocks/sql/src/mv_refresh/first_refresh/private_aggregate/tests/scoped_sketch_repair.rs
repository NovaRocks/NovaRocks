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
use crate::{
    compiler::{ProviderReadRelationNeed, ProviderReadVersionNeed},
    planner::physical::required_repair_scope::RepairStateCheck,
    planning::dml::{DmlStatisticsEvidence, DmlStatisticsSnapshot},
};

#[test]
fn private_scoped_sketch_freezes_both_source_windows_and_its_checked_state() {
    let sql = "SELECT k, approx_distinct(value) AS n FROM ice.db.fact GROUP BY k";
    let (query, catalog, layout) = fixture_with_sql(sql);
    assert!(private_aggregate_scoped_sketch_available(&query, &layout));
    let target = state_target(&catalog);
    let artifact = prepare_private_aggregate_state_build(
        &query,
        &SqlMvSnapshotPin::default().with_captured_sources(),
        &layout,
        Some("ice"),
        "db",
    )
    .unwrap();
    let catalog = SqlPlannerTableSnapshot::new(&catalog);
    let table = TableIdentity::new("ice", "db", "fact");
    let mut ctx = context(&catalog);
    ctx.optimizer_settings.enable_global_runtime_filter = Some(false);
    ctx.optimizer_settings
        .enable_connector_static_predicate_pushdown = Some(false);
    let mut analyzed =
        super::super::super::analyze_original_private_aggregate_input(artifact.physical, ctx)
            .unwrap();
    let control = SqlCompileControl::unbounded();
    let scope = analyzed
        .rewrite_private_scoped_sketch(
            &layout,
            &StateWindow {
                table: table.clone(),
                from: 42,
                to: 43,
            },
            crate::compiler::SqlMvRelationOccurrenceId::new(9),
            None,
            &target,
            &control,
        )
        .unwrap();
    let [RepairStateCheck::Sketch(checked_state)] = scope.producer_checked_states.as_ref() else {
        panic!("expected the exact checked sketch materialization");
    };
    let outputs =
        crate::planner::plan_output_columns(analyzed.logical_plan_mut_for_mv_partition_sources())
            .unwrap();
    assert!(ImvActionColumn::declared(&outputs).unwrap().is_some());
    let durable = outputs
        .iter()
        .filter(|column| !column.is_internal)
        .collect::<Vec<_>>();
    assert_eq!(durable.len(), layout.state_columns.len());
    for (actual, expected) in durable.into_iter().zip(&layout.state_columns) {
        assert_eq!(actual.name, expected.ddl.name);
        assert_eq!(actual.value_type, expected.value_type);
    }
    let evidence = DmlStatisticsSnapshot::from_evidence([DmlStatisticsEvidence::Missing {
        binding: crate::compiler::mv_rewrite::test_target_binding(),
        label: "ice.db.fact".into(),
        reason: "fixture has no provider statistics".into(),
    }]);
    let optimized = SqlCompiler::optimize(SqlOptimizeRequest::new(
        analyzed,
        &evidence,
        control.clone(),
    ))
    .unwrap()
    .into_optimized_output()
    .unwrap();
    let mut physical =
        crate::planner::optimizer_bridge::to_physical_plan(&optimized.optimized_tree).unwrap();
    scope.prepare_singleton(&mut physical, &control).unwrap();
    let effects = crate::analysis::scalar_effects::ScalarEffectQuery {
        functions: Some(optimized.function_catalog.as_ref()),
        control: &control,
    };
    let (physical, needs) =
        crate::compiler::collect_provider_needs(physical, 0, false, None, &effects).unwrap();
    let proof = scope.validate(&physical, &control).unwrap();
    let locked_to = needs
        .iter()
        .find(|need| {
            matches!(need.relation(),
                ProviderReadRelationNeed::FrozenInputSet {
                    relation, version: ProviderReadVersionNeed::Snapshot(43),
                } if relation == &table
            )
        })
        .unwrap();
    assert_eq!(proof.scans[0].scan_occurrence, locked_to.occurrence());
    assert!(needs.iter().any(|need| matches!(need.relation(),
        ProviderReadRelationNeed::Delta { relation, from_snapshot_id: 42, to_snapshot_id: 43 }
            if relation == &table
    )));
    let mut incorrect = scope.clone();
    incorrect.producer_checked_states = Box::new([RepairStateCheck::Min(*checked_state)]);
    assert!(incorrect.validate(&physical, &control).is_err());
}

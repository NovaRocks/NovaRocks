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
    compiler::{ConnectorReadRelationNeed, ConnectorReadVersionNeed},
    planner::physical::required_repair_scope::RepairStateCheck,
    planning::dml::{DmlStatisticsEvidence, DmlStatisticsSnapshot},
};

#[test]
fn private_scoped_extrema_replays_signed_apply_and_the_required_to_probe() {
    for sql in [
        "SELECT k, min(value) AS low FROM ice.db.fact GROUP BY k",
        "SELECT max(value) AS high FROM ice.db.fact",
        "SELECT k, min(value) AS low, max(value) AS high FROM ice.db.fact GROUP BY k",
        "SELECT k, min(value) AS low, max(integer_key) AS high, min(value) AS repeated FROM ice.db.fact GROUP BY k",
    ] {
        let (query, catalog, layout) = fixture_with_sql(sql);
        assert!(private_aggregate_scoped_extrema_available(
            sql_catalog![Collection, Value, Mv, Aggregate],
            &query,
            &layout
        ));
        let target = state_target(&catalog);
        let artifact = prepare_private_aggregate_state_build(
            sql_catalog![Collection, Value, Mv, Aggregate],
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
            .rewrite_private_scoped_extrema(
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
        let call_count = layout.relations[0].calls.len();
        assert_eq!(scope.producer_checked_states.len(), call_count);
        let outputs = crate::planner::plan_output_columns(
            analyzed.logical_plan_mut_for_mv_partition_sources(),
        )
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
            reason: "fixture has no connector statistics".into(),
        }]);
        let optimized = SqlCompiler::optimize(SqlOptimizeRequest::new(
            analyzed,
            &evidence,
            OptimizerWorkerCount::UNKNOWN,
            control.clone(),
        ))
        .unwrap()
        .into_optimized_output()
        .unwrap();
        let mut physical = crate::planner::optimizer_bridge::to_physical_plan(
            &optimized.optimized_tree,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        scope.prepare_singleton(&mut physical, &control).unwrap();
        let effects = crate::analysis::scalar_effects::ScalarEffectQuery {
            functions: Some(optimized.function_catalog.as_ref()),
            control: &control,
        };
        let (physical, needs) = crate::compiler::collect_connector_needs(
            physical,
            0,
            &crate::optimizer::options::SessionOptimizerSettings {
                enable_connector_static_predicate_pushdown: Some(false),
                ..Default::default()
            },
            &effects,
        )
        .unwrap();
        let proof = scope.validate(&physical, &control).unwrap();
        assert!(matches!(
            &proof.join.kind,
            crate::planner::physical::PhysicalPlanKind::HashJoin(join)
                if join.output_hash_keys.is_none()
        ));
        let locked_to = needs
            .iter()
            .find(|need| {
                matches!(need.relation(),
                    ConnectorReadRelationNeed::FrozenInputSet {
                        relation, version: ConnectorReadVersionNeed::Snapshot(43),
                    } if relation == &table
                )
            })
            .unwrap();
        assert_eq!(proof.scans[0].scan_occurrence, locked_to.occurrence());
        assert!(needs.iter().any(|need| matches!(need.relation(),
            ConnectorReadRelationNeed::Delta { relation, from_snapshot_id: 42, to_snapshot_id: 43 }
                if relation == &table
        )));
        let mut incorrect = scope.clone();
        let changed = incorrect.producer_checked_states.last_mut().unwrap();
        *changed = match *changed {
            RepairStateCheck::Min(column) => RepairStateCheck::Max(column),
            RepairStateCheck::Max(column) => RepairStateCheck::Min(column),
            _ => panic!("expected the original direction of a signed extremum"),
        };
        assert!(incorrect.validate(&physical, &control).is_err());
    }
}

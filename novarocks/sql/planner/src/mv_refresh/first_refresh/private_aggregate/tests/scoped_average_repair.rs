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
    planning::dml::{DmlStatisticsEvidence, DmlStatisticsSnapshot},
};

#[test]
fn private_scoped_bigint_average_replays_required_to_with_optional_filters_off() {
    for sql in [
        "SELECT k, avg(value) AS mean FROM ice.db.fact GROUP BY k",
        "SELECT region, avg(value) AS mean FROM ice.db.fact GROUP BY region",
        "SELECT avg(value) AS mean FROM ice.db.fact",
    ] {
        let (query, catalog, layout) = fixture_with_sql(sql);
        assert_eq!(
            private_aggregate_scoped_bigint_average_operand_column(
                sql_catalog![Numeric, Value, Mv, Aggregate],
                &query,
                &layout
            )
            .unwrap()
            .value,
            "value"
        );
        let target = state_target(&catalog);
        let artifact = prepare_private_aggregate_state_build(
            sql_catalog![Numeric, Value, Mv, Aggregate],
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
            .rewrite_private_scoped_bigint_average(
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
            scope.producer_checked_states.as_ref(),
            [crate::planner::physical::required_repair_scope::RepairStateCheck::BigintAverage(_)]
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
    }
}

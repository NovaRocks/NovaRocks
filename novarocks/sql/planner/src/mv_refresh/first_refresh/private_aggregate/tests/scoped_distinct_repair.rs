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
    planner::physical::{JoinDistribution, JoinExecutionMode, PhysicalPlanKind, PhysicalPlanNode},
    planning::dml::{DmlStatisticsEvidence, DmlStatisticsSnapshot},
};

fn assert_singleton_hash_join(node: &PhysicalPlanNode) {
    let PhysicalPlanKind::HashJoin(join) = &node.kind else {
        panic!("expected a scope hash join");
    };
    assert_eq!(join.distribution, JoinDistribution::Singleton);
    assert_eq!(join.execution_mode, Some(JoinExecutionMode::Singleton));
    assert_eq!(join.output_hash_keys, None);
    assert_eq!(
        join.build_side,
        crate::planner::physical::PhysicalHashJoinBuildSide::Right
    );
}

fn build_scope_from_the_left(node: &mut PhysicalPlanNode) -> usize {
    let mut changed = 0;
    if let PhysicalPlanKind::HashJoin(join) = &mut node.kind
        && join.join_type == crate::common::JoinKind::LeftSemi
    {
        join.build_side = crate::planner::physical::PhysicalHashJoinBuildSide::Left;
        changed = 1;
    }
    changed
        + node
            .children
            .iter_mut()
            .map(build_scope_from_the_left)
            .sum::<usize>()
}

#[test]
fn private_distinct_repair_prices_a_direct_bound_shape_only() {
    let (query, _, layout) =
        fixture_with_sql(r#"SELECT k, count(DISTINCT "value") AS n FROM ice.db.fact GROUP BY k"#);
    let operand =
        private_aggregate_distinct_repair_operand_column(sql_catalog![Aggregate], &query, &layout)
            .unwrap();
    assert_eq!(operand.value, "value");
    assert!(operand.quoted);
    for sql in [
        "SELECT k, count(DISTINCT value) AS n FROM ice.db.fact WHERE false GROUP BY k",
        "SELECT k, count(DISTINCT value + 1) AS n FROM ice.db.fact GROUP BY k",
        "SELECT k + 1 AS x, count(DISTINCT value) AS n FROM ice.db.fact GROUP BY k + 1",
    ] {
        let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        assert!(!private_aggregate_distinct_repair_available(
            sql_catalog![Aggregate],
            &query,
            &layout
        ));
    }
}

#[test]
fn private_distinct_repair_optimizes_one_exact_gated_to_occurrence() {
    for (sql, optional_filters, slice) in [
        (
            "SELECT k, count(DISTINCT value) AS n FROM ice.db.fact GROUP BY k",
            true,
            false,
        ),
        (
            "SELECT k, count(DISTINCT value) AS n FROM ice.db.fact GROUP BY k",
            false,
            true,
        ),
        (
            "SELECT integer_key, count(DISTINCT value) AS n FROM ice.db.fact GROUP BY integer_key",
            false,
            true,
        ),
        (
            "SELECT count(DISTINCT value) AS n FROM ice.db.fact",
            false,
            false,
        ),
    ] {
        let (query, catalog, layout) = fixture_with_sql(sql);
        assert!(private_aggregate_distinct_repair_available(
            sql_catalog![Value, Mv, Aggregate],
            &query,
            &layout
        ));
        let artifact = prepare_private_aggregate_state_build(
            sql_catalog![Value, Mv, Aggregate],
            &query,
            &SqlMvSnapshotPin::default().with_captured_sources(),
            &layout,
            Some("ice"),
            "db",
        )
        .unwrap();
        let target = state_target(&catalog);
        let catalog = SqlPlannerTableSnapshot::new(&catalog);
        let table = TableIdentity::new("ice", "db", "fact");
        let occurrence = crate::compiler::SqlMvRelationOccurrenceId::new(9);
        let original_binding = crate::compiler::mv_rewrite::test_target_binding();
        let slice_binding = crate::binding::SqlTableBindingId::new_for_test(2);
        let sliced_to = slice.then(|| {
            crate::mv_refresh::first_refresh::SqlMvPartitionSourceBinding::new(
                occurrence,
                table.clone(),
                "fact".into(),
                43,
                slice_binding,
            )
        });
        let mut analyze_context = context(&catalog);
        analyze_context
            .optimizer_settings
            .enable_global_runtime_filter = Some(optional_filters);
        analyze_context
            .optimizer_settings
            .enable_connector_static_predicate_pushdown = Some(optional_filters);
        let mut analyzed = super::super::super::analyze_original_private_aggregate_input(
            artifact.physical,
            analyze_context,
        )
        .unwrap();
        let control = SqlCompileControl::unbounded();
        let scope = analyzed
            .rewrite_private_distinct_repair(
                &layout,
                &StateWindow {
                    table: table.clone(),
                    from: 42,
                    to: 43,
                },
                occurrence,
                sliced_to.as_ref(),
                &target,
                &control,
            )
            .unwrap();
        let statistics = DmlStatisticsSnapshot::from_evidence(
            [original_binding, slice_binding]
                .into_iter()
                .map(|binding| DmlStatisticsEvidence::Missing {
                    binding,
                    label: "ice.db.fact".into(),
                    reason: "fixture has no connector statistics".into(),
                }),
        );
        let optimized = SqlCompiler::optimize(SqlOptimizeRequest::new(
            analyzed,
            &statistics,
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
        // The cheaper side may be the preserved one. The scope still reads R
        // as the right build.
        assert_eq!(build_scope_from_the_left(&mut physical), 1);
        scope.prepare_singleton(&mut physical, &control).unwrap();
        let effects = crate::analysis::scalar_effects::ScalarEffectQuery {
            functions: Some(optimized.function_catalog.as_ref()),
            control: &control,
        };
        let (physical, needs) = crate::compiler::collect_connector_needs(
            physical,
            0,
            &crate::optimizer::options::SessionOptimizerSettings {
                enable_connector_static_predicate_pushdown: Some(optional_filters),
                ..Default::default()
            },
            &effects,
        )
        .unwrap();
        let verified = scope.validate(&physical, &control).unwrap();
        let [to] = needs
            .iter()
            .filter(|need| matches!(need.relation(),
                ConnectorReadRelationNeed::FrozenInputSet { relation, version: ConnectorReadVersionNeed::Snapshot(43) }
                    if relation == &table))
            .collect::<Vec<_>>()[..]
        else {
            panic!("expected a single exact original pinned To read");
        };
        assert_eq!(verified.scans[0].scan_occurrence, to.occurrence());
        assert_eq!(
            to.binding(),
            if slice {
                slice_binding
            } else {
                original_binding
            }
        );
        assert_singleton_hash_join(verified.join);
        let [delta] = needs
            .iter()
            .filter(|need| matches!(need.relation(),
                ConnectorReadRelationNeed::Delta { relation, from_snapshot_id: 42, to_snapshot_id: 43 }
                    if relation == &table))
            .collect::<Vec<_>>()[..]
        else {
            panic!("expected a single original signed Delta read");
        };
        assert_eq!(delta.binding(), original_binding);
        let mut wrong_to_binding = scope.clone();
        wrong_to_binding.probe_reads[0].binding = if slice {
            original_binding
        } else {
            slice_binding
        };
        assert!(wrong_to_binding.validate(&physical, &control).is_err());
        for invalid_to in [41, 44] {
            let mut invalid = scope.clone();
            invalid.probe_reads[0].kind = SqlScanKind::FrozenInputSet {
                version: SqlTableVersionSelector::Snapshot(invalid_to),
            };
            assert!(invalid.validate(&physical, &control).is_err());
        }
    }
}

#[test]
fn private_distinct_join_repair_replays_two_independent_aliased_to_reads() {
    use crate::compiler::SqlMvRelationOccurrenceId;
    use crate::mv_refresh::first_refresh::{
        SqlMvPrivateAggregateSourceWindow, private_aggregate_distinct_join_repair_operand,
    };

    for (sql, both_change, hash_probe) in [
        (
            r#"SELECT a.k, count(DISTINCT b."value") AS n
               FROM ice.db.fact a INNER JOIN ice.db.fact b ON a.k = b.k
               GROUP BY a.k"#,
            false,
            true,
        ),
        (
            r#"SELECT a.k, count(DISTINCT b."value") AS n
               FROM ice.db.fact a CROSS JOIN ice.db.fact b GROUP BY a.k"#,
            true,
            false,
        ),
    ] {
        let (query, catalog, layout) = fixture_with_sql(sql);
        let (operand, field) = private_aggregate_distinct_join_repair_operand(
            sql_catalog![Value, Mv, Aggregate],
            &query,
            &layout,
        )
        .unwrap();
        assert_eq!(operand, 1);
        assert_eq!(field.value, "value");
        assert!(field.quoted);
        let artifact = prepare_private_aggregate_state_build(
            sql_catalog![Value, Mv, Aggregate],
            &query,
            &SqlMvSnapshotPin::default().with_captured_sources(),
            &layout,
            Some("ice"),
            "db",
        )
        .unwrap();
        let target = state_target(&catalog);
        let catalog = SqlPlannerTableSnapshot::new(&catalog);
        let table = TableIdentity::new("ice", "db", "fact");
        let windows = [
            SqlMvPrivateAggregateSourceWindow {
                occurrence: SqlMvRelationOccurrenceId::new(9),
                table: table.clone(),
                qualifier: "a".to_owned(),
                from_snapshot: 42,
                to_snapshot: 43,
                has_delta: true,
                equivalent_context_from: None,
            },
            SqlMvPrivateAggregateSourceWindow {
                occurrence: SqlMvRelationOccurrenceId::new(10),
                table: table.clone(),
                qualifier: "b".to_owned(),
                from_snapshot: 42,
                to_snapshot: 43,
                has_delta: both_change,
                equivalent_context_from: (!both_change).then_some(42),
            },
        ];
        let mut input = context(&catalog);
        input.optimizer_settings.enable_global_runtime_filter = Some(false);
        let mut analyzed =
            super::super::super::analyze_original_private_aggregate_input(artifact.physical, input)
                .unwrap();
        let control = SqlCompileControl::unbounded();
        let scope = analyzed
            .rewrite_private_distinct_repair_source(
                &layout,
                DistinctRepairSource::Join(&windows),
                &target,
                &control,
            )
            .unwrap();
        let optimized = optimize(analyzed);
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
        let verified = scope.validate(&physical, &control).unwrap();
        assert_eq!(verified.scans.len(), 2);
        assert_singleton_hash_join(verified.join);
        if hash_probe {
            let mut probe = &verified.join.children[0];
            while let [child] = probe.children.as_slice() {
                probe = child;
            }
            assert_singleton_hash_join(probe);
        }
        assert_ne!(
            verified.scans[0].scan_occurrence,
            verified.scans[1].scan_occurrence
        );
        let to_needs = needs
            .iter()
            .filter(|need| {
                matches!(
                    need.relation(),
                    ConnectorReadRelationNeed::FrozenInputSet {
                        relation, version: ConnectorReadVersionNeed::Snapshot(43)
                    } if relation == &table
                )
            })
            .count();
        // One signed branch also needs a To context from the same table and
        // snapshot. It must have a different connector read occurrence.
        assert_eq!(to_needs, 3);
        let mut transposed = scope.clone();
        transposed.probe_reads.swap(0, 1);
        assert!(transposed.validate(&physical, &control).is_err());
        let mut missing_context = scope.clone();
        let shortened = &missing_context.checked_reads[..missing_context.checked_reads.len() - 1];
        missing_context.checked_reads = shortened.into();
        assert!(missing_context.validate(&physical, &control).is_err());
    }
}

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

//! Inspect filter intents, original comparison ordinals and probe sites before lowering.

use super::*;
use crate::analysis::{ExprKind, ProjectItem, SortItem, TypedExpr};
use crate::column_id::ColumnId;
use crate::common::{BinOp, JoinKind, OutputColumn};
use crate::optimizer::options::SessionOptimizerSettings;
use crate::planner::payload::{PlanProjectNode, PlanValuesNode};
use crate::planner::physical::{
    HashSource, JoinDistribution, JoinExecutionMode, PhysicalHashJoinEqCondition,
    PhysicalHashJoinNode, PhysicalPlanKind, PhysicalPlanStats, PlannerColumnStatistic,
    PlannerConfidence, RedistributeMode, RedistributeNode,
};
use arrow::datatypes::DataType;
use std::collections::HashMap;

fn placement_work() -> CompileCheckpoints<'static> {
    CompileCheckpoints::try_new(
        crate::optimizer::test_optimizer_control(),
        CompilePhase::Validate,
    )
    .unwrap()
}

#[test]
fn placement_observes_refusal_on_a_plan_without_scalar_evaluation() {
    use novarocks_scalar_types::{CompileControlError, PureCompileControl};

    struct Stop;
    impl PureCompileControl for Stop {
        fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            if units == 0 {
                Ok(())
            } else {
                Err(CompileControlError::DeadlineExceeded)
            }
        }
    }

    let effects = ScalarEffectQuery {
        control: &Stop,
        ..test_effect_query()
    };
    let mut plan = leaf(vec![out_col(1, "key")]);
    // The interrupted step still reaches the observer of the statement.
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    let control =
        SqlCompileControl::unbounded().with_rule_statistics_observer(Arc::new(move |statistics| {
            let step = statistics.get(RUNTIME_FILTER_RULE).unwrap();
            let counts = (step.checks, step.applied, step.failures);
            sink.lock().unwrap().push(counts);
        }));
    let settings = SessionOptimizerSettings::default();
    assert!(matches!(
        place_runtime_filters_for_compiled(&mut plan, &settings, &effects, &control),
        Err(SqlCompileError::DeadlineExceeded)
    ));
    assert_eq!(*seen.lock().unwrap(), [(1, 0, 0)]);
}

#[test]
fn rf_sides_match_join_semantics() {
    use PhysicalHashJoinBuildSide::{Left, Right};
    // Whether the build keys may filter the probe, for a left and right build.
    for (kind, from_left, from_right) in [
        (JoinKind::Inner, true, true),
        (JoinKind::LeftSemi, true, true),
        (JoinKind::RightSemi, true, true),
        (JoinKind::LeftOuter, true, false),
        (JoinKind::RightOuter, false, true),
        (JoinKind::LeftAnti, true, false),
        (JoinKind::RightAnti, false, true),
        (JoinKind::FullOuter, false, false),
        (JoinKind::NullAwareLeftAnti, false, false),
        (
            JoinKind::LeftMark {
                nullable: true,
                mark: ColumnId::new_for_test(9),
            },
            false,
            false,
        ),
        (
            JoinKind::LeftMark {
                nullable: false,
                mark: ColumnId::new_for_test(9),
            },
            false,
            false,
        ),
        (JoinKind::Cross, false, false),
    ] {
        let sides = |build_child| JoinRfSides {
            probe_child: 1 - build_child,
            build_child,
        };
        assert_eq!(
            rf_sides_for_join(kind, Left),
            from_left.then_some(sides(0)),
            "{kind:?}"
        );
        assert_eq!(
            rf_sides_for_join(kind, Right),
            from_right.then_some(sides(1)),
            "{kind:?}"
        );
    }
}

#[test]
fn right_outer_left_build_never_filters_the_preserved_probe() {
    for null_safe in [false, true] {
        for (build_side, expected_filters) in [
            (PhysicalHashJoinBuildSide::Left, 0),
            (PhysicalHashJoinBuildSide::Right, 1),
        ] {
            let mut join = hash_join_node(
                JoinKind::RightOuter,
                JoinDistribution::Shuffle,
                Some(JoinExecutionMode::Partitioned),
                vec![eq_cond(
                    col_ref(1, "target_key"),
                    col_ref(2, "source_key"),
                    null_safe,
                )],
                vec![
                    leaf(vec![out_col(1, "target_key")]),
                    leaf(vec![out_col(2, "source_key")]),
                ],
                stats_with_columns(10.0, &[(1, 8.0), (2, 8.0)]),
            );
            let PhysicalPlanKind::HashJoin(hash) = &mut join.kind else {
                unreachable!()
            };
            hash.build_side = build_side;
            let mut next_filter_id = 0;
            let mut config = permissive_config(1024);
            config.probe_min_selectivity = 0.0;
            place_node(&mut join, &config, &mut next_filter_id);
            assert_eq!(
                expect_hash_join(&join).build_runtime_filters.len(),
                expected_filters
            );
            assert!(join.children[1].probe_runtime_filters.is_empty());
            assert_eq!(
                join.children[0].probe_runtime_filters.len(),
                expected_filters
            );
            assert_eq!(next_filter_id, expected_filters as i32);
        }
    }
}

#[test]
fn cross_exchange_mode_maps_distribution() {
    assert_eq!(
        CrossExchangeMode::from(&JoinDistribution::Broadcast),
        CrossExchangeMode::Unconditional
    );
    assert_eq!(
        CrossExchangeMode::from(&JoinDistribution::Shuffle),
        CrossExchangeMode::KeyAligned
    );
    assert_eq!(
        CrossExchangeMode::from(&JoinDistribution::Colocate),
        CrossExchangeMode::KeyAligned
    );
    assert_eq!(
        CrossExchangeMode::from(&JoinDistribution::Unknown),
        CrossExchangeMode::Disabled
    );
}

#[test]
fn build_gate_rejects_oversized_shuffle_build() {
    assert!(!build_gate_passes(&JoinDistribution::Shuffle, 200.0, 100.0));
    assert!(build_gate_passes(&JoinDistribution::Shuffle, 50.0, 100.0));
    assert!(build_gate_passes(
        &JoinDistribution::Broadcast,
        200.0,
        100.0
    ));
}

#[test]
fn probe_gate_matches_local_and_selectivity_thresholds() {
    assert!(probe_gate_passes(true, 1_000.0, 1.0, 10.0, 10.0, 0.5));
    assert!(probe_gate_passes(false, 5.0, 1.0, 10.0, 10.0, 0.5));
    assert!(!probe_gate_passes(false, 20.0, 5.0, 10.0, 10.0, 0.5));
    assert!(probe_gate_passes(false, 20.0, 100.0, 10.0, 10.0, 0.5));
}

#[test]
fn walk_plan_mut_visits_descendants_before_parent() {
    let mut root = values_node(
        1.0,
        vec![
            values_node(2.0, vec![values_node(3.0, vec![])]),
            values_node(4.0, vec![]),
        ],
    );
    let mut visited = Vec::new();

    walk_plan_mut(&mut root, &mut |node| {
        visited.push(node.stats.output_row_count as i32);
        Ok(())
    })
    .unwrap();

    assert_eq!(visited, vec![3, 2, 4, 1]);
}

#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "optimizer output must not carry runtime filters")]
fn guard_rejects_preexisting_runtime_filter_intents() {
    let mut join = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Broadcast,
        Some(JoinExecutionMode::Broadcast),
        vec![eq_cond(col_ref(1, "a"), col_ref(2, "b"), false)],
        vec![leaf(vec![out_col(1, "a")]), leaf(vec![out_col(2, "b")])],
        stats_with_columns(10.0, &[(1, 8.0), (2, 8.0)]),
    );
    let PhysicalPlanKind::HashJoin(join_kind) = &mut join.kind else {
        panic!("expected hash join");
    };
    join_kind
        .build_runtime_filters
        .push(RuntimeFilterBuildIntent {
            filter_id: 99,
            build_expr: col_ref(2, "b"),
            probe_expr: col_ref(1, "a"),
            expr_order: 0,
            null_semantics: NullSemantics::NeverMatches,
        });
    join.children[0]
        .probe_runtime_filters
        .push(RuntimeFilterProbeIntent {
            filter_id: 100,
            probe_expr: col_ref(1, "a"),
        });

    place_runtime_filters(&mut join, &SessionOptimizerSettings::default());
}

#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "optimizer output must not carry runtime filters")]
fn guard_rejects_preexisting_runtime_filter_intents_when_rule_disabled() {
    let settings = SessionOptimizerSettings {
        disabled_rules: vec![RUNTIME_FILTER_RULE.to_string()],
        ..Default::default()
    };
    let mut join = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Broadcast,
        Some(JoinExecutionMode::Broadcast),
        vec![eq_cond(col_ref(1, "a"), col_ref(2, "b"), false)],
        vec![leaf(vec![out_col(1, "a")]), leaf(vec![out_col(2, "b")])],
        stats_with_columns(10.0, &[(1, 8.0), (2, 8.0)]),
    );
    let PhysicalPlanKind::HashJoin(join_kind) = &mut join.kind else {
        panic!("expected hash join");
    };
    join_kind
        .build_runtime_filters
        .push(RuntimeFilterBuildIntent {
            filter_id: 99,
            build_expr: col_ref(2, "b"),
            probe_expr: col_ref(1, "a"),
            expr_order: 0,
            null_semantics: NullSemantics::NeverMatches,
        });

    place_runtime_filters(&mut join, &settings);
}

#[test]
fn config_reads_defaults_when_session_unset() {
    let cfg = RuntimeFilterPlacementConfig::from_session(&SessionOptimizerSettings::default());
    assert!(cfg.enabled);
    assert_eq!(cfg.build_max_bytes, 64 * 1024 * 1024);
    assert_eq!(cfg.build_min_bytes, 128 * 1024);
    assert_eq!(cfg.probe_min_bytes, 100 * 1024);
    assert_eq!(cfg.probe_min_selectivity, 0.5);
    assert_eq!(cfg.max_count, 1024);
    assert!(cfg.allow_cross_exchange);
}

#[test]
fn config_disabled_when_rule_in_disabled_set() {
    let settings = SessionOptimizerSettings {
        enable_global_runtime_filter: Some(true),
        disabled_rules: vec![RUNTIME_FILTER_RULE.to_string()],
        ..SessionOptimizerSettings::default()
    };
    let cfg = RuntimeFilterPlacementConfig::from_session(&settings);
    assert!(!cfg.enabled);
}

#[test]
fn global_runtime_filter_session_toggle_controls_placement() {
    fn candidate_join() -> PhysicalPlanNode {
        hash_join_node(
            JoinKind::Inner,
            JoinDistribution::Broadcast,
            Some(JoinExecutionMode::Broadcast),
            vec![eq_cond(
                col_ref(1, "probe_key"),
                col_ref(2, "build_key"),
                false,
            )],
            vec![
                leaf(vec![out_col(1, "probe_key")]),
                leaf(vec![out_col(2, "build_key")]),
            ],
            stats_with_columns(10.0, &[(1, 8.0), (2, 8.0)]),
        )
    }

    let disabled = SessionOptimizerSettings {
        enable_global_runtime_filter: Some(false),
        ..SessionOptimizerSettings::default()
    };
    let mut disabled_join = candidate_join();
    place_runtime_filters(&mut disabled_join, &disabled);
    assert!(
        expect_hash_join(&disabled_join)
            .build_runtime_filters
            .is_empty()
    );
    assert!(
        disabled_join
            .children
            .iter()
            .all(|child| child.probe_runtime_filters.is_empty())
    );

    let enabled = SessionOptimizerSettings {
        enable_global_runtime_filter: Some(true),
        ..SessionOptimizerSettings::default()
    };
    let mut enabled_join = candidate_join();
    place_runtime_filters(&mut enabled_join, &enabled);
    assert_eq!(
        expect_hash_join(&enabled_join).build_runtime_filters.len(),
        1
    );
    assert_probe_filter(&enabled_join.children[0], 0, 1);
}

#[test]
fn config_reads_session_overrides() {
    let settings = SessionOptimizerSettings {
        rf_build_max_bytes: Some(11),
        rf_build_min_bytes: Some(22),
        rf_probe_min_bytes: Some(33),
        rf_probe_min_selectivity: Some(0.25),
        allow_cross_exchange_rf: Some(false),
        ..SessionOptimizerSettings::default()
    };
    let cfg = RuntimeFilterPlacementConfig::from_session(&settings);

    assert!(cfg.enabled);
    assert_eq!(cfg.build_max_bytes, 11);
    assert_eq!(cfg.build_min_bytes, 22);
    assert_eq!(cfg.probe_min_bytes, 33);
    assert_eq!(cfg.probe_min_selectivity, 0.25);
    assert_eq!(cfg.max_count, 1024);
    assert!(!cfg.allow_cross_exchange);
}

#[test]
fn stats_size_uses_row_count_times_avg_width() {
    let stats = stats_with_columns(10.0, &[(1, 4.0)]);

    assert_eq!(stats_compute_size(&stats), 40.0);
    assert_eq!(
        stats_compute_size_for_columns(&stats, &[ColumnId::new_for_test(1)]),
        40.0
    );

    let empty = stats_with_columns(2.0, &[]);

    assert_eq!(stats_compute_size(&empty), 16.0);
    assert_eq!(stats_compute_size_for_columns(&empty, &[]), 16.0);
}

#[test]
fn stats_size_for_columns_matches_optimizer_safe_size_edges() {
    let invalid_stats = stats_with_columns(f64::NAN, &[(1, f64::NAN)]);

    assert_eq!(
        stats_compute_size_for_columns(&invalid_stats, &[ColumnId::new_for_test(1)]),
        8.0
    );
    assert_eq!(stats_compute_size_for_columns(&invalid_stats, &[]), 8.0);

    let infinite_row_stats = stats_with_columns(f64::INFINITY, &[(1, 4.0)]);

    assert_eq!(
        stats_compute_size_for_columns(&infinite_row_stats, &[ColumnId::new_for_test(1)]),
        MAX_FINITE_SIZE
    );
    assert_eq!(
        stats_compute_size_for_columns(&infinite_row_stats, &[]),
        MAX_FINITE_SIZE
    );

    let infinite_width_stats = stats_with_columns(10.0, &[(1, f64::INFINITY)]);

    assert_eq!(
        stats_compute_size_for_columns(&infinite_width_stats, &[ColumnId::new_for_test(1)]),
        MAX_FINITE_SIZE
    );
    assert_eq!(
        stats_compute_size_for_columns(&infinite_width_stats, &[]),
        MAX_FINITE_SIZE
    );

    let overflow_stats = stats_with_columns(1.0e299, &[(1, 1.0e10)]);

    assert_eq!(
        stats_compute_size_for_columns(&overflow_stats, &[ColumnId::new_for_test(1)]),
        MAX_FINITE_SIZE
    );
    assert_eq!(
        stats_compute_size_for_columns(&overflow_stats, &[]),
        MAX_FINITE_SIZE
    );

    let missing_column_stats = stats_with_columns(2.0, &[(1, 4.0)]);

    assert_eq!(
        stats_compute_size_for_columns(&missing_column_stats, &[ColumnId::new_for_test(99)]),
        16.0
    );
}

#[test]
fn could_bound_requires_all_columns_present() {
    let node = leaf(vec![out_col(1, "a"), out_col(2, "b")]);

    assert!(could_bound(&node, &col_ref(1, "a")));
    assert!(!could_bound(&node, &col_ref(9, "z")));
    assert!(could_bound(
        &node,
        &binary_expr(col_ref(1, "a"), col_ref(2, "b"))
    ));
    assert!(!could_bound(
        &node,
        &binary_expr(col_ref(1, "a"), col_ref(9, "z"))
    ));
}

#[test]
fn expr_bound_child_requires_unique_binding_child() {
    let mut parent = values_node(
        1.0,
        vec![leaf(vec![out_col(1, "a")]), leaf(vec![out_col(2, "b")])],
    );

    assert_eq!(expr_bound_child(&parent, &col_ref(1, "a")), Some(0));
    assert_eq!(expr_bound_child(&parent, &col_ref(2, "b")), Some(1));
    assert_eq!(
        expr_bound_child(&parent, &binary_expr(col_ref(1, "a"), col_ref(2, "b"))),
        None
    );

    parent.children = vec![leaf(vec![out_col(1, "a")]), leaf(vec![out_col(1, "a")])];
    assert_eq!(expr_bound_child(&parent, &col_ref(1, "a")), None);
}

#[test]
fn best_member_picks_lexicographically_smallest() {
    let best = best_member(&[col_ref(5, "e"), col_ref(2, "b")]).expect("member should be selected");
    assert_eq!(column_id_vec(&best), vec![ColumnId::new_for_test(2)]);

    let best = best_member(&[
        binary_expr(col_ref(3, "c"), col_ref(4, "d")),
        binary_expr(col_ref(1, "a"), col_ref(9, "z")),
    ])
    .expect("member should be selected");
    assert_eq!(
        column_id_vec(&best),
        vec![ColumnId::new_for_test(1), ColumnId::new_for_test(9)]
    );
}

#[test]
fn rf_key_types_match_compares_data_types() {
    assert!(rf_key_types_match(&PhysicalHashJoinEqCondition {
        facts: crate::optimizer::operator::HashJoinKeyFacts::new(true),
        left: col_ref(1, "a"),
        right: col_ref(2, "b"),
        null_safe: false,
        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
    }));
    assert!(!rf_key_types_match(&PhysicalHashJoinEqCondition {
        facts: crate::optimizer::operator::HashJoinKeyFacts::new(true),
        left: col_ref(1, "a"),
        right: col_ref_with_type(2, "b", DataType::Utf8),
        null_safe: false,
        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
    }));
}

#[test]
fn membership_placement_skips_keys_outside_the_canonical_schema() {
    for (data_type, expected) in [
        (DataType::Int64, 1),
        (DataType::Binary, 0),
        (DataType::Decimal256(40, 0), 0),
    ] {
        let left = col_ref_with_type(1, "a", data_type.clone());
        let right = col_ref_with_type(2, "b", data_type.clone());
        let mut left_output = out_col(1, "a");
        left_output.value_type = left.value_type.clone();
        let mut right_output = out_col(2, "b");
        right_output.value_type = right.value_type.clone();
        let mut join = hash_join_node(
            JoinKind::Inner,
            JoinDistribution::Broadcast,
            Some(JoinExecutionMode::Broadcast),
            vec![eq_cond(left, right, false)],
            vec![leaf(vec![left_output]), leaf(vec![right_output])],
            stats_with_columns(10.0, &[(1, 8.0), (2, 8.0)]),
        );
        let mut next_filter_id = 0;
        place_node(&mut join, &permissive_config(1024), &mut next_filter_id);
        assert_eq!(
            expect_hash_join(&join).build_runtime_filters.len(),
            expected,
            "{data_type:?}"
        );
        assert_eq!(
            join.children[0].probe_runtime_filters.len(),
            expected,
            "{data_type:?}"
        );
    }
}

#[test]
fn bindable_members_filters_to_node_output() {
    let node = leaf(vec![out_col(1, "a")]);
    let members = vec![col_ref(1, "a"), col_ref(2, "b")];
    let bindable = bindable_members(&node, &members);

    assert_eq!(bindable.len(), 1);
    assert_eq!(column_id_vec(&bindable[0]), vec![ColumnId::new_for_test(1)]);
}

#[test]
fn inner_broadcast_join_emits_one_build_intent() {
    let probe = leaf(vec![out_col(1, "probe_key")]);
    let build = leaf(vec![out_col(2, "build_key")]);
    let mut join = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Broadcast,
        Some(JoinExecutionMode::Broadcast),
        vec![eq_cond(
            col_ref(1, "probe_key"),
            col_ref(2, "build_key"),
            false,
        )],
        vec![probe, build],
        stats_with_columns(10.0, &[(1, 8.0), (2, 8.0)]),
    );
    let cfg = permissive_config(1024);
    let mut nid = 0;

    place_node(&mut join, &cfg, &mut nid);

    let join_kind = expect_hash_join(&join);
    assert_eq!(join_kind.build_runtime_filters.len(), 1);
    let rf = &join_kind.build_runtime_filters[0];
    assert_eq!(rf.filter_id, 0);
    assert_eq!(rf.expr_order, 0);
    assert_eq!(join_kind.execution_mode, Some(JoinExecutionMode::Broadcast));
    assert_column_ref(&rf.build_expr, 2);
    assert_column_ref(&rf.probe_expr, 1);
    assert_eq!(nid, 1);
    assert_probe_filter(&join.children[0], 0, 1);
    assert!(join.children[1].probe_runtime_filters.is_empty());
}

#[test]
fn null_safe_direct_intent_respects_all_existing_join_sides() {
    use PhysicalHashJoinBuildSide::{Left, Right};
    // A preserved build stays partitioned. Either way the filter reads the
    // build key and reaches only the opposite input.
    for (join_type, build_side, broadcast) in [
        (JoinKind::Inner, Right, true),
        (JoinKind::LeftSemi, Right, true),
        (JoinKind::RightSemi, Left, true),
        (JoinKind::LeftSemi, Left, false),
        (JoinKind::RightSemi, Right, false),
        (JoinKind::LeftAnti, Left, false),
        (JoinKind::RightAnti, Right, false),
        (JoinKind::LeftOuter, Left, false),
        (JoinKind::RightOuter, Right, false),
    ] {
        let (expected_build, expected_probe) = match build_side {
            Left => (1, 2),
            Right => (2, 1),
        };
        let (distribution, mode) = if broadcast {
            (JoinDistribution::Broadcast, JoinExecutionMode::Broadcast)
        } else {
            (JoinDistribution::Shuffle, JoinExecutionMode::Partitioned)
        };
        let left = leaf(vec![out_col(1, "left_key")]);
        let right = leaf(vec![out_col(2, "right_key")]);
        let mut join = hash_join_node(
            join_type,
            distribution,
            Some(mode),
            vec![eq_cond(
                col_ref(1, "left_key"),
                col_ref(2, "right_key"),
                true,
            )],
            vec![left, right],
            stats_with_columns(10.0, &[(1, 8.0), (2, 8.0)]),
        );
        match join_type {
            JoinKind::LeftSemi | JoinKind::LeftAnti => {
                set_hash_join_output(&mut join, vec![out_col(1, "left_key")])
            }
            JoinKind::RightSemi | JoinKind::RightAnti => {
                set_hash_join_output(&mut join, vec![out_col(2, "right_key")])
            }
            _ => {}
        }
        let PhysicalPlanKind::HashJoin(hash) = &mut join.kind else {
            unreachable!()
        };
        hash.build_side = build_side;
        let mut cfg = permissive_config(1024);
        cfg.probe_min_selectivity = 0.0;
        let mut next_filter_id = 0;

        place_node(&mut join, &cfg, &mut next_filter_id);

        let intent = &expect_hash_join(&join).build_runtime_filters[0];
        assert_eq!(intent.null_semantics, NullSemantics::NullSafeEqual);
        assert_column_ref(&intent.build_expr, expected_build);
        assert_column_ref(&intent.probe_expr, expected_probe);
        let [left, right] = join.children.as_slice() else {
            unreachable!()
        };
        let (build, probe) = match build_side {
            Left => (left, right),
            Right => (right, left),
        };
        assert!(build.probe_runtime_filters.is_empty(), "{join_type:?}");
        assert_probe_filter(probe, 0, expected_probe);
    }
}

#[test]
fn right_semi_join_builds_runtime_filter_on_preserved_right_side() {
    let left = leaf(vec![out_col(1, "existence_key")]);
    let right = leaf(vec![out_col(2, "preserved_key")]);
    let mut join = hash_join_node(
        JoinKind::RightSemi,
        JoinDistribution::Broadcast,
        Some(JoinExecutionMode::Broadcast),
        vec![eq_cond(
            col_ref(1, "existence_key"),
            col_ref(2, "preserved_key"),
            false,
        )],
        vec![left, right],
        stats_with_columns(10.0, &[(1, 8.0), (2, 8.0)]),
    );
    set_hash_join_output(&mut join, vec![out_col(2, "preserved_key")]);
    let cfg = permissive_config(1024);
    let mut nid = 0;

    place_node(&mut join, &cfg, &mut nid);

    let join_kind = expect_hash_join(&join);
    assert_eq!(join_kind.build_runtime_filters.len(), 1);
    let rf = &join_kind.build_runtime_filters[0];
    assert_column_ref(&rf.build_expr, 1);
    assert_column_ref(&rf.probe_expr, 2);
    assert!(join.children[0].probe_runtime_filters.is_empty());
    assert_probe_filter(&join.children[1], 0, 2);
}

#[test]
fn probe_pushes_through_project_to_scan() {
    let probe_scan = leaf(vec![out_col(1, "probe_key")]);
    let probe_project = project_node(
        vec![ProjectItem {
            expr: col_ref(1, "probe_key"),
            output_name: "probe_key".to_string(),
            output_column_id: ColumnId::new_for_test(1),
        }],
        vec![out_col(1, "probe_key")],
        probe_scan,
    );
    let build = leaf(vec![out_col(2, "build_key")]);
    let mut join = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Broadcast,
        Some(JoinExecutionMode::Broadcast),
        vec![eq_cond(
            col_ref(1, "probe_key"),
            col_ref(2, "build_key"),
            false,
        )],
        vec![probe_project, build],
        stats_with_columns(10.0, &[(1, 8.0), (2, 8.0)]),
    );
    let cfg = permissive_config(1024);
    let mut nid = 0;

    place_node(&mut join, &cfg, &mut nid);

    assert!(join.children[0].probe_runtime_filters.is_empty());
    assert_probe_filter(&join.children[0].children[0], 0, 1);
}

fn assertion_expression() -> TypedExpr {
    let control = crate::optimizer::test_optimizer_control();
    let condition = TypedExpr {
        kind: ExprKind::Literal(crate::analysis::LiteralValue::Bool(false)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    };
    let argument = crate::analysis::function_argument(
        &condition,
        crate::constant::test_constant_policy(),
        control,
    )
    .unwrap();
    let resolved = crate::functions::bind_assert_true(
        sql_catalog![Numeric, Value, System],
        &[argument],
        control,
    )
    .unwrap();
    let novarocks_functions::FunctionResultType::Scalar(result) = &resolved.selected.result_type
    else {
        unreachable!()
    };
    TypedExpr {
        value_type: result.clone(),
        kind: ExprKind::FunctionCall {
            name: "assert_true".into(),
            volatility: resolved.semantics.volatility,
            binding: crate::binding::SqlFunctionBinding::from_test(
                resolved,
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            ),
            args: vec![condition].into(),
            distinct: false,
        },
    }
}

#[test]
fn independent_probe_can_cross_checked_filters() {
    let assertion = assertion_expression();
    let int = |value| typed_expr(ExprKind::Literal(crate::analysis::LiteralValue::Int(value)));
    let div = crate::common::binary_operator::test_operator(
        BinOp::Div,
        int(12),
        col_ref(1, "probe_key"),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let bool_type = novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false);
    let division = crate::common::binary_operator::test_operator(
        BinOp::Gt,
        div,
        int(3),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let total = TypedExpr {
        kind: ExprKind::IsNull {
            expr: novarocks_sql_parser::ast::AstBox::new(col_ref(1, "probe_key")),
            negated: true,
        },
        value_type: bool_type,
    };
    let division_effects = test_effect_query().typed(&division).unwrap();
    assert!(division_effects.may_fail());
    assert!(division_effects.expression.may_raise_row_error);
    // Probe row 0 cannot match build row 2. The independent probe may discard it.
    let probe_column = out_col(1, "probe_key");
    let mut probe_leaf = leaf(vec![probe_column.clone()]);
    let PhysicalPlanKind::Values(input) = &mut probe_leaf.kind else {
        unreachable!()
    };
    input.rows.push(vec![TypedExpr {
        kind: ExprKind::Literal(crate::analysis::LiteralValue::Int(0)),
        value_type: probe_column.value_type.clone(),
    }]);
    let build_column = out_col(2, "build_key");
    let mut build = leaf(vec![build_column.clone()]);
    let PhysicalPlanKind::Values(input) = &mut build.kind else {
        unreachable!()
    };
    input.rows.push(vec![TypedExpr {
        kind: ExprKind::Literal(crate::analysis::LiteralValue::Int(2)),
        value_type: build_column.value_type.clone(),
    }]);
    for (predicate, safe) in [(assertion, false), (division, false), (total, true)] {
        let effects = test_effect_query().typed(&predicate).unwrap();
        assert_eq!(effects.may_fail(), !safe);
        assert_eq!(effects.expression.may_raise_row_error, !safe);
        let probe = PhysicalPlanNode {
            kind: PhysicalPlanKind::Filter(crate::planner::payload::PlanFilterNode { predicate }),
            children: vec![probe_leaf.clone()],
            output_columns: vec![probe_column.clone()],
            stats: stats_with_columns(1.0, &[(1, 8.0)]),
            probe_runtime_filters: vec![],
        };
        let mut join = hash_join_node(
            JoinKind::Inner,
            JoinDistribution::Broadcast,
            Some(JoinExecutionMode::Broadcast),
            vec![eq_cond(
                col_ref(1, "probe_key"),
                col_ref(2, "build_key"),
                false,
            )],
            vec![probe, build.clone()],
            stats_with_columns(1.0, &[(1, 8.0), (2, 8.0)]),
        );
        place_node(&mut join, &permissive_config(1024), &mut 0);
        assert_eq!(expect_hash_join(&join).build_runtime_filters.len(), 1);
        assert!(join.children[0].probe_runtime_filters.is_empty());
        assert!(join.probe_runtime_filters.is_empty());
        assert_probe_filter(&join.children[0].children[0], 0, 1);
    }
}

#[test]
fn key_aligned_probe_crosses_redistribute_when_flag_enabled() {
    let probe_scan = leaf(vec![out_col(1, "probe_key")]);
    let probe_exchange = hash_redistribute_node(vec![1], probe_scan);
    let build = leaf(vec![out_col(2, "build_key")]);
    let mut join = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Shuffle,
        Some(JoinExecutionMode::Partitioned),
        vec![eq_cond(
            col_ref(1, "probe_key"),
            col_ref(2, "build_key"),
            false,
        )],
        vec![probe_exchange, build],
        stats_with_columns(10.0, &[(1, 8.0), (2, 8.0)]),
    );
    let cfg = permissive_config(1024);
    let mut nid = 0;

    place_node(&mut join, &cfg, &mut nid);

    assert!(join.children[0].probe_runtime_filters.is_empty());
    assert_probe_filter(&join.children[0].children[0], 0, 1);
}

#[test]
fn misaligned_probe_stops_at_redistribute() {
    let probe_scan = leaf(vec![out_col(1, "probe_key"), out_col(99, "partition_key")]);
    let probe_exchange = hash_redistribute_node(vec![99], probe_scan);
    let build = leaf(vec![out_col(2, "build_key")]);
    let mut join = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Shuffle,
        Some(JoinExecutionMode::Partitioned),
        vec![eq_cond(
            col_ref(1, "probe_key"),
            col_ref(2, "build_key"),
            false,
        )],
        vec![probe_exchange, build],
        stats_with_columns(10.0, &[(1, 8.0), (2, 8.0), (99, 8.0)]),
    );
    let cfg = permissive_config(1024);
    let mut nid = 0;

    place_node(&mut join, &cfg, &mut nid);

    assert_eq!(expect_hash_join(&join).build_runtime_filters.len(), 1);
    assert!(join.children[0].probe_runtime_filters.is_empty());
    assert!(
        join.children[0].children[0]
            .probe_runtime_filters
            .is_empty()
    );
}

#[test]
fn a_preserved_partitioned_build_filters_the_other_input_across_its_exchange() {
    // Aligned partitions let one build partition judge a row early. Any other
    // partitioning would need every partition, so the filter stays above it.
    for kind in [JoinKind::LeftSemi, JoinKind::LeftAnti, JoinKind::LeftOuter] {
        for (partition_key, crosses) in [(2, true), (99, false)] {
            let build = leaf(vec![out_col(1, "kept_key")]);
            let probe = leaf(vec![out_col(2, "probe_key"), out_col(99, "other_key")]);
            let mut join = hash_join_node(
                kind,
                JoinDistribution::Shuffle,
                Some(JoinExecutionMode::Partitioned),
                vec![eq_cond(
                    col_ref(1, "kept_key"),
                    col_ref(2, "probe_key"),
                    false,
                )],
                vec![build, hash_redistribute_node(vec![partition_key], probe)],
                stats_with_columns(10.0, &[(1, 8.0), (2, 8.0), (99, 8.0)]),
            );
            let PhysicalPlanKind::HashJoin(hash) = &mut join.kind else {
                unreachable!()
            };
            hash.build_side = PhysicalHashJoinBuildSide::Left;
            let mut next = 0;
            place_node(&mut join, &permissive_config(1024), &mut next);

            assert_eq!(expect_hash_join(&join).build_runtime_filters.len(), 1);
            assert!(join.children[0].probe_runtime_filters.is_empty());
            let scan = &join.children[1].children[0];
            if crosses {
                assert_probe_filter(scan, 0, 2);
            } else {
                assert!(scan.probe_runtime_filters.is_empty(), "{kind:?}");
            }
        }
    }
}

#[test]
fn a_hash_partition_key_cannot_replace_the_exchange_output_column() {
    let child = leaf(vec![out_col(1, "probe_key")]);
    let mut exchange = hash_redistribute_node(vec![1], child);
    exchange.output_columns = vec![out_col(2, "different_key")];
    let policy = ProbePushPolicy {
        allow_cross_exchange: true,
        cross_exchange: CrossExchangeMode::KeyAligned,
        effects: &test_effect_query(),
    };
    assert!(
        !push_probe_down(
            &mut exchange,
            1,
            &[col_ref(1, "probe_key")],
            policy,
            &mut placement_work()
        )
        .unwrap()
    );
    assert!(exchange.children[0].probe_runtime_filters.is_empty());
}

#[test]
fn outer_boundary_stops_probe_on_outer_join() {
    let boundary_probe = leaf(vec![out_col(1, "outer_probe")]);
    let boundary_build = leaf(vec![out_col(3, "outer_build")]);
    let boundary = hash_join_node(
        JoinKind::LeftOuter,
        JoinDistribution::Unknown,
        None,
        vec![eq_cond(
            col_ref(1, "outer_probe"),
            col_ref(3, "outer_build"),
            false,
        )],
        vec![boundary_probe, boundary_build],
        stats_with_columns(10.0, &[(1, 8.0), (3, 8.0)]),
    );
    let build = leaf(vec![out_col(2, "build_key")]);
    let mut join = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Broadcast,
        Some(JoinExecutionMode::Broadcast),
        vec![eq_cond(
            col_ref(1, "outer_probe"),
            col_ref(2, "build_key"),
            false,
        )],
        vec![boundary, build],
        stats_with_columns(10.0, &[(1, 8.0), (2, 8.0), (3, 8.0)]),
    );
    let cfg = permissive_config(1024);
    let mut nid = 0;

    place_node(&mut join, &cfg, &mut nid);

    assert_probe_filter(&join.children[0], 0, 1);
    assert!(
        join.children[0].children[0]
            .probe_runtime_filters
            .is_empty()
    );
    assert!(
        join.children[0].children[1]
            .probe_runtime_filters
            .is_empty()
    );
}

#[test]
fn widened_probe_input_is_declined_before_the_join_publishes_a_filter() {
    let mut input = out_col(1, "probe");
    input.value_type = input.value_type.with_nullable(true).unwrap();
    let mut join = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Broadcast,
        Some(JoinExecutionMode::Broadcast),
        vec![eq_cond(col_ref(1, "probe"), col_ref(2, "build"), false)],
        vec![leaf(vec![input]), leaf(vec![out_col(2, "build")])],
        stats_with_columns(10.0, &[(1, 8.0), (2, 8.0)]),
    );
    place_node(&mut join, &permissive_config(1024), &mut 0);
    assert!(expect_hash_join(&join).build_runtime_filters.is_empty());
    assert!(join.children[0].probe_runtime_filters.is_empty());
    assert!(join.probe_runtime_filters.is_empty());
}

#[test]
fn producer_join_fallback_binds_to_the_probe_direct_input() {
    let left = leaf(vec![out_col(1, "left_key")]);
    let right = leaf(vec![out_col(3, "right_key")]);
    let mut boundary = hash_join_node(
        JoinKind::FullOuter,
        JoinDistribution::Unknown,
        None,
        vec![eq_cond(
            col_ref(1, "left_key"),
            col_ref(3, "right_key"),
            false,
        )],
        vec![left, right],
        stats_with_columns(10.0, &[(1, 8.0), (3, 8.0)]),
    );
    boundary.output_columns = vec![
        OutputColumn {
            value_type: (out_col(1, "left_key").value_type)
                .with_nullable(true)
                .expect("valid value root nullability transform"),
            ..out_col(1, "left_key")
        },
        OutputColumn {
            value_type: (out_col(3, "right_key").value_type)
                .with_nullable(true)
                .expect("valid value root nullability transform"),
            ..out_col(3, "right_key")
        },
    ];
    let coalesce_args = vec![col_ref(1, "left_key"), col_ref(3, "right_key")];
    let coalesced_key = typed_expr(ExprKind::FunctionCall {
        binding: crate::analysis::test_function_binding(
            "coalesce",
            &coalesce_args,
            DataType::Int64,
            true,
            crate::functions::FunctionVolatility::Immutable,
        ),
        volatility: sql_catalog![Value].volatility("coalesce"),
        name: "coalesce".to_string(),
        args: (coalesce_args).into(),
        distinct: false,
    });
    // Binding a compound probe preserves both null-extended arguments.
    // That alone does not give the expression a frozen input ValueId.
    let bound = bind_expression_to_columns(&coalesced_key, &boundary.output_columns).unwrap();
    let ExprKind::FunctionCall { args, .. } = &bound.kind else {
        panic!("coalesced probe expression")
    };
    assert!(args.iter().all(|argument| argument.value_type.nullable()));

    let mut probe_key = col_ref(1, "left_key");
    probe_key.value_type = boundary.output_columns[0].value_type.clone();
    let mut build_key = col_ref(2, "build_key");
    build_key.value_type = probe_key.value_type.clone();
    let mut build_output = out_col(2, "build_key");
    build_output.value_type = build_key.value_type.clone();
    let build = leaf(vec![build_output]);
    let mut join = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Broadcast,
        Some(JoinExecutionMode::Broadcast),
        vec![
            eq_cond(coalesced_key, build_key.clone(), false),
            eq_cond(probe_key, build_key, false),
        ],
        vec![hash_redistribute_node(vec![1], boundary), build],
        stats_with_columns(10.0, &[(1, 8.0), (2, 8.0), (3, 8.0)]),
    );
    let mut cfg = permissive_config(1024);
    cfg.allow_cross_exchange = false;
    let mut next_filter_id = 0;
    place_node(&mut join, &cfg, &mut next_filter_id);

    let builds = &expect_hash_join(&join).build_runtime_filters;
    assert_eq!(builds.len(), 1);
    assert_eq!(builds[0].expr_order, 1);
    assert_eq!(join.probe_runtime_filters.len(), 1);
    assert!(join.children[0].probe_runtime_filters.is_empty());
    let probe = &join.probe_runtime_filters[0].probe_expr;
    assert_eq!(direct_column_id(probe), Some(ColumnId::new_for_test(1)));
    assert!(probe.value_type.nullable());
}

#[test]
fn project_probe_binding_defers_output_rewrite_to_distributed_builder() {
    let child = leaf(vec![out_col(1, "input_key")]);
    let mut project = project_node(
        vec![ProjectItem {
            expr: col_ref(1, "input_key"),
            output_name: "computed_key".to_string(),
            output_column_id: ColumnId::new_for_test(9),
        }],
        vec![out_col(9, "computed_key")],
        child,
    );

    assert!(place_probe(&mut project, 7, &[col_ref(9, "computed_key")]));
    assert_probe_filter(&project, 7, 9);

    let mut leaf = leaf(vec![out_col(9, "source_key")]);
    assert!(place_probe(&mut leaf, 8, &[col_ref(9, "source_key")]));
    assert_probe_filter(&leaf, 8, 9);
}

#[test]
fn non_rewrite_node_requires_a_direct_input_expression() {
    let child = leaf(vec![out_col(1, "input_key")]);
    let mut parent = values_node(1.0, vec![child]);
    parent.output_columns = vec![out_col(9, "computed_key")];

    assert!(!place_probe(&mut parent, 8, &[col_ref(9, "computed_key")]));
    assert!(parent.probe_runtime_filters.is_empty());
}

#[test]
fn probe_binding_preserves_logical_name_with_direct_input_nullability() {
    let mut input_column = out_col(1, "input_key");
    input_column.value_type = input_column.value_type.with_nullable(true).unwrap();
    let child = leaf(vec![input_column]);
    let mut parent = values_node(1.0, vec![child]);
    parent.output_columns = vec![out_col(1, "outer_alias")];

    let alias = col_ref(1, "outer_alias");
    let rebound = bind_expression_to_columns(&alias, &parent.children[0].output_columns).unwrap();
    assert!(rebound.value_type.nullable());
    // This is a legal join input but the widened probe cannot share the
    // producer's narrower declaration. Do not publish a partial binding.
    assert!(!place_probe(&mut parent, 9, &[alias]));
    assert!(parent.probe_runtime_filters.is_empty());
    let ExprKind::ColumnRef { column, .. } = &rebound.kind else {
        panic!("expected column ref")
    };
    assert_eq!(column, "outer_alias");
}

#[test]
fn equivalent_column_expands_to_both_inner_join_sides() {
    let left = leaf(vec![out_col(1, "left_key")]);
    let right = leaf(vec![out_col(3, "right_key")]);
    let mut lower = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Unknown,
        None,
        vec![eq_cond(
            col_ref(1, "left_key"),
            col_ref(3, "right_key"),
            false,
        )],
        vec![left, right],
        stats_with_columns(10.0, &[(1, 8.0), (3, 8.0)]),
    );
    set_hash_join_output(&mut lower, vec![out_col(1, "left_key")]);
    let build = leaf(vec![out_col(2, "build_key")]);
    let mut join = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Broadcast,
        Some(JoinExecutionMode::Broadcast),
        vec![eq_cond(
            col_ref(1, "left_key"),
            col_ref(2, "build_key"),
            false,
        )],
        vec![lower, build],
        stats_with_columns(10.0, &[(1, 8.0), (2, 8.0), (3, 8.0)]),
    );
    let cfg = permissive_config(1024);
    let mut nid = 0;

    place_node(&mut join, &cfg, &mut nid);

    let lower_join = &join.children[0];
    assert!(lower_join.probe_runtime_filters.is_empty());
    assert!(
        expect_hash_join(lower_join)
            .build_runtime_filters
            .is_empty()
    );
    assert_probe_filter(&lower_join.children[0], 0, 1);
    assert_probe_filter(&lower_join.children[1], 0, 3);
}

#[test]
fn reverse_probe_uses_the_matching_key_on_the_opposite_side() {
    let mut join = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Unknown,
        None,
        vec![
            eq_cond(col_ref(1, "a"), col_ref(3, "b"), false),
            eq_cond(col_ref(2, "left_key"), col_ref(4, "right_key"), false),
        ],
        vec![
            leaf(vec![out_col(1, "a"), out_col(2, "left_key")]),
            leaf(vec![out_col(3, "b"), out_col(4, "right_key")]),
        ],
        stats_with_columns(10.0, &[]),
    );
    let probe = col_ref(4, "right_key");
    let policy = ProbePushPolicy {
        allow_cross_exchange: true,
        cross_exchange: CrossExchangeMode::Unconditional,
        effects: &test_effect_query(),
    };
    assert!(push_probe_down(&mut join, 7, &[probe], policy, &mut placement_work()).unwrap());
    assert_probe_filter(&join.children[0], 7, 2);
    assert_probe_filter(&join.children[1], 7, 4);
}

#[test]
fn null_safe_equality_does_not_expand_probe_equivalence() {
    let left = leaf(vec![out_col(1, "left_key")]);
    let right = leaf(vec![out_col(3, "right_key")]);
    let lower = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Unknown,
        None,
        vec![eq_cond(
            col_ref(1, "left_key"),
            col_ref(3, "right_key"),
            true,
        )],
        vec![left, right],
        stats_with_columns(10.0, &[(1, 8.0), (3, 8.0)]),
    );
    let build = leaf(vec![out_col(2, "build_key")]);
    let mut join = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Broadcast,
        Some(JoinExecutionMode::Broadcast),
        vec![eq_cond(
            col_ref(1, "left_key"),
            col_ref(2, "build_key"),
            false,
        )],
        vec![lower, build],
        stats_with_columns(10.0, &[(1, 8.0), (2, 8.0), (3, 8.0)]),
    );
    let cfg = permissive_config(1024);
    let mut nid = 0;

    place_node(&mut join, &cfg, &mut nid);

    let lower_join = &join.children[0];
    assert_probe_filter(&lower_join.children[0], 0, 1);
    assert!(lower_join.children[1].probe_runtime_filters.is_empty());
}

#[test]
fn semi_join_survival_gate_blocks_existence_only_side() {
    let left = leaf(vec![out_col(1, "surviving_key")]);
    let right = leaf(vec![out_col(3, "existence_key")]);
    let mut lower = hash_join_node(
        JoinKind::LeftSemi,
        JoinDistribution::Unknown,
        None,
        vec![eq_cond(
            col_ref(1, "surviving_key"),
            col_ref(3, "existence_key"),
            false,
        )],
        vec![left, right],
        stats_with_columns(10.0, &[(1, 8.0), (3, 8.0)]),
    );
    set_hash_join_output(&mut lower, vec![out_col(1, "surviving_key")]);
    let build = leaf(vec![out_col(2, "build_key")]);
    let mut join = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Broadcast,
        Some(JoinExecutionMode::Broadcast),
        vec![eq_cond(
            col_ref(1, "surviving_key"),
            col_ref(2, "build_key"),
            false,
        )],
        vec![lower, build],
        stats_with_columns(10.0, &[(1, 8.0), (2, 8.0), (3, 8.0)]),
    );
    let cfg = permissive_config(1024);
    let mut nid = 0;

    place_node(&mut join, &cfg, &mut nid);

    let lower_join = &join.children[0];
    assert_probe_filter(&lower_join.children[0], 0, 1);
    assert!(lower_join.children[1].probe_runtime_filters.is_empty());
}

#[test]
fn right_semi_join_interior_survival_gate_blocks_existence_only_side() {
    let left = leaf(vec![out_col(1, "existence_key")]);
    let right = leaf(vec![out_col(2, "surviving_key")]);
    let mut lower = hash_join_node(
        JoinKind::RightSemi,
        JoinDistribution::Unknown,
        None,
        vec![eq_cond(
            col_ref(1, "existence_key"),
            col_ref(2, "surviving_key"),
            false,
        )],
        vec![left, right],
        stats_with_columns(10.0, &[(1, 8.0), (2, 8.0)]),
    );
    set_hash_join_output(&mut lower, vec![out_col(2, "surviving_key")]);
    let build = leaf(vec![out_col(3, "build_key")]);
    let mut join = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Broadcast,
        Some(JoinExecutionMode::Broadcast),
        vec![eq_cond(
            col_ref(2, "surviving_key"),
            col_ref(3, "build_key"),
            false,
        )],
        vec![lower, build],
        stats_with_columns(10.0, &[(1, 8.0), (2, 8.0), (3, 8.0)]),
    );
    let cfg = permissive_config(1024);
    let mut nid = 0;

    place_node(&mut join, &cfg, &mut nid);

    let lower_join = &join.children[0];
    assert!(lower_join.probe_runtime_filters.is_empty());
    assert!(lower_join.children[0].probe_runtime_filters.is_empty());
    assert_probe_filter(&lower_join.children[1], 0, 2);
}

#[test]
fn place_node_assigns_nested_filter_ids_post_order() {
    let nested_probe = leaf(vec![out_col(1, "nested_probe")]);
    let nested_build = leaf(vec![out_col(2, "nested_build")]);
    let nested = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Broadcast,
        Some(JoinExecutionMode::Broadcast),
        vec![eq_cond(
            col_ref(1, "nested_probe"),
            col_ref(2, "nested_build"),
            false,
        )],
        vec![nested_probe, nested_build],
        stats_with_columns(10.0, &[(1, 8.0), (2, 8.0)]),
    );
    let outer_build = leaf(vec![out_col(4, "outer_build")]);
    let mut outer = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Broadcast,
        Some(JoinExecutionMode::Broadcast),
        vec![eq_cond(
            col_ref(1, "nested_probe"),
            col_ref(4, "outer_build"),
            false,
        )],
        vec![nested, outer_build],
        stats_with_columns(10.0, &[(1, 8.0), (2, 8.0), (4, 8.0)]),
    );
    let cfg = permissive_config(1024);
    let mut nid = 0;

    place_node(&mut outer, &cfg, &mut nid);

    let nested_join = expect_hash_join(&outer.children[0]);
    let outer_join = expect_hash_join(&outer);
    assert_eq!(nested_join.build_runtime_filters[0].filter_id, 0);
    assert_eq!(outer_join.build_runtime_filters[0].filter_id, 1);
    assert_eq!(nid, 2);
}

#[test]
fn build_intent_maps_null_safe_and_respects_type_and_count_guards() {
    let probe = leaf(vec![out_col(1, "probe_key")]);
    let build = leaf(vec![
        out_col(2, "null_safe_build"),
        out_col(3, "mismatch_build"),
        out_col(4, "valid_build"),
        out_col(5, "second_valid_build"),
    ]);
    let mut join = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Broadcast,
        Some(JoinExecutionMode::Broadcast),
        vec![
            eq_cond(col_ref(1, "probe_key"), col_ref(2, "null_safe_build"), true),
            eq_cond(
                col_ref(1, "probe_key"),
                col_ref_with_type(3, "mismatch_build", DataType::Utf8),
                false,
            ),
            eq_cond(col_ref(1, "probe_key"), col_ref(4, "valid_build"), false),
            eq_cond(
                col_ref(1, "probe_key"),
                col_ref(5, "second_valid_build"),
                false,
            ),
        ],
        vec![probe, build],
        stats_with_columns(10.0, &[(1, 8.0), (2, 8.0), (3, 8.0), (4, 8.0), (5, 8.0)]),
    );
    let cfg = permissive_config(2);
    let mut nid = 0;

    place_node(&mut join, &cfg, &mut nid);

    let join_kind = expect_hash_join(&join);
    assert_eq!(join_kind.build_runtime_filters.len(), 2);
    let null_safe = &join_kind.build_runtime_filters[0];
    assert_eq!(null_safe.filter_id, 0);
    assert_eq!(null_safe.expr_order, 0);
    assert_eq!(null_safe.null_semantics, NullSemantics::NullSafeEqual);
    assert_column_ref(&null_safe.build_expr, 2);
    assert_column_ref(&null_safe.probe_expr, 1);
    let ordinary = &join_kind.build_runtime_filters[1];
    assert_eq!(ordinary.filter_id, 1);
    assert_eq!(ordinary.expr_order, 2);
    assert_eq!(ordinary.null_semantics, NullSemantics::NeverMatches);
    assert_column_ref(&ordinary.build_expr, 4);
    assert_column_ref(&ordinary.probe_expr, 1);
    assert_eq!(nid, 2);
}

#[test]
fn shuffle_build_gate_uses_key_width_not_full_row_width() {
    let mut probe = leaf(vec![out_col(1, "probe_key")]);
    probe.stats = stats_with_columns(100.0, &[(1, 8.0)]);
    let mut build = leaf(vec![out_col(2, "build_key"), out_col(3, "payload")]);
    build.stats = stats_with_columns(100.0, &[(2, 1.0), (3, 10_000.0)]);
    let mut join = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Shuffle,
        Some(JoinExecutionMode::Partitioned),
        vec![eq_cond(
            col_ref(1, "probe_key"),
            col_ref(2, "build_key"),
            false,
        )],
        vec![probe, build],
        stats_with_columns(100.0, &[(1, 8.0), (2, 1.0), (3, 10_000.0)]),
    );
    let cfg = RuntimeFilterPlacementConfig {
        enabled: true,
        build_max_bytes: 200,
        build_min_bytes: 2_000_000,
        probe_min_bytes: 0,
        probe_min_selectivity: 0.5,
        max_count: 1024,
        allow_cross_exchange: true,
    };
    let mut nid = 0;

    place_node(&mut join, &cfg, &mut nid);

    let join_kind = expect_hash_join(&join);
    assert_eq!(join_kind.build_runtime_filters.len(), 1);
    let rf = &join_kind.build_runtime_filters[0];
    assert_eq!(rf.filter_id, 0);
    assert_eq!(
        join_kind.execution_mode,
        Some(JoinExecutionMode::Partitioned)
    );
    assert_column_ref(&rf.build_expr, 2);
    assert_column_ref(&rf.probe_expr, 1);
    assert_eq!(nid, 1);
}

#[test]
fn unknown_distribution_emits_no_build_intents() {
    let probe = leaf(vec![out_col(1, "probe_key")]);
    let build = leaf(vec![out_col(2, "build_key")]);
    let mut join = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Unknown,
        None,
        vec![eq_cond(
            col_ref(1, "probe_key"),
            col_ref(2, "build_key"),
            false,
        )],
        vec![probe, build],
        stats_with_columns(10.0, &[(1, 8.0), (2, 8.0)]),
    );
    let cfg = permissive_config(1024);
    let mut nid = 0;

    place_node(&mut join, &cfg, &mut nid);

    assert!(expect_hash_join(&join).build_runtime_filters.is_empty());
    assert_eq!(nid, 0);
}

#[test]
fn execution_mode_overrides_unknown_distribution_for_build_intents() {
    let probe = leaf(vec![out_col(1, "probe_key")]);
    let build = leaf(vec![out_col(2, "build_key")]);
    let mut join = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Unknown,
        Some(JoinExecutionMode::Broadcast),
        vec![eq_cond(
            col_ref(1, "probe_key"),
            col_ref(2, "build_key"),
            false,
        )],
        vec![probe, build],
        stats_with_columns(10.0, &[(1, 8.0), (2, 8.0)]),
    );
    let cfg = permissive_config(1024);
    let mut nid = 0;

    place_node(&mut join, &cfg, &mut nid);

    let join_kind = expect_hash_join(&join);
    assert_eq!(join_kind.build_runtime_filters.len(), 1);
    assert_eq!(join_kind.execution_mode, Some(JoinExecutionMode::Broadcast));
    assert_eq!(nid, 1);
}

#[test]
fn column_id_vec_recurses_and_skips_unset() {
    let then_args = vec![col_ref(4, "case_then")];
    let then_expr = typed_expr(ExprKind::FunctionCall {
        binding: crate::analysis::test_function_binding(
            "then_fn",
            &then_args,
            DataType::Int64,
            true,
            crate::functions::FunctionVolatility::Immutable,
        ),
        volatility: sql_catalog![Aggregate].volatility("then_fn"),
        name: "then_fn".to_string(),
        args: (then_args).into(),
        distinct: false,
    });
    let args = vec![
        unset_col_ref("unset"),
        typed_expr(ExprKind::AggregateCall {
            occurrence: crate::analysis::AggregateOccurrence::new(),
            filter: None,
            name: "sum".to_string(),
            args: (vec![col_ref(7, "agg_arg")]).into(),
            distinct: false,
            order_by: (vec![sort_item(col_ref(3, "agg_order"))]).into(),
            resolved: crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
        }),
        typed_expr(ExprKind::Case {
            ieee_float_equality: false,
            operand: Some(novarocks_sql_parser::ast::AstBox::new(col_ref(
                6,
                "case_operand",
            ))),
            when_then: (vec![(col_ref(5, "case_when"), then_expr)]).into(),
            else_expr: Some(novarocks_sql_parser::ast::AstBox::new(col_ref(
                2,
                "case_else",
            ))),
        }),
        typed_expr(ExprKind::WindowCall {
            key_sources: Default::default(),
            name: "row_number".to_string(),
            args: (vec![col_ref(9, "window_arg")]).into(),
            distinct: false,
            binding: crate::analysis::test_window_binding(
                "row_number",
                &[col_ref(9, "window_arg")],
                DataType::Int64,
                false,
            ),
            function_order_by: (vec![]).into(),
            aggregate_binding: None,
            partition_by: (vec![col_ref(8, "window_partition")]).into(),
            order_by: (vec![sort_item(col_ref(1, "window_order"))]).into(),
            window_frame: None,
            ignore_nulls: false,
        }),
        typed_expr(ExprKind::Lambda {
            params: vec!["x".to_string()],
            body: novarocks_sql_parser::ast::AstBox::new(col_ref(10, "lambda_body")),
        }),
    ];
    let expr = typed_expr(ExprKind::FunctionCall {
        binding: crate::analysis::test_function_binding(
            "outer_fn",
            &args,
            DataType::Int64,
            true,
            crate::functions::FunctionVolatility::Immutable,
        ),
        name: "outer_fn".to_string(),
        args: (args).into(),
        distinct: false,
        volatility: crate::functions::FunctionVolatility::Immutable,
    });

    let mut raw = Vec::new();
    collect_typed_expr_column_ids(&expr, &mut raw);
    assert!(!raw.contains(&ColumnId::UNSET));
    for id in 1..=10 {
        assert!(raw.contains(&ColumnId::new_for_test(id)));
    }
    assert_eq!(
        column_id_vec(&expr),
        (1..=10).map(ColumnId::new_for_test).collect::<Vec<_>>()
    );
}

fn planner_column_statistic(average_row_size: f64) -> PlannerColumnStatistic {
    PlannerColumnStatistic {
        min_value: 0.0,
        max_value: 0.0,
        nulls_fraction: 0.0,
        average_row_size,
        reported_width_source: None,
        ndv: None,
        confidence: PlannerConfidence::Estimated,
    }
}

fn stats_with_columns(output_row_count: f64, columns: &[(u32, f64)]) -> PhysicalPlanStats {
    let mut column_statistics = HashMap::new();
    for (id, average_row_size) in columns {
        column_statistics.insert(
            ColumnId::new_for_test(*id),
            planner_column_statistic(*average_row_size),
        );
    }
    PhysicalPlanStats {
        row_layout: columns
            .iter()
            .map(|(id, _)| ColumnId::new_for_test(*id))
            .collect(),
        output_row_count,
        output_size_bytes: Some(
            output_row_count * columns.iter().map(|(_, width)| width).sum::<f64>(),
        ),
        rows_known: true,
        row_count_confidence: PlannerConfidence::Estimated,
        column_statistics,
        cost_estimate: None,
        reorder_cost: None,
        estimate_facts: Default::default(),
    }
}

fn out_col(id: u32, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId::new_for_test(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

        is_internal: false,
    }
}

fn col_ref(id: u32, name: &str) -> TypedExpr {
    col_ref_with_type(id, name, DataType::Int64)
}

fn col_ref_with_type(id: u32, name: &str, data_type: DataType) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId::new_for_test(id),
            qualifier: None,
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(data_type, false),
    }
}

fn unset_col_ref(name: &str) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId::UNSET,
            qualifier: None,
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

fn typed_expr(kind: ExprKind) -> TypedExpr {
    TypedExpr {
        kind,
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

fn sort_item(expr: TypedExpr) -> SortItem {
    SortItem {
        expr,
        asc: true,
        nulls_first: false,
    }
}

fn binary_expr(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        BinOp::Add,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn eq_cond(left: TypedExpr, right: TypedExpr, null_safe: bool) -> PhysicalHashJoinEqCondition {
    PhysicalHashJoinEqCondition {
        facts: crate::optimizer::operator::HashJoinKeyFacts::new(true),
        left,
        right,
        null_safe,
        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
    }
}

fn hash_join_node(
    join_type: JoinKind,
    distribution: JoinDistribution,
    execution_mode: Option<JoinExecutionMode>,
    eq_conditions: Vec<PhysicalHashJoinEqCondition>,
    children: Vec<PhysicalPlanNode>,
    stats: PhysicalPlanStats,
) -> PhysicalPlanNode {
    let output_columns = children
        .iter()
        .flat_map(|child| child.output_columns.iter().cloned())
        .collect::<Vec<_>>();
    PhysicalPlanNode {
        kind: PhysicalPlanKind::HashJoin(Box::new(PhysicalHashJoinNode {
            output_hash_keys: None,
            join_type,
            build_side: match join_type {
                JoinKind::RightSemi | JoinKind::RightAnti => {
                    crate::planner::physical::PhysicalHashJoinBuildSide::Left
                }
                _ => crate::planner::physical::PhysicalHashJoinBuildSide::Right,
            },
            distribution,
            execution_mode,
            build_runtime_filters: vec![],
            output_columns: output_columns.clone(),
            condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                keys: eq_conditions,
                residual: None,
            },
        })),
        children,
        output_columns,
        stats,
        probe_runtime_filters: vec![],
    }
}

fn expect_hash_join(node: &PhysicalPlanNode) -> &PhysicalHashJoinNode {
    let PhysicalPlanKind::HashJoin(join) = &node.kind else {
        panic!("expected hash join");
    };
    join
}

fn set_hash_join_output(node: &mut PhysicalPlanNode, cols: Vec<OutputColumn>) {
    let PhysicalPlanKind::HashJoin(join) = &mut node.kind else {
        panic!("expected hash join");
    };
    join.output_columns = cols.clone();
    node.output_columns = cols;
}

fn assert_column_ref(expr: &TypedExpr, id: u32) {
    let ExprKind::ColumnRef { column_id, .. } = &expr.kind else {
        panic!("expected column ref");
    };
    assert_eq!(*column_id, ColumnId::new_for_test(id));
}

fn assert_probe_filter(node: &PhysicalPlanNode, filter_id: i32, column_id: u32) {
    assert_eq!(node.probe_runtime_filters.len(), 1);
    let probe = &node.probe_runtime_filters[0];
    assert_eq!(probe.filter_id, filter_id);
    assert_column_ref(&probe.probe_expr, column_id);
}

fn permissive_config(max_count: usize) -> RuntimeFilterPlacementConfig {
    RuntimeFilterPlacementConfig {
        enabled: true,
        build_max_bytes: u64::MAX,
        build_min_bytes: 0,
        probe_min_bytes: 0,
        probe_min_selectivity: 0.5,
        max_count,
        allow_cross_exchange: true,
    }
}

fn leaf(cols: Vec<OutputColumn>) -> PhysicalPlanNode {
    let mut node = values_node(1.0, vec![]);
    node.kind = PhysicalPlanKind::Values(PlanValuesNode {
        rows: vec![],
        columns: cols.clone(),
    });
    node.output_columns = cols;
    node
}

fn project_node(
    items: Vec<ProjectItem>,
    output_columns: Vec<OutputColumn>,
    child: PhysicalPlanNode,
) -> PhysicalPlanNode {
    PhysicalPlanNode {
        kind: PhysicalPlanKind::Project(PlanProjectNode {
            items,
            output_qualifier: None,
        }),
        children: vec![child],
        output_columns,
        stats: stats_with_columns(10.0, &[(1, 8.0)]),
        probe_runtime_filters: vec![],
    }
}

fn hash_redistribute_node(cols: Vec<u32>, child: PhysicalPlanNode) -> PhysicalPlanNode {
    let output_columns = child.output_columns.clone();
    PhysicalPlanNode {
        kind: PhysicalPlanKind::Redistribute(RedistributeNode {
            mode: RedistributeMode::Hash {
                cols: cols.into_iter().map(ColumnId::new_for_test).collect(),
                source: HashSource::ShuffleJoin,
            },
            partition_exprs: vec![],
            output_columns: output_columns.clone(),
        }),
        children: vec![child],
        output_columns,
        stats: stats_with_columns(10.0, &[(1, 8.0), (99, 8.0)]),
        probe_runtime_filters: vec![],
    }
}

fn values_node(marker: f64, children: Vec<PhysicalPlanNode>) -> PhysicalPlanNode {
    PhysicalPlanNode {
        kind: PhysicalPlanKind::Values(PlanValuesNode {
            rows: vec![],
            columns: vec![],
        }),
        children,
        output_columns: vec![],
        stats: PhysicalPlanStats {
            row_layout: Vec::new(),
            output_row_count: marker,
            output_size_bytes: Some(marker * 8.0),
            rows_known: true,
            row_count_confidence: PlannerConfidence::Exact,
            column_statistics: HashMap::new(),
            cost_estimate: None,
            reorder_cost: None,
            estimate_facts: Default::default(),
        },
        probe_runtime_filters: vec![],
    }
}

#[test]
fn projected_fallible_key_cannot_contribute_width_build_or_probe_equivalence() {
    let mut checked = eq_cond(col_ref(1, "private"), col_ref(2, "wide"), false);
    checked.facts.private_left = Some(ColumnId::new_for_test(1));
    checked.facts.runtime_filter_eligible = false;
    let direct = eq_cond(col_ref(3, "probe"), col_ref(4, "build"), false);
    let mut probe = leaf(vec![out_col(1, "private"), out_col(3, "probe")]);
    let mut build = leaf(vec![out_col(2, "wide"), out_col(4, "build")]);
    probe.stats = stats_with_columns(100.0, &[(1, 8.0), (3, 8.0)]);
    build.stats = stats_with_columns(1.0, &[(2, 4096.0), (4, 8.0)]);
    let mut join = hash_join_node(
        JoinKind::Inner,
        JoinDistribution::Shuffle,
        Some(JoinExecutionMode::Partitioned),
        vec![checked, direct],
        vec![probe, build],
        stats_with_columns(1.0, &[]),
    );
    let mut config = permissive_config(1);
    config.build_max_bytes = 32;
    config.build_min_bytes = 8192;
    place_node(&mut join, &config, &mut 0);
    let hash = expect_hash_join(&join);
    let [intent] = hash.build_runtime_filters.as_slice() else {
        panic!("only the direct key can build")
    };
    assert_eq!(intent.expr_order, 1);
    assert_column_ref(&intent.build_expr, 4);
    assert_probe_filter(&join.children[0], 0, 3);
    let expanded = expand_probe_set_across_join(
        &join,
        hash.condition.keys(),
        &[col_ref(2, "wide")],
        &mut placement_work(),
    )
    .unwrap();
    assert_eq!(expanded.len(), 1);
}

#[test]
fn only_unlimited_sorts_on_unchanged_columns_allow_early_pruning() {
    let probe = col_ref(1, "key");
    let other = col_ref(2, "other");
    let policy = ProbePushPolicy {
        allow_cross_exchange: true,
        cross_exchange: CrossExchangeMode::Unconditional,
        effects: &test_effect_query(),
    };
    let output = vec![out_col(1, "key"), out_col(2, "other")];
    for (key, offset, allowed) in [
        (other.clone(), None, true),
        (other.clone(), Some(1), false),
        (binary_expr(other.clone(), other), None, false),
    ] {
        let mut node = leaf(output.clone());
        node.kind = PhysicalPlanKind::Sort(crate::planner::payload::PlanSortNode {
            for_window: false,
            items: vec![sort_item(probe.clone()), sort_item(key)],
            analytic_partition_by: vec![],
            output_columns: output.clone(),
            offset,
            partition_limit: None,
            topn_type: None,
            distributed: false,
        });
        node.children = vec![leaf(output.clone())];
        assert_eq!(
            push_probe_down(
                &mut node,
                1,
                std::slice::from_ref(&probe),
                policy,
                &mut placement_work()
            )
            .unwrap(),
            allowed
        );
        assert!(node.probe_runtime_filters.is_empty());
        if allowed {
            assert_probe_filter(&node.children[0], 1, 1);
        } else {
            assert!(node.children[0].probe_runtime_filters.is_empty());
        }
    }
}

#[test]
fn top_n_and_partition_top_n_keep_their_original_candidates() {
    let probe = col_ref(1, "key");
    let policy = ProbePushPolicy {
        allow_cross_exchange: true,
        cross_exchange: CrossExchangeMode::Unconditional,
        effects: &test_effect_query(),
    };
    let output = vec![out_col(1, "key")];
    let sort = sort_item(probe.clone());
    for kind in [
        PhysicalPlanKind::TopN(crate::planner::physical::PhysicalTopNNode {
            allow_split: true,
            items: vec![sort.clone()],
            limit: Some(1),
            offset: None,
            phase: crate::planner::physical::TopNPhase::Final,
            is_split: false,
            with_ties: false,
        }),
        PhysicalPlanKind::Sort(crate::planner::payload::PlanSortNode {
            for_window: false,
            items: vec![sort.clone()],
            analytic_partition_by: vec![probe.clone()],
            output_columns: output.clone(),
            offset: None,
            partition_limit: Some(1),
            topn_type: None,
            distributed: false,
        }),
        PhysicalPlanKind::Limit(crate::planner::payload::PlanLimitNode {
            requires_order: false,
            limit: Some(1),
            offset: None,
            with_ties: false,
        }),
    ] {
        let mut node = leaf(output.clone());
        node.kind = kind;
        node.children = vec![leaf(output.clone())];
        assert!(
            !push_probe_down(
                &mut node,
                1,
                std::slice::from_ref(&probe),
                policy,
                &mut placement_work()
            )
            .unwrap()
        );
        assert!(node.probe_runtime_filters.is_empty());
        assert!(node.children[0].probe_runtime_filters.is_empty());
    }
}

#[test]
fn cardinality_check_only_allows_an_independent_outer_probe() {
    let outer = out_col(1, "outer");
    let result = out_col(2, "result");
    let input = hash_join_node(
        JoinKind::LeftOuter,
        JoinDistribution::Broadcast,
        None,
        vec![eq_cond(col_ref(1, "outer"), col_ref(2, "result"), false)],
        vec![leaf(vec![outer.clone()]), leaf(vec![result.clone()])],
        stats_with_columns(1.0, &[]),
    );
    let item = |id, name: &str, expr| ProjectItem {
        expr,
        output_name: name.into(),
        output_column_id: ColumnId::new_for_test(id),
    };
    let assertion = assertion_expression();
    let mut checked = out_col(4, "check");
    checked.value_type = assertion.value_type.clone();
    let mut project = project_node(
        vec![
            item(1, "outer", col_ref(1, "outer")),
            item(2, "result", col_ref(2, "result")),
            item(3, "alias", col_ref(2, "result")),
            item(4, "check", assertion),
        ],
        vec![outer, result, out_col(3, "alias"), checked],
        input,
    );
    let policy = ProbePushPolicy {
        allow_cross_exchange: true,
        cross_exchange: CrossExchangeMode::Unconditional,
        effects: &test_effect_query(),
    };
    for (id, name) in [(2, "result"), (3, "alias")] {
        assert!(
            !push_probe_down(
                &mut project,
                0,
                &[col_ref(id, name)],
                policy,
                &mut placement_work()
            )
            .unwrap()
        );
    }
    assert!(
        push_probe_down(
            &mut project,
            1,
            &[col_ref(1, "outer")],
            policy,
            &mut placement_work()
        )
        .unwrap()
    );
    assert!(project.probe_runtime_filters.is_empty());
    assert_probe_filter(&project.children[0], 1, 1);
}

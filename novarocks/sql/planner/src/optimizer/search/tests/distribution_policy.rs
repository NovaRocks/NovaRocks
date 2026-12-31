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
use crate::optimizer::cost::{BroadcastBasis, ClusterResourceProfile};
use crate::optimizer::options::JoinDistributionType::{self, Automatic, Broadcast, Partitioned};
use crate::optimizer::statistics::{Confidence, GroundedRows};
use PropertyAlternativeKind::{BroadcastJoin, ShuffleJoin, SingletonJoin};

fn winner(
    memo: &Memo,
    root: GroupId,
    policy: JoinDistributionType,
    limit: u64,
    workers: u32,
) -> Winner {
    let mut opts = CostOptions {
        join_distribution_type: policy,
        join_max_broadcast_table_size_bytes: limit,
        ..Default::default()
    };
    opts.apply_profile(ClusterResourceProfile {
        effective_backend_count: f64::from(workers),
        query_mem_limit_bytes: 1.,
    });
    let mut ctx = SearchContext::new_with_options_for_test(empty_stats_input(), opts);
    let required = PhysicalPropertySet::any();
    ctx.optimize_group(memo, root, &required).unwrap();
    let w = ctx.winners.remove(&(root, required)).unwrap();
    assert!(w.total_cost.is_finite());
    assert_eq!(
        w.operator_broadcast_decision.is_some(),
        w.alt_kind == BroadcastJoin
    );
    w
}

fn fixture(kind: JoinKind) -> (Memo, GroupId, GroupId, GroupId) {
    let (mut memo, root) = make_two_table_inner_join_memo_for_test();
    let (left, right) = inner_join_child_groups_for_test(&memo, root);
    let Operator::PhysicalHashJoin(join) = &mut memo.groups[root].physical_exprs[0].op else {
        unreachable!()
    };
    join.join_type = kind;
    if matches!(
        kind,
        JoinKind::LeftMark { .. } | JoinKind::NullAwareLeftAnti
    ) {
        join.condition = novarocks_physical_plan::HashJoinCondition::NullAwareEqual {
            member_relation: novarocks_scalar_types::KeyRelation::Identical,
            value_equal_keys: join.condition.keys().clone(),
            scope_keys: vec![],
            eligibility: None,
        };
    }
    if kind == JoinKind::RightOuter {
        join.build_side = HashJoinBuildSide::Left;
    }
    for (group, n, w) in [
        (left, 1_000_000., 9.),
        (right, 100_000., 9.),
        (root, 1_000_000., 18.),
    ] {
        set_group_logical_stats_for_test(&mut memo, group, n, w, Confidence::Exact);
    }
    (memo, root, left, right)
}

fn commute(memo: &mut Memo, root: GroupId) {
    let mut swapped = memo.groups[root].physical_exprs[0].clone();
    swapped.id = memo.next_expr_id();
    swapped.children.swap(0, 1);
    let Operator::PhysicalHashJoin(join) = &mut swapped.op else {
        unreachable!()
    };
    if join.join_type == JoinKind::LeftOuter {
        join.join_type = JoinKind::RightOuter;
        join.build_side = HashJoinBuildSide::Left;
    }
    let key = &mut join.condition.keys_mut()[0];
    std::mem::swap(&mut key.left, &mut key.right);
    memo.push_alternative(root, swapped);
}

/// Offer the opposite build side of one existing hash join.
fn flip(memo: &mut Memo, root: GroupId, index: usize) {
    let mut other = memo.groups[root].physical_exprs[index].clone();
    other.id = memo.next_expr_id();
    let Operator::PhysicalHashJoin(join) = &mut other.op else {
        unreachable!()
    };
    join.build_side = match join.build_side {
        HashJoinBuildSide::Left => HashJoinBuildSide::Right,
        HashJoinBuildSide::Right => HashJoinBuildSide::Left,
    };
    memo.push_alternative(root, other);
}

/// Known rows of one input at nine bytes each, or an unknown base with a
/// misleadingly small placeholder.
fn set_rows(memo: &mut Memo, group: GroupId, rows: Option<f64>) {
    set_group_logical_stats_for_test(memo, group, rows.unwrap_or(1.), 9., Confidence::Exact);
    if rows.is_none() {
        memo.groups[group]
            .logical_props
            .as_mut()
            .unwrap()
            .grounded_rows = GroundedRows::MissingBase;
    }
}

const PRESERVING: [JoinKind; 6] = [
    JoinKind::LeftSemi,
    JoinKind::LeftAnti,
    JoinKind::LeftOuter,
    JoinKind::RightSemi,
    JoinKind::RightAnti,
    JoinKind::RightOuter,
];

/// The preserved and the other input, with the original direction first and
/// the preserved build second.
fn both_directions(kind: JoinKind) -> (Memo, GroupId, GroupId, GroupId) {
    let (mut memo, root, left, right) = fixture(kind);
    let Operator::PhysicalHashJoin(join) = &mut memo.groups[root].physical_exprs[0].op else {
        unreachable!()
    };
    join.build_side = default_hash_join_build_side(kind).unwrap();
    let (preserved, other) = match join.build_side {
        HashJoinBuildSide::Right => (left, right),
        HashJoinBuildSide::Left => (right, left),
    };
    flip(&mut memo, root, 0);
    (memo, root, preserved, other)
}

#[test]
fn the_smaller_input_is_built_and_only_the_unpreserved_one_is_copied() {
    for kind in PRESERVING {
        let (mut memo, root, preserved, other) = both_directions(kind);
        // A small preserved input wins, and stays partitioned.
        set_rows(&mut memo, preserved, Some(1_000.));
        set_rows(&mut memo, other, Some(1_000_000.));
        for policy in [Automatic, Partitioned] {
            let w = winner(&memo, root, policy, 9_000, 3);
            assert_eq!((w.expr_index, w.alt_kind), (1, ShuffleJoin), "{kind:?}");
        }
        let w = winner(&memo, root, Broadcast, 0, 3);
        assert_eq!((w.expr_index, w.alt_kind), (0, BroadcastJoin), "{kind:?}");

        // A small unpreserved input keeps the original direction.
        set_rows(&mut memo, preserved, Some(1_000_000.));
        set_rows(&mut memo, other, Some(1_000.));
        for (policy, alt) in [
            (Automatic, BroadcastJoin),
            (Broadcast, BroadcastJoin),
            (Partitioned, ShuffleJoin),
        ] {
            let w = winner(&memo, root, policy, 9_000, 3);
            assert_eq!((w.expr_index, w.alt_kind), (0, alt), "{kind:?} {policy:?}");
        }
        // The size limit governs only the automatic choice.
        let w = winner(&memo, root, Automatic, 8_999, 3);
        assert_eq!((w.expr_index, w.alt_kind), (0, ShuffleJoin), "{kind:?}");
        let w = winner(&memo, root, Broadcast, 8_999, 3);
        assert_eq!((w.expr_index, w.alt_kind), (0, BroadcastJoin), "{kind:?}");
    }
}

#[test]
fn equal_costs_keep_the_original_direction() {
    for kind in PRESERVING {
        let (mut memo, root, preserved, other) = both_directions(kind);
        for group in [preserved, other] {
            set_rows(&mut memo, group, Some(1_000.));
        }
        let w = winner(&memo, root, Partitioned, 0, 3);
        assert_eq!((w.expr_index, w.alt_kind), (0, ShuffleJoin), "{kind:?}");
    }
}

#[test]
fn a_missing_base_never_discards_the_only_direction_the_policy_can_use() {
    for kind in PRESERVING {
        for (preserved_rows, other_rows, expected) in [
            // Only the preserved size is known. It is built partitioned,
            // unless a copy is requested, which only the other side allows.
            (
                Some(10.),
                None,
                [(1, ShuffleJoin), (0, BroadcastJoin), (1, ShuffleJoin)],
            ),
            (
                None,
                Some(10.),
                [(0, BroadcastJoin), (0, BroadcastJoin), (0, ShuffleJoin)],
            ),
            (
                None,
                None,
                [(0, ShuffleJoin), (0, BroadcastJoin), (0, ShuffleJoin)],
            ),
        ] {
            let (mut memo, root, preserved, other) = both_directions(kind);
            set_rows(&mut memo, preserved, preserved_rows);
            set_rows(&mut memo, other, other_rows);
            for (policy, expected) in [Automatic, Broadcast, Partitioned]
                .into_iter()
                .zip(expected)
            {
                let w = winner(&memo, root, policy, 90, 3);
                assert_eq!((w.expr_index, w.alt_kind), expected, "{kind:?} {policy:?}");
            }
        }
    }
}

#[test]
fn automatic_limit_is_inclusive_and_independent_of_replication_and_query_memory() {
    let (mut memo, root, _, right) = fixture(JoinKind::Inner);
    for limit in [0, 899_999] {
        assert_eq!(
            winner(&memo, root, Automatic, limit, 3).alt_kind,
            ShuffleJoin
        );
    }
    let w = winner(&memo, root, Automatic, 900_000, 3);
    let decision = w.operator_broadcast_decision.unwrap();
    assert_eq!(decision.policy, Automatic);
    assert_eq!(decision.basis, BroadcastBasis::Eligible);
    assert_eq!(decision.build_side, HashJoinBuildSide::Right);
    assert_eq!(decision.build_bytes, 900_000.);
    assert_eq!(decision.grounded_bytes, Some(900_000.));
    assert_eq!(decision.limit_bytes, 900_000);
    assert_eq!(decision.costing_workers, 3);
    assert_eq!(w.cost_estimate.network_cost, 2_700_000.);
    for n in [3., 16.] {
        let mut opts = CostOptions {
            join_max_broadcast_table_size_bytes: 900_000,
            ..Default::default()
        };
        opts.apply_profile(ClusterResourceProfile {
            effective_backend_count: n,
            ..Default::default()
        });
        let ctx = SearchContext::new_with_options_for_test(empty_stats_input(), opts);
        let mut work = CompileCheckpoints::try_new(ctx.control, CompilePhase::Validate).unwrap();
        let choices =
            distribution::candidates(&ctx, &memo, root, &PhysicalPropertySet::any(), &mut work)
                .unwrap();
        let bc = choices[0].iter().find_map(|c| c.decision).unwrap();
        assert_eq!(bc.grounded_bytes, decision.grounded_bytes);
        assert_eq!(f64::from(bc.costing_workers), n);
    }
    let w = winner(&memo, root, Automatic, 900_000, 16);
    assert_eq!(w.alt_kind, ShuffleJoin);
    assert_eq!(w.cost_estimate.network_cost, 9_900_000.);
    // An intermediate join with no usable NDV still has a cost estimate.
    memo.groups[right]
        .logical_props
        .as_mut()
        .unwrap()
        .grounded_rows = GroundedRows::Unbounded;
    assert_eq!(
        winner(&memo, root, Automatic, u64::MAX, 3).alt_kind,
        ShuffleJoin
    );
    let forced = winner(&memo, root, Broadcast, 0, 3)
        .operator_broadcast_decision
        .unwrap();
    assert_eq!(forced.basis, BroadcastBasis::Forced);
    assert_eq!(forced.grounded_bytes, None);
}

#[test]
fn forced_distribution_respects_static_join_capabilities() {
    use JoinKind::*;
    for kind in [
        Inner,
        LeftOuter,
        LeftSemi,
        LeftAnti,
        RightOuter,
        FullOuter,
        LeftMark {
            nullable: true,
            mark: ColumnId(99),
        },
        NullAwareLeftAnti,
    ] {
        let (memo, root, _, _) = fixture(kind);
        let forced = winner(&memo, root, Broadcast, 0, 16);
        let part = winner(&memo, root, Partitioned, 0, 3);
        match kind {
            FullOuter => {
                assert_eq!(forced.alt_kind, ShuffleJoin);
                assert_eq!(part.alt_kind, ShuffleJoin);
            }
            _ => {
                assert_eq!(
                    forced.operator_broadcast_decision.unwrap().basis,
                    BroadcastBasis::Forced
                );
                if matches!(kind, LeftMark { .. } | NullAwareLeftAnti) {
                    assert_eq!(part.alt_kind, SingletonJoin);
                    assert_eq!(
                        winner(&memo, root, Partitioned, 900_000, 3).alt_kind,
                        SingletonJoin
                    );
                    assert_eq!(winner(&memo, root, Automatic, 0, 3).alt_kind, SingletonJoin);
                } else {
                    assert_eq!(part.alt_kind, ShuffleJoin);
                }
            }
        }
    }
}

#[test]
fn forced_broadcast_copies_the_same_unpreserved_input_even_with_private_keys() {
    for private in [false, true] {
        let (mut memo, root, left, right) = fixture(JoinKind::LeftOuter);
        commute(&mut memo, root);
        if private {
            for (idx, side) in [(0, 1), (1, 0)] {
                let id = ColumnId(900 + idx as u32);
                let expr = intern_typed(
                    &mut memo.scalars,
                    &minus_int(test_col(2, "b_id"), 52),
                    crate::optimizer::test_optimizer_control(),
                )
                .unwrap();
                let group = memo.new_group(MExpr {
                    id: memo.next_expr_id(),
                    op: Operator::PhysicalProject(ProjectOp {
                        items: vec![ScalarProjectItem {
                            expr,
                            output_name: "key".into(),
                            output_column_id: id,
                            expr_display: None,
                        }],
                        output_qualifier: None,
                    }),
                    children: vec![right],
                });
                set_group_logical_stats_for_test(
                    &mut memo,
                    group,
                    100_000.,
                    18.,
                    Confidence::Exact,
                );
                let projected = intern_typed(
                    &mut memo.scalars,
                    &test_col(id.0, "key"),
                    crate::optimizer::test_optimizer_control(),
                )
                .unwrap();
                let form = &mut memo.groups[root].physical_exprs[idx];
                form.children[side] = group;
                let Operator::PhysicalHashJoin(join) = &mut form.op else {
                    unreachable!()
                };
                let key = &mut join.condition.keys_mut()[0];
                if side == 1 {
                    key.right = projected;
                    key.facts.private_right = Some(id);
                } else {
                    key.left = projected;
                    key.facts.private_left = Some(id);
                }
            }
        }
        // A direction that builds the preserved input is cheaper to
        // partition but cannot be copied.
        for index in 0..2 {
            flip(&mut memo, root, index);
        }
        let opts = CostOptions {
            join_distribution_type: Broadcast,
            join_max_broadcast_table_size_bytes: 0,
            ..Default::default()
        };
        let ctx = SearchContext::new_with_options_for_test(empty_stats_input(), opts);
        let mut work = CompileCheckpoints::try_new(ctx.control, CompilePhase::Validate).unwrap();
        let choices =
            distribution::candidates(&ctx, &memo, root, &PhysicalPropertySet::any(), &mut work)
                .unwrap();
        for (form, candidates) in memo.groups[root].physical_exprs.iter().zip(&choices) {
            let Operator::PhysicalHashJoin(join) = &form.op else {
                unreachable!()
            };
            let built = form.children[join.build_side.input_ordinal()];
            let input = if private && built != left {
                memo.groups[built].physical_exprs[0].children[0]
            } else {
                built
            };
            let kinds = candidates
                .iter()
                .map(|c| &c.requirement.kind)
                .collect::<Vec<_>>();
            if input == right {
                assert_eq!(kinds, [&BroadcastJoin]);
            } else {
                assert!(kinds.is_empty());
            }
        }
        let forced = winner(&memo, root, Broadcast, 0, 16);
        let cheaper = winner(&memo, root, Partitioned, 0, 16);
        assert!(cheaper.total_cost < forced.total_cost);
        assert_eq!((forced.expr_index, forced.alt_kind), (0, BroadcastJoin));
    }
}

#[test]
fn missing_base_uses_known_small_side_or_original_direction_independent_of_placeholder() {
    for placeholder in [1., 100_000_000.] {
        for (known, expected, alt) in [
            (Some(0), 1, BroadcastJoin),
            (Some(1), 0, BroadcastJoin),
            (None, 0, ShuffleJoin),
        ] {
            let (mut memo, root, left, right) = fixture(JoinKind::Inner);
            commute(&mut memo, root);
            for (pos, group) in [left, right].into_iter().enumerate() {
                let p = memo.groups[group].logical_props.as_mut().unwrap();
                if Some(pos) == known {
                    p.row_count = 10.;
                    p.grounded_rows = GroundedRows::known(10.);
                } else {
                    p.row_count = placeholder;
                    p.grounded_rows = GroundedRows::MissingBase;
                }
            }
            for (policy, distribution) in [
                (Automatic, alt),
                (Broadcast, BroadcastJoin),
                (Partitioned, ShuffleJoin),
            ] {
                let w = winner(&memo, root, policy, 90, 3);
                assert_eq!((w.expr_index, w.alt_kind), (expected, distribution));
            }
            let w = winner(&memo, root, Automatic, 89, 3);
            assert_eq!((w.expr_index, w.alt_kind), (0, ShuffleJoin));
        }
    }
}

#[test]
fn only_the_missing_partition_incurs_an_additional_exchange() {
    for reuse in [true, false] {
        let (mut memo, root, left, right) = make_join_over_prepartitioned_children_for_test();
        let scan = memo.groups[right].physical_exprs[0].children[0];
        if !reuse {
            memo.groups[root].physical_exprs[0].children[1] = scan;
        }
        for group in [left, right, scan] {
            set_group_logical_stats_for_test(&mut memo, group, 10., 9., Confidence::Exact);
        }
        let w = winner(&memo, root, Partitioned, 0, 3);
        assert_eq!(w.operator_cost_estimate.network_cost, 0.);
        // Each side crosses the network once, whether explicit or enforced.
        assert_eq!(w.cost_estimate.network_cost, 180.);
        let mut ctx = SearchContext::new_for_test(empty_stats_input());
        ctx.cost_options.join_distribution_type = Partitioned;
        ctx.optimize_group(&memo, root, &PhysicalPropertySet::any())
            .unwrap();
        let extra: f64 = memo.groups[root].physical_exprs[0]
            .children
            .iter()
            .zip(w.child_props)
            .flat_map(|(child, req)| {
                ctx.winners[&(*child, req)]
                    .enforcers
                    .iter()
                    .map(|step| &step.cost_estimate)
            })
            .map(|c| c.network_cost)
            .sum();
        assert_eq!(extra, if reuse { 0. } else { 90. });
    }
}

#[test]
fn automatic_broadcast_uses_filtered_evidence_even_when_costs_are_lower() {
    use crate::common::{BinOp, LiteralValue};
    use crate::optimizer::memo::LogicalProperties;
    use crate::optimizer::scalar::HashableLiteral;
    use crate::optimizer::statistics::{ColumnStatistic, GroundedColumn};
    use arrow::datatypes::DataType;
    use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType};

    for (op, rows, d, estimate, grounded, eligible) in [
        (
            BinOp::Eq,
            120_000_000.,
            Some(10.),
            97_200_000.,
            108_000_000.,
            false,
        ),
        (
            BinOp::Lt,
            2_000_000_000.,
            Some(2.),
            18_000_000_000.,
            18_000_000_000.,
            false,
        ),
        (BinOp::Lt, 2_000_000_000., None, 180_000., 180_000., true),
    ] {
        let (mut memo, root, _, right) = fixture(JoinKind::Inner);
        let props = memo.groups[right].logical_props.as_ref().unwrap();
        let outputs = props.output_columns.clone();
        let mut stats = props.statistics();
        stats.output_row_count = rows;
        stats.grounded_rows = GroundedRows::Known(rows);
        let id = ColumnId(10_000);
        let mut stat = ColumnStatistic::for_type(&DataType::Int64);
        if let Some(n) = d {
            stat = stat.with_known_ndv(
                n,
                Confidence::Exact,
                crate::optimizer::stats_input::StatsSource::TestFixture,
            );
        }
        stat.nulls_estimated = true;
        stat.nulls_fraction = if op == BinOp::Eq { 0.1 } else { 0. };
        stat.min_value = 0.;
        stat.max_value = 1_000_000.;
        stat.grounded = GroundedColumn {
            ndv: d,
            nulls: (op == BinOp::Lt).then_some(0.),
            bounds: Some((0., 1_000_000.)),
        };
        stats.column_statistics.insert(id, stat);
        let k = memo.scalars.intern(
            crate::optimizer::scalar::ScalarNode::ColumnRef(id),
            FunctionValueType::new(DataType::Int64, true),
        );
        let v = memo.scalars.intern(
            crate::optimizer::scalar::ScalarNode::Literal(HashableLiteral(LiteralValue::Int(10))),
            FunctionValueType::new(DataType::Int64, false),
        );
        let pred = memo
            .scalars
            .test_intern_operator(op, k, v, DecimalOverflowPolicy::OutputNull);
        let ctx =
            SearchContext::new_with_options_for_test(empty_stats_input(), CostOptions::default());
        let mut work = CompileCheckpoints::try_new(ctx.control, CompilePhase::Validate).unwrap();
        let stats =
            crate::optimizer::stats::filter_statistics(&memo.scalars, stats, &[pred], &mut work)
                .unwrap();
        assert!((stats.output_row_count * stats.avg_row_size() - estimate).abs() < 0.001);
        assert!((crate::optimizer::cost::grounded_bytes(&stats).unwrap() - grounded).abs() < 0.001);
        memo.groups[right].logical_props = Some(LogicalProperties::from_statistics(outputs, stats));
        let choices =
            distribution::candidates(&ctx, &memo, root, &PhysicalPropertySet::any(), &mut work)
                .unwrap();
        assert_eq!(choices[0].iter().any(|c| c.decision.is_some()), eligible);
    }
}

/// The estimate is taken as given: nothing checks the distinct count against the
/// input's size, so an outdated low count makes a large grouped side eligible.
#[test]
fn a_grouped_side_is_broadcast_when_its_distinct_count_is_low() {
    use crate::optimizer::stats_input::{
        BaseColumnStatistics, BaseTableStatistics, QueryStatsSnapshot, StatValue, StatsRef,
        StatsSource,
    };

    // One BIGINT key is 9 bytes wide, so 100 groups take 900 bytes and 1e9 groups
    // take 9 GB. The default limit is 100 MiB.
    for (ndv, groups, eligible) in [(100., 100., true), (1_000_000_000., 1_000_000_000., false)] {
        let (mut memo, root, _, right) = fixture(JoinKind::Inner);
        let key = crate::analysis::OutputColumn {
            column_id: ColumnId(2),
            name: "b_id".into(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
            is_internal: false,
        };
        let Operator::PhysicalScan(mut scan) = memo.groups[right].physical_exprs[0].op.clone()
        else {
            unreachable!()
        };
        scan.columns = vec![key.clone()];
        scan.stats_ref = Some(StatsRef::new(1));
        let input = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::PhysicalScan(scan),
            children: vec![],
        });
        let group_by = intern_typed(
            &mut memo.scalars,
            &test_col(2, "b_id"),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        let grouped = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalAggregate(LogicalAggregateOp::single(
                vec![group_by],
                vec![],
                AggregateOutputLayout::new(vec![key.clone()], vec![]),
                vec![key],
            )),
            children: vec![input],
        });

        let mut column = BaseColumnStatistics::missing("b_id");
        column.ndv = StatValue::known(ndv, Confidence::Estimated, StatsSource::IcebergPuffin);
        let mut tables = QueryStatsSnapshot::empty();
        tables.insert(
            StatsRef::new(1),
            "db.right_t",
            BaseTableStatistics {
                row_count: StatValue::known(
                    1_000_000_000,
                    Confidence::Exact,
                    StatsSource::IcebergManifest,
                ),
                columns: HashMap::from([("b_id".to_string(), column)]),
                source: StatsSource::IcebergManifest,
            },
        );
        let ctx = SearchContext::new_with_options_for_test(
            OptimizerStatsInput::from_query_stats(&tables),
            CostOptions::default(),
        );
        crate::optimizer::stats::derive_group_statistics(&mut memo, &ctx.stats_input, ctx.control)
            .unwrap();
        assert_eq!(
            memo.groups[grouped]
                .logical_props
                .as_ref()
                .unwrap()
                .grounded_rows,
            GroundedRows::Known(groups)
        );

        memo.groups[root].physical_exprs[0].children[1] = grouped;
        let mut work = CompileCheckpoints::try_new(ctx.control, CompilePhase::Validate).unwrap();
        let choices =
            distribution::candidates(&ctx, &memo, root, &PhysicalPropertySet::any(), &mut work)
                .unwrap();
        assert_eq!(choices[0].iter().any(|c| c.decision.is_some()), eligible);
    }
}

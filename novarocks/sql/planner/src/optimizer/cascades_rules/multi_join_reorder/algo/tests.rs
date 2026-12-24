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

//! Compare candidate costs and row multisets before join order selection.

use super::*;
use crate::analysis::{BinOp, ExprKind, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::scalar::ScalarArena;

use crate::optimizer::statistics::{ColumnStatistic, Confidence};
use crate::planner::optimizer_bridge::scalar::intern_typed;
use std::collections::HashMap;

fn col_ref(id: u32) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId::new_for_test(id + 1),
            qualifier: None,
            column: format!("c{id}"),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int64,
            false,
        ),
    }
}

fn eq(l: TypedExpr, r: TypedExpr) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        BinOp::Eq,
        l,
        r,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn atom_stats(col_id: u32, rows: f64, ndv: f64) -> Statistics {
    let mut cs = HashMap::new();
    cs.insert(
        ColumnId::new_for_test(col_id + 1),
        ColumnStatistic {
            min_value: 0.0,
            max_value: ndv,
            nulls_fraction: 0.0,
            width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
            ..ColumnStatistic::for_test_with_ndv(ndv, Confidence::Estimated)
        },
    );
    Statistics {
        output_row_count: rows,
        row_count_confidence: Confidence::Estimated,
        row_layout: cs.keys().copied().collect(),
        column_statistics: cs,
        ..Default::default()
    }
}

#[test]
fn join_self_cost_penalizes_cross_join_above_equi_join() {
    let left = atom_stats(0, 10_000.0, 10_000.0);
    let right = atom_stats(1, 10_000.0, 10_000.0);
    let output = atom_stats(2, 1_000.0, 1_000.0);

    let equi_cost = join_self_cost(&left, &right, &output, JoinKind::Inner, 1.0);
    let cross_cost = join_self_cost(&left, &right, &output, JoinKind::Cross, 1.0);

    assert!(cross_cost > equi_cost * 10.0);
}

#[test]
fn join_self_cost_accounts_for_output_size() {
    let left = atom_stats(0, 10_000.0, 10_000.0);
    let right = atom_stats(1, 10_000.0, 10_000.0);
    let small_output = atom_stats(2, 100.0, 100.0);
    let large_output = atom_stats(3, 100_000.0, 100_000.0);

    assert!(
        join_self_cost(&left, &right, &large_output, JoinKind::Inner, 1.0)
            > join_self_cost(&left, &right, &small_output, JoinKind::Inner, 1.0)
    );
}

#[test]
fn join_self_cost_accounts_for_predicate_complexity() {
    let left = atom_stats(0, 10_000.0, 10_000.0);
    let right = atom_stats(1, 10_000.0, 10_000.0);
    let output = atom_stats(2, 1_000.0, 1_000.0);
    let mut arena = ScalarArena::new();
    let single_key = pred(&mut arena, eq(col_ref(0), col_ref(1)));
    let second_key = pred(&mut arena, eq(col_ref(2), col_ref(3)));
    let complex_predicate = combine_and_scalar(
        &mut arena,
        vec![single_key, second_key],
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();

    let single_key_complexity = join_predicate_complexity(&arena, Some(single_key));
    let complex_predicate_complexity = join_predicate_complexity(&arena, Some(complex_predicate));

    assert!(complex_predicate_complexity > single_key_complexity);
    assert!(
        join_self_cost(
            &left,
            &right,
            &output,
            JoinKind::Inner,
            complex_predicate_complexity
        ) > join_self_cost(
            &left,
            &right,
            &output,
            JoinKind::Inner,
            single_key_complexity
        )
    );
}

fn pred(arena: &mut ScalarArena, expr: TypedExpr) -> ScalarId {
    intern_typed(
        arena,
        &expr,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
}

/// Left-deep path chain over `n` atoms: c_i = c_{i+1} for i in 0..n-1.
fn path_graph(n: usize, arena: &mut ScalarArena) -> MultiJoinGraph {
    let atoms: Vec<usize> = (0..n).map(|i| 100 + i).collect();
    let atom_stats: Vec<Statistics> = (0..n)
        .map(|i| atom_stats(i as u32, 10_000.0, 1_000.0))
        .collect();
    let predicates: Vec<(ScalarId, u32)> = (0..n.saturating_sub(1))
        .map(|i| {
            (
                pred(arena, eq(col_ref(i as u32), col_ref(i as u32 + 1))),
                (1u32 << i) | (1u32 << (i + 1)),
            )
        })
        .collect();
    MultiJoinGraph {
        atoms,
        atom_stats,
        predicates,
        chain_join_groups: vec![],
        equi_classes: vec![],
    }
}

/// Two equi-join pairs (0,1) and (2,3) bridged by 1=2, so the only way to
/// join the two pairs without a cross join is the bushy (0⋈1)⋈(2⋈3).
fn two_pairs_graph(arena: &mut ScalarArena) -> MultiJoinGraph {
    MultiJoinGraph {
        atoms: vec![100, 101, 102, 103],
        atom_stats: vec![
            atom_stats(0, 1_000_000.0, 1_000_000.0),
            atom_stats(1, 1_000_000.0, 1_000_000.0),
            atom_stats(2, 1_000_000.0, 1_000_000.0),
            atom_stats(3, 1_000_000.0, 1_000_000.0),
        ],
        predicates: vec![
            (pred(arena, eq(col_ref(0), col_ref(1))), 0b0011),
            (pred(arena, eq(col_ref(2), col_ref(3))), 0b1100),
            (pred(arena, eq(col_ref(1), col_ref(2))), 0b0110),
        ],
        chain_join_groups: vec![],
        equi_classes: vec![],
    }
}

fn is_bushy(tree: &JoinTree) -> bool {
    matches!(
        tree,
        JoinTree::Join { left, right, .. }
            if matches!(**left, JoinTree::Join { .. })
                && matches!(**right, JoinTree::Join { .. })
    )
}

#[test]
fn dp_covers_chains_up_to_ten_atoms() {
    // The DP internal ceiling must honor the configured max_dp (10), not the
    // old hardcoded 8. A 10-atom connected chain must produce a DP plan.
    let mut arena = ScalarArena::new();
    let graph10 = path_graph(10, &mut arena);
    assert!(
        dp(
            sql_catalog![Value],
            &graph10,
            &mut arena,
            &crate::compiler::SqlCompileControl::unbounded()
        )
        .unwrap()
        .is_some(),
        "DP must enumerate a 10-atom chain (was capped at 8)"
    );
    let graph9 = path_graph(9, &mut arena);
    assert!(
        dp(
            sql_catalog![Value],
            &graph9,
            &mut arena,
            &crate::compiler::SqlCompileControl::unbounded()
        )
        .unwrap()
        .is_some(),
        "DP must enumerate a 9-atom chain"
    );
    // Beyond the safety ceiling (12) DP bails (greedy/left-deep take over).
    let graph13 = path_graph(13, &mut arena);
    assert!(
        dp(
            sql_catalog![Value],
            &graph13,
            &mut arena,
            &crate::compiler::SqlCompileControl::unbounded()
        )
        .unwrap()
        .is_none(),
        "DP bails past the 12-atom ceiling"
    );
}

#[test]
fn greedy_produces_bushy_orders() {
    // Greedy must enumerate bushy shapes (two join sub-trees), not only
    // left-deep spines, so it can find (0⋈1)⋈(2⋈3).
    let mut arena = ScalarArena::new();
    let graph = two_pairs_graph(&mut arena);
    let trees = greedy_topk(
        sql_catalog![Value],
        &graph,
        10,
        &mut arena,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert!(
        trees.iter().any(is_bushy),
        "greedy must produce at least one bushy order; got {} trees",
        trees.len()
    );
}

/// Star schema: a big fact atom (0) equi-joined to two small dim atoms (1,2).
fn star_graph(arena: &mut ScalarArena) -> MultiJoinGraph {
    MultiJoinGraph {
        atoms: vec![100, 101, 102],
        atom_stats: vec![
            atom_stats(0, 1_000_000.0, 1_000_000.0), // fact
            atom_stats(1, 100.0, 100.0),             // dim1
            atom_stats(2, 50.0, 50.0),               // dim2
        ],
        // fact.c0 = dim1.c1 (atoms 0,1) ; fact.c0b = dim2.c2 (atoms 0,2)
        predicates: vec![
            (pred(arena, eq(col_ref(0), col_ref(1))), 0b011),
            (pred(arena, eq(col_ref(0), col_ref(2))), 0b101),
        ],
        chain_join_groups: vec![],
        equi_classes: vec![],
    }
}

#[test]
fn left_deep_starts_from_largest_and_prefers_equi() {
    let mut arena = ScalarArena::new();
    let graph = star_graph(&mut arena);
    let tree = left_deep(
        sql_catalog![Value],
        &graph,
        &mut arena,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
    .expect("left-deep over 3 atoms");
    // Left-deep shape: ((fact ⋈ dim) ⋈ dim). The deepest-left leaf is the
    // fact atom (100, the largest), reached by descending left children.
    let mut node = &tree;
    let mut depth = 0;
    loop {
        match node {
            JoinTree::Join { left, .. } => {
                node = left;
                depth += 1;
            }
            JoinTree::Leaf(g) => {
                assert_eq!(*g, 100, "left-deep base must be the largest (fact) atom");
                break;
            }
        }
    }
    assert_eq!(depth, 2, "3 atoms -> 2 joins -> left spine depth 2");
}

#[test]
fn enumerate_orders_produces_candidates_and_dedups() {
    let mut arena = ScalarArena::new();
    let graph = star_graph(&mut arena);
    let trees = enumerate_orders(
        sql_catalog![Value],
        &graph,
        ReorderCaps::default(),
        &mut arena,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert!(!trees.is_empty(), "should enumerate at least one order");
    // All candidates must be 3-atom join trees (2 joins).
    for t in &trees {
        assert_eq!(count_leaves(t), 3);
    }
    // Dedup: no two identical shapes.
    let mut shapes: Vec<String> = trees.iter().map(|t| format!("{t:?}")).collect();
    shapes.sort();
    let n = shapes.len();
    shapes.dedup();
    assert_eq!(shapes.len(), n, "candidates must be deduplicated");
}

fn count_leaves(t: &JoinTree) -> usize {
    match t {
        JoinTree::Leaf(_) => 1,
        JoinTree::Join { left, right, .. } => count_leaves(left) + count_leaves(right),
    }
}

#[test]
fn subset_iter_enumerates_k_subsets() {
    // universe = 0b111 (3 bits), k = 2 -> {011, 101, 110}.
    let subsets: Vec<u32> = SubsetIter::new(0b111, 2).collect();
    assert_eq!(subsets.len(), 3);
    for s in &subsets {
        assert_eq!(s.count_ones(), 2);
        assert_eq!(s & !0b111, 0, "subset within universe");
    }
    let mut sorted = subsets.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(sorted.len(), 3, "distinct 2-subsets");
}

use super::super::EquiClass;

/// A path chain (`c_i = c_{i+1}`) whose columns all belong to ONE
/// equivalence class spanning every atom, so any atom pair is transitively
/// equi-joinable though only consecutive literal edges exist.
fn transitive_path_graph(n: usize, arena: &mut ScalarArena) -> MultiJoinGraph {
    let mut graph = path_graph(n, arena);
    let columns: Vec<ColumnId> = (0..n)
        .map(|i| ColumnId::new_for_test(i as u32 + 1))
        .collect();
    let reps: Vec<(usize, ScalarId)> = (0..n)
        .map(|i| {
            (
                i,
                intern_typed(
                    arena,
                    &col_ref(i as u32),
                    &crate::compiler::SqlCompileControl::unbounded(),
                )
                .unwrap(),
            )
        })
        .collect();
    graph.equi_classes = vec![EquiClass {
        columns,
        reps,
        has_multi_column_atom: false,
    }];
    graph
}

#[test]
fn connecting_condition_synthesizes_transitive_edge() {
    // Path c1=c2, c2=c3 (atoms A,B,C). Joining A and C directly has no
    // literal edge, so exactly one transitive equi is synthesized.
    let mut arena = ScalarArena::new();
    let graph = transitive_path_graph(3, &mut arena);
    let parts = connecting_condition_scalars(
        sql_catalog![Value],
        &graph,
        0b001,
        0b100,
        &mut arena,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert_eq!(parts.len(), 1, "one synthesized transitive A-C edge");
    assert!(
        has_equijoin_predicate(&arena, parts[0]),
        "synthesized edge is an equi"
    );
}

#[test]
fn connecting_condition_drops_redundant_same_class_equi() {
    // {A,C} ⋈ {B}: both literal edges a=b and b=c cross the cut, but they
    // belong to the same class, so only ONE equi is kept (no selectivity
    // double-count). This cut only becomes reachable via the transitive edge.
    let mut arena = ScalarArena::new();
    let graph = transitive_path_graph(3, &mut arena);
    let parts = connecting_condition_scalars(
        sql_catalog![Value],
        &graph,
        0b101,
        0b010,
        &mut arena,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert_eq!(parts.len(), 1, "redundant same-class equi dropped");
}

#[test]
fn connecting_condition_unchanged_for_simple_literal_join() {
    // A ⋈ B on the literal a=b: the kept part is exactly that literal (same
    // interned scalar), so ordinary joins are byte-identical to before M4.
    let mut arena = ScalarArena::new();
    let graph = transitive_path_graph(2, &mut arena);
    let literal = graph.predicates[0].0;
    let parts = connecting_condition_scalars(
        sql_catalog![Value],
        &graph,
        0b01,
        0b10,
        &mut arena,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert_eq!(parts, vec![literal], "literal kept verbatim, no synthesis");
}

/// 3 atoms A(tiny) - B(huge) - C(tiny), path a=b, b=c. With `with_class`, the
/// class {a,b,c} spans all three, so A and C are transitively equi-joinable.
fn three_atom_transitive(arena: &mut ScalarArena, with_class: bool) -> MultiJoinGraph {
    let predicates = vec![
        (pred(arena, eq(col_ref(0), col_ref(1))), 0b011),
        (pred(arena, eq(col_ref(1), col_ref(2))), 0b110),
    ];
    let equi_classes = if with_class {
        vec![EquiClass {
            has_multi_column_atom: false,
            columns: vec![
                ColumnId::new_for_test(1),
                ColumnId::new_for_test(2),
                ColumnId::new_for_test(3),
            ],
            reps: vec![
                (
                    0,
                    intern_typed(
                        arena,
                        &col_ref(0),
                        &crate::compiler::SqlCompileControl::unbounded(),
                    )
                    .unwrap(),
                ),
                (
                    1,
                    intern_typed(
                        arena,
                        &col_ref(1),
                        &crate::compiler::SqlCompileControl::unbounded(),
                    )
                    .unwrap(),
                ),
                (
                    2,
                    intern_typed(
                        arena,
                        &col_ref(2),
                        &crate::compiler::SqlCompileControl::unbounded(),
                    )
                    .unwrap(),
                ),
            ],
        }]
    } else {
        vec![]
    };
    MultiJoinGraph {
        atoms: vec![100, 101, 102],
        atom_stats: vec![
            atom_stats(0, 10.0, 10.0),
            atom_stats(1, 1_000_000_000.0, 1_000_000_000.0),
            atom_stats(2, 10.0, 10.0),
        ],
        predicates,
        chain_join_groups: vec![],
        equi_classes,
    }
}

fn joins_a_and_c_directly(tree: &JoinTree) -> bool {
    fn leaf_is(t: &JoinTree, id: usize) -> bool {
        matches!(t, JoinTree::Leaf(g) if *g == id)
    }
    match tree {
        JoinTree::Leaf(_) => false,
        JoinTree::Join { left, right, .. } => {
            (leaf_is(left, 100) && leaf_is(right, 102))
                || (leaf_is(left, 102) && leaf_is(right, 100))
                || joins_a_and_c_directly(left)
                || joins_a_and_c_directly(right)
        }
    }
}

#[test]
fn enumeration_offers_transitive_join_candidate_only_with_class() {
    // The transitive edge's job is to make A⋈C a *reachable* equi-join
    // candidate (whether the cost search picks it is a separate, stats-driven
    // decision). With the class, greedy enumerates an (A⋈C)⋈B order; without
    // it, the path ends A and C can never be joined directly (it would be a
    // cross join, which the enumeration rejects).
    let mut arena = ScalarArena::new();
    let with_class = three_atom_transitive(&mut arena, true);
    let trees = greedy_topk(
        sql_catalog![Value],
        &with_class,
        10,
        &mut arena,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert!(
        trees.iter().any(joins_a_and_c_directly),
        "transitive edge makes the (A⋈C)⋈B order a reachable candidate"
    );

    let plain = three_atom_transitive(&mut arena, false);
    let plain_trees = greedy_topk(
        sql_catalog![Value],
        &plain,
        10,
        &mut arena,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert!(
        !plain_trees.iter().any(joins_a_and_c_directly),
        "without the class, A and C are never joined directly (no edge)"
    );
}

#[test]
fn no_transitive_edge_without_equivalence_class() {
    // The gap before M4: with the class cleared, joining the path ends A and
    // C yields no connecting predicate at all.
    let mut arena = ScalarArena::new();
    let mut graph = transitive_path_graph(3, &mut arena);
    graph.equi_classes.clear();
    let parts = connecting_condition_scalars(
        sql_catalog![Value],
        &graph,
        0b001,
        0b100,
        &mut arena,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert!(parts.is_empty(), "no class, no A-C edge — the original gap");
}

#[test]
fn transitive_class_synthesis_is_bounded() {
    // A k-atom equivalence class must not explode: every singleton-vs-
    // singleton cut yields exactly ONE equi (never the C(k,2) closure), and
    // interning collapses the distinct synthesized edges to a polynomial
    // bound — the structural guard against the rolled-back gap2 OOM.
    let mut arena = ScalarArena::new();
    let k = 12usize; // DP safety ceiling
    let graph = transitive_path_graph(k, &mut arena);
    let mut distinct = std::collections::HashSet::new();
    for i in 0..k {
        for j in 0..k {
            if i == j {
                continue;
            }
            let parts = connecting_condition_scalars(
                sql_catalog![Value],
                &graph,
                1u32 << i,
                1u32 << j,
                &mut arena,
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
            assert_eq!(parts.len(), 1, "one equi per atom pair, never the closure");
            distinct.insert(format!("{:?}", parts[0]));
        }
    }
    assert!(
        distinct.len() <= 2 * k * k,
        "distinct edges polynomially bounded, got {}",
        distinct.len()
    );
    assert!(
        dp(
            sql_catalog![Value],
            &graph,
            &mut arena,
            &crate::compiler::SqlCompileControl::unbounded()
        )
        .unwrap()
        .is_some(),
        "DP completes for k=12 class"
    );
}

type Row = std::collections::BTreeMap<ColumnId, Option<i64>>;

fn product(left: &[Row], right: &[Row]) -> Vec<Row> {
    left.iter()
        .flat_map(|l| {
            right.iter().map(move |r| {
                let mut row = l.clone();
                row.extend(r.iter().map(|(&id, &value)| (id, value)));
                row
            })
        })
        .collect()
}

// A join only retains TRUE. In a conjunction, FALSE and UNKNOWN both
// disqualify the row, including when a NULL occurs in a synthesized edge.
fn matches_row(arena: &ScalarArena, expr: ScalarId, row: &Row) -> bool {
    if let ScalarNode::BooleanConnective {
        op: crate::common::BooleanOp::And,
        left,
        right,
    } = arena.node(expr)
    {
        return matches_row(arena, *left, row) && matches_row(arena, *right, row);
    }
    let (op, [left, right]) =
        crate::common::binary_operator::scalar_comparison(arena, expr).unwrap();
    let value = |id| row[&column_of(arena, id).unwrap()];
    match (op, value(left), value(right)) {
        (_, None, _) | (_, _, None) => false,
        (BinOp::Eq, Some(a), Some(b)) => a == b,
        (BinOp::Lt, Some(a), Some(b)) => a < b,
        _ => panic!("unexpected candidate comparison: {op:?}"),
    }
}

fn execute_tree(tree: &JoinTree, arena: &ScalarArena, inputs: &[Vec<Row>]) -> Vec<Row> {
    match tree {
        JoinTree::Leaf(group) => inputs[*group].clone(),
        JoinTree::Join { left, right, op } => {
            let mut rows = product(
                &execute_tree(left, arena, inputs),
                &execute_tree(right, arena, inputs),
            );
            if let Some(condition) = op.condition {
                rows.retain(|row| matches_row(arena, condition, row));
            }
            rows
        }
    }
}

fn check_candidates(inputs: &[Vec<Row>], joins: &[&[(u32, BinOp, u32)]], expected_rows: usize) {
    use super::super::flatten_join_chain;
    use crate::optimizer::memo::{LogicalProperties, MExpr, Memo};
    use crate::optimizer::operator::{Operator, ValuesOp};
    use crate::optimizer::stats::copy_in_join_tree;
    use crate::optimizer::stats_input::OptimizerStatsInput;
    let control = crate::optimizer::test_optimizer_control();
    let mut memo = Memo::new();
    let ty = novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true);
    for (index, rows) in inputs.iter().enumerate() {
        let columns = rows[0]
            .keys()
            .map(|&column_id| crate::common::OutputColumn {
                column_id,
                name: format!("c{}", column_id.0),
                value_type: ty.clone(),
                is_internal: false,
            })
            .collect::<Vec<_>>();
        let group = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: columns.clone(),
            }),
            children: vec![],
        });
        assert_eq!(group, index);
        memo.groups[group].logical_props = Some(LogicalProperties::new(columns, rows.len() as f64));
    }
    // Apply all original predicates only after taking the full Cartesian
    // product. Neither the flattened edges nor the root classes are the oracle.
    let mut expected = inputs
        .iter()
        .fold(vec![Row::new()], |acc, rows| product(&acc, rows));
    let mut tree = JoinTree::Leaf(0);
    for (i, &conditions) in joins.iter().enumerate() {
        let mut parts = Vec::new();
        for &(left, op, right) in conditions {
            let [l, r] = [left, right].map(|id| {
                memo.scalars
                    .intern(ScalarNode::ColumnRef(ColumnId(id)), ty.clone())
            });
            let condition = memo.scalars.test_intern_operator(
                op,
                l,
                r,
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            );
            expected.retain(|row| matches_row(&memo.scalars, condition, row));
            parts.push(condition);
        }
        let condition = (!parts.is_empty())
            .then(|| combine_and_scalar(&mut memo.scalars, parts, control).unwrap());
        tree = JoinTree::Join {
            left: Box::new(tree),
            right: Box::new(JoinTree::Leaf(i + 1)),
            op: LogicalJoinOp {
                naa_author: None,
                join_type: if condition.is_some() {
                    JoinKind::Inner
                } else {
                    JoinKind::Cross
                },
                condition,
            },
        };
    }
    assert_eq!(expected.len(), expected_rows);
    expected.sort();
    let root = copy_in_join_tree(
        &mut memo,
        &tree,
        &OptimizerStatsInput::from_test_table_statistics(&HashMap::new()),
        control,
    )
    .unwrap();
    if joins.iter().any(|predicates| predicates.is_empty()) {
        let classes = &memo.groups[root]
            .logical_props
            .as_ref()
            .unwrap()
            .equivalence_classes;
        let class = classes.class_containing(ColumnId(1)).unwrap();
        assert!(class.contains(ColumnId(4)));
        // A cross join keeps the equalities of its inputs.
        for id in [2, 3] {
            assert!(class.contains(ColumnId(id)));
        }
    }
    let graph = flatten_join_chain(&mut memo, root, control)
        .unwrap()
        .unwrap();
    let functions = sql_catalog![Value];
    let arena = &mut memo.scalars;
    let left = left_deep(functions, &graph, arena, control)
        .unwrap()
        .unwrap();
    let dynamic = dp(functions, &graph, arena, control).unwrap().unwrap();
    let greedy = greedy_topk(
        functions,
        &graph,
        ReorderCaps::default().topk,
        arena,
        control,
    )
    .unwrap();
    assert!(!greedy.is_empty());
    for candidate in [left, dynamic].into_iter().chain(greedy) {
        let mut actual = execute_tree(&candidate, arena, inputs);
        actual.sort();
        assert_eq!(actual, expected, "candidate {candidate:?}");
    }
}

fn rows<const N: usize>(columns: [u32; N], values: &[[Option<i64>; N]]) -> Vec<Row> {
    values
        .iter()
        .map(|row| columns.map(ColumnId).into_iter().zip(*row).collect())
        .collect()
}

#[test]
fn every_candidate_checks_all_columns_of_an_atom_and_the_residual() {
    use BinOp::{Eq, Lt};
    let one = Some(1);
    let two = Some(2);
    let inputs = [
        rows(
            [1, 2, 3],
            &[
                [one, one, one],
                [one, two, one],
                [two, one, one],
                [one, one, two],
                [one, one, None],
                [None, one, one],
            ],
        ),
        rows([4], &[[one], [one], [two], [None]]),
        // A is the largest and C the smallest, so left-deep joins A and C
        // on a purely transitive edge before either original pair.
        rows([5, 6], &[[one, two], [one, one], [one, None]]),
    ];
    for pair in [[(1, Eq, 4), (2, Eq, 4)], [(2, Eq, 4), (1, Eq, 4)]] {
        let tail = [(4, Eq, 5), (4, Lt, 6)];
        check_candidates(&inputs, &[&pair, &tail], 6);
        check_candidates(&inputs, &[&[pair[0], pair[1], (3, Eq, 4)], &tail], 2);
    }
}

#[test]
fn every_candidate_keeps_both_equalities_below_a_cross_join() {
    use BinOp::Eq;
    let one = Some(1);
    let two = Some(2);
    check_candidates(
        &[
            rows([1], &[[one]]),
            rows([2, 3], &[[one, two], [two, one], [one, one], [one, None]]),
            rows([4], &[[one]]),
            rows([5], &[[one]]),
            rows([6], &[[one]]),
        ],
        &[
            &[(1, Eq, 2), (1, Eq, 3)],
            &[],
            &[(4, Eq, 5)],
            &[(5, Eq, 6), (1, Eq, 6)],
        ],
        1,
    );
}

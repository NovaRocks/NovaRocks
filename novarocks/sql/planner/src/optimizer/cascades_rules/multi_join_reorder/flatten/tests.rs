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

//! Inspect the atoms and predicates extracted from a join tree.

use super::*;
use crate::common::{BinOp, LiteralValue, OutputColumn};
use crate::optimizer::memo::{JoinTree, LogicalProperties, MExpr};
use crate::optimizer::operator::ValuesOp;
use crate::optimizer::scalar::HashableLiteral;
use crate::optimizer::statistics::ColumnStatistic;
use crate::optimizer::stats::copy_in_join_tree;
use crate::optimizer::stats_input::OptimizerStatsInput;
use arrow::datatypes::DataType;
use std::collections::HashMap as Map;

fn empty_stats_input() -> OptimizerStatsInput {
    OptimizerStatsInput::from_test_table_statistics(&Map::new())
}

fn col(memo: &mut Memo, id: u32) -> ScalarId {
    memo.scalars.intern(
        ScalarNode::ColumnRef(ColumnId::new_for_test(id)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    )
}

fn int_lit(memo: &mut Memo, v: i64) -> ScalarId {
    memo.scalars.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Int(v))),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    )
}

fn binary(
    memo: &mut Memo,
    op: impl Into<crate::common::binary_operator::TestOperator>,
    left: ScalarId,
    right: ScalarId,
) -> ScalarId {
    memo.scalars.test_intern_operator(
        op,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn eq(memo: &mut Memo, left: ScalarId, right: ScalarId) -> ScalarId {
    binary(memo, BinOp::Eq, left, right)
}

fn eq_for_null(memo: &mut Memo, left: ScalarId, right: ScalarId) -> ScalarId {
    binary(memo, BinOp::EqForNull, left, right)
}

fn and(memo: &mut Memo, left: ScalarId, right: ScalarId) -> ScalarId {
    binary(memo, crate::common::BooleanOp::And, left, right)
}

fn eq_cols(memo: &mut Memo, left: u32, right: u32) -> ScalarId {
    let left = col(memo, left);
    let right = col(memo, right);
    eq(memo, left, right)
}

fn null_safe_eq_cols(memo: &mut Memo, left: u32, right: u32) -> ScalarId {
    let left = col(memo, left);
    let right = col(memo, right);
    eq_for_null(memo, left, right)
}

fn eq_col_lit(memo: &mut Memo, column: u32, value: i64) -> ScalarId {
    let column = col(memo, column);
    let value = int_lit(memo, value);
    eq(memo, column, value)
}

fn out_col(id: u32) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId::new_for_test(id),
        name: format!("c{id}"),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

        is_internal: false,
    }
}

fn leaf(memo: &mut Memo, col_id: u32, rows: f64) -> GroupId {
    let g = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    });
    let mut props = LogicalProperties::new(vec![out_col(col_id)], rows);
    props.row_count_confidence = Confidence::Estimated;
    props.column_statistics.insert(
        ColumnId::new_for_test(col_id),
        ColumnStatistic {
            min_value: 0.0,
            max_value: rows,
            nulls_fraction: 0.0,
            width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
            ..ColumnStatistic::for_test_with_ndv(rows, Confidence::Estimated)
        },
    );
    memo.groups[g].logical_props = Some(props);
    g
}

fn leaf_with_outputs(memo: &mut Memo, outputs: Vec<OutputColumn>, rows: f64) -> GroupId {
    let g = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    });
    let mut props = LogicalProperties::new(outputs.clone(), rows);
    props.row_count_confidence = Confidence::Estimated;
    for column in &outputs {
        props.column_statistics.insert(
            column.column_id,
            ColumnStatistic {
                min_value: 0.0,
                max_value: rows,
                nulls_fraction: 0.0,
                width: crate::optimizer::statistics::ColumnWidth::fixture(8.0),
                ..ColumnStatistic::for_test_with_ndv(rows, Confidence::Estimated)
            },
        );
    }
    memo.groups[g].logical_props = Some(props);
    g
}

fn inner(cond: ScalarId) -> LogicalJoinOp {
    LogicalJoinOp {
        naa_author: None,
        join_type: JoinKind::Inner,
        condition: Some(cond),
    }
}

#[test]
fn flatten_collects_atoms_and_classifies_predicates() {
    let mut memo = Memo::new();
    let a = leaf(&mut memo, 1, 1000.0);
    let b = leaf(&mut memo, 2, 100.0);
    let c = leaf(&mut memo, 3, 50.0);
    let c1_eq_c2 = eq_cols(&mut memo, 1, 2);
    let c1_eq_c3 = eq_cols(&mut memo, 1, 3);
    // (A ⋈[c1=c2] B) ⋈[c1=c3] C
    let tree = JoinTree::Join {
        left: Box::new(JoinTree::Join {
            left: Box::new(JoinTree::Leaf(a)),
            right: Box::new(JoinTree::Leaf(b)),
            op: inner(c1_eq_c2),
        }),
        right: Box::new(JoinTree::Leaf(c)),
        op: inner(c1_eq_c3),
    };
    let root = copy_in_join_tree(
        &mut memo,
        &tree,
        &empty_stats_input(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    let graph = flatten_join_chain(
        &mut memo,
        root,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
    .expect("3-atom chain flattens");
    assert_eq!(graph.atoms, vec![a, b, c], "left-to-right atom order");
    assert_eq!(graph.predicates.len(), 2, "two multi-relation join edges");
    let masks: std::collections::HashSet<u32> = graph.predicates.iter().map(|(_, m)| *m).collect();
    assert!(masks.contains(&0b011), "c1=c2 touches atoms A,B");
    assert!(masks.contains(&0b101), "c1=c3 touches atoms A,C");
}

#[test]
fn flatten_does_not_descend_through_non_inner_join() {
    // A LEFT OUTER join inside the chain is an opaque atom boundary — the
    // same code path that stops at a LogicalProject (M4).
    let mut memo = Memo::new();
    let a = leaf(&mut memo, 1, 1000.0);
    let b = leaf(&mut memo, 2, 100.0);
    let c = leaf(&mut memo, 3, 50.0);
    let lo_cond = eq_cols(&mut memo, 1, 2);
    let c1_eq_c3 = eq_cols(&mut memo, 1, 3);
    let lo = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalJoin(LogicalJoinOp {
            naa_author: None,
            join_type: JoinKind::LeftOuter,
            condition: Some(lo_cond),
        }),
        children: vec![a, b],
    });
    let mut lo_props = LogicalProperties::new(vec![out_col(1), out_col(2)], 1000.0);
    lo_props.row_count_confidence = Confidence::Estimated;
    memo.groups[lo].logical_props = Some(lo_props);

    let tree = JoinTree::Join {
        left: Box::new(JoinTree::Leaf(lo)),
        right: Box::new(JoinTree::Leaf(c)),
        op: inner(c1_eq_c3),
    };
    let root = copy_in_join_tree(
        &mut memo,
        &tree,
        &empty_stats_input(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    let graph = flatten_join_chain(
        &mut memo,
        root,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
    .expect("chain over {LO, C}");
    assert_eq!(
        graph.atoms.len(),
        2,
        "LEFT OUTER join is an atom, not descended"
    );
    assert!(graph.atoms.contains(&lo), "the outer-join group is an atom");
    assert!(
        !graph.atoms.contains(&a) && !graph.atoms.contains(&b),
        "must not descend into the outer join's inputs"
    );
}

#[test]
fn flatten_bails_on_single_side_predicate() {
    let mut memo = Memo::new();
    let a = leaf(&mut memo, 1, 1000.0);
    let b = leaf(&mut memo, 2, 100.0);
    // condition: c1 = c2  AND  c1 = 5  (the second conjunct is single-side on A)
    let c1_eq_c2 = eq_cols(&mut memo, 1, 2);
    let c1_eq_5 = eq_col_lit(&mut memo, 1, 5);
    let cond = and(&mut memo, c1_eq_c2, c1_eq_5);
    let tree = JoinTree::Join {
        left: Box::new(JoinTree::Leaf(a)),
        right: Box::new(JoinTree::Leaf(b)),
        op: inner(cond),
    };
    let root = copy_in_join_tree(
        &mut memo,
        &tree,
        &empty_stats_input(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    // A single-relation predicate inside the join condition makes the chain
    // non-reorderable (we never drop predicates); flatten returns None and
    // the original order / RBO path handles this chain.
    assert!(
        flatten_join_chain(
            &mut memo,
            root,
            &crate::compiler::SqlCompileControl::unbounded()
        )
        .unwrap()
        .is_none(),
        "chain with a single-side join-condition predicate must not be reordered"
    );
}

#[test]
fn flatten_builds_transitive_equivalence_class() {
    let mut memo = Memo::new();
    let a = leaf(&mut memo, 1, 1000.0);
    let b = leaf(&mut memo, 2, 100.0);
    let c = leaf(&mut memo, 3, 50.0);
    let c1_eq_c2 = eq_cols(&mut memo, 1, 2);
    let c2_eq_c3 = eq_cols(&mut memo, 2, 3);
    // (A ⋈[c1=c2] B) ⋈[c2=c3] C — A and C share an equi class only
    // transitively (through c2); there is no literal c1=c3 edge.
    let tree = JoinTree::Join {
        left: Box::new(JoinTree::Join {
            left: Box::new(JoinTree::Leaf(a)),
            right: Box::new(JoinTree::Leaf(b)),
            op: inner(c1_eq_c2),
        }),
        right: Box::new(JoinTree::Leaf(c)),
        op: inner(c2_eq_c3),
    };
    let root = copy_in_join_tree(
        &mut memo,
        &tree,
        &empty_stats_input(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let graph = flatten_join_chain(
        &mut memo,
        root,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
    .expect("3-atom chain flattens");

    // Literal edges only connect A-B and B-C; no literal A-C edge exists.
    let masks: std::collections::HashSet<u32> = graph.predicates.iter().map(|(_, m)| *m).collect();
    assert!(
        masks.contains(&0b011) && masks.contains(&0b110),
        "literal A-B and B-C edges present"
    );
    assert!(!masks.contains(&0b101), "no literal A-C edge");

    // The class {c1,c2,c3} spans all three atoms and transitively straddles
    // A (atom 0) and C (atom 2).
    assert_eq!(
        graph.equi_classes.len(),
        1,
        "one cross-atom equivalence class"
    );
    let class = &graph.equi_classes[0];
    assert!(!class.has_multi_column_atom);
    assert!(class.rep_in(0b001).is_some(), "class has a rep in atom A");
    assert!(class.rep_in(0b100).is_some(), "class has a rep in atom C");
    assert!(
        class.straddles(0b001, 0b100),
        "class transitively connects A and C"
    );
}

#[test]
fn flatten_projects_root_equivalence_class_with_atom_internal_strict_fact() {
    let mut memo = Memo::new();
    let a = leaf_with_outputs(&mut memo, vec![out_col(1), out_col(2)], 1000.0);
    let b = leaf(&mut memo, 3, 100.0);
    let c = leaf(&mut memo, 4, 50.0);
    let c1_eq_c3 = eq_cols(&mut memo, 1, 3);
    let c2_eq_c4 = eq_cols(&mut memo, 2, 4);
    let tree = JoinTree::Join {
        left: Box::new(JoinTree::Join {
            left: Box::new(JoinTree::Leaf(a)),
            right: Box::new(JoinTree::Leaf(b)),
            op: inner(c1_eq_c3),
        }),
        right: Box::new(JoinTree::Leaf(c)),
        op: inner(c2_eq_c4),
    };
    let root = copy_in_join_tree(
        &mut memo,
        &tree,
        &empty_stats_input(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let mut root_props =
        LogicalProperties::new(vec![out_col(1), out_col(2), out_col(3), out_col(4)], 50.0);
    root_props
        .equivalence_classes
        .merge_pair(ColumnId::new_for_test(1), ColumnId::new_for_test(2));
    root_props
        .equivalence_classes
        .merge_pair(ColumnId::new_for_test(1), ColumnId::new_for_test(3));
    root_props
        .equivalence_classes
        .merge_pair(ColumnId::new_for_test(2), ColumnId::new_for_test(4));
    memo.groups[root].logical_props = Some(root_props);

    let graph = flatten_join_chain(
        &mut memo,
        root,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
    .expect("3-atom chain flattens");

    assert_eq!(
        graph.equi_classes.len(),
        1,
        "root strict facts should project one class spanning A, B, and C"
    );
    let class = &graph.equi_classes[0];
    assert!(class.has_multi_column_atom);
    let rep = class.rep_in(0b001).unwrap();
    assert!(matches!(
        memo.scalars.node(rep),
        ScalarNode::ColumnRef(ColumnId(1))
    ));
    assert!(
        class.contains(ColumnId(2)),
        "A also contributes its non-representative column"
    );
    assert!(class.rep_in(0b010).is_some(), "class has a rep in atom B");
    assert!(class.rep_in(0b100).is_some(), "class has a rep in atom C");
    assert!(
        class.straddles(0b010, 0b100),
        "B-C cut is connected only through A's internal strict equality"
    );
}

#[test]
fn flatten_does_not_use_null_safe_atom_internal_fact_for_strict_class() {
    let mut memo = Memo::new();
    let a = leaf_with_outputs(&mut memo, vec![out_col(1), out_col(2)], 1000.0);
    let b = leaf(&mut memo, 3, 100.0);
    let c = leaf(&mut memo, 4, 50.0);
    let c1_eq_c3 = eq_cols(&mut memo, 1, 3);
    let c2_eq_c4 = eq_cols(&mut memo, 2, 4);
    let tree = JoinTree::Join {
        left: Box::new(JoinTree::Join {
            left: Box::new(JoinTree::Leaf(a)),
            right: Box::new(JoinTree::Leaf(b)),
            op: inner(c1_eq_c3),
        }),
        right: Box::new(JoinTree::Leaf(c)),
        op: inner(c2_eq_c4),
    };
    let root = copy_in_join_tree(
        &mut memo,
        &tree,
        &empty_stats_input(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let mut root_props =
        LogicalProperties::new(vec![out_col(1), out_col(2), out_col(3), out_col(4)], 50.0);
    root_props
        .equivalence_classes
        .merge_pair(ColumnId::new_for_test(1), ColumnId::new_for_test(3));
    root_props
        .equivalence_classes
        .merge_pair(ColumnId::new_for_test(2), ColumnId::new_for_test(4));
    memo.groups[root].logical_props = Some(root_props);

    let graph = flatten_join_chain(
        &mut memo,
        root,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
    .expect("3-atom chain flattens");

    assert!(
        !graph
            .equi_classes
            .iter()
            .any(|class| class.straddles(0b010, 0b100)),
        "B-C cut must not be connected without a root strict class spanning both atoms"
    );
}

#[test]
fn flatten_does_not_build_class_for_pure_null_safe_chain() {
    let mut memo = Memo::new();
    let a = leaf(&mut memo, 1, 1000.0);
    let b = leaf(&mut memo, 2, 100.0);
    let c = leaf(&mut memo, 3, 50.0);
    let c1_null_safe_c2 = null_safe_eq_cols(&mut memo, 1, 2);
    let c2_null_safe_c3 = null_safe_eq_cols(&mut memo, 2, 3);
    let tree = JoinTree::Join {
        left: Box::new(JoinTree::Join {
            left: Box::new(JoinTree::Leaf(a)),
            right: Box::new(JoinTree::Leaf(b)),
            op: inner(c1_null_safe_c2),
        }),
        right: Box::new(JoinTree::Leaf(c)),
        op: inner(c2_null_safe_c3),
    };
    let root = copy_in_join_tree(
        &mut memo,
        &tree,
        &empty_stats_input(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    memo.groups[root].logical_props = Some(LogicalProperties::new(
        vec![out_col(1), out_col(2), out_col(3)],
        50.0,
    ));

    let graph = flatten_join_chain(
        &mut memo,
        root,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
    .expect("3-atom chain flattens");

    assert!(
        graph.equi_classes.is_empty(),
        "pure null-safe chains must not expose strict transitive classes"
    );
}

#[test]
fn flatten_drops_single_atom_equivalence() {
    // Two atoms joined on c1=c2 form a 2-atom class (kept). A redundant
    // self-referential conjunct cannot occur here, so the class set holds
    // exactly the one cross-atom class.
    let mut memo = Memo::new();
    let a = leaf(&mut memo, 1, 1000.0);
    let b = leaf(&mut memo, 2, 100.0);
    let c1_eq_c2 = eq_cols(&mut memo, 1, 2);
    let tree = JoinTree::Join {
        left: Box::new(JoinTree::Leaf(a)),
        right: Box::new(JoinTree::Leaf(b)),
        op: inner(c1_eq_c2),
    };
    let root = copy_in_join_tree(
        &mut memo,
        &tree,
        &empty_stats_input(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let graph = flatten_join_chain(
        &mut memo,
        root,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
    .expect("2-atom chain flattens");
    assert_eq!(graph.equi_classes.len(), 1, "one 2-atom class");
    assert!(graph.equi_classes[0].straddles(0b01, 0b10));
}

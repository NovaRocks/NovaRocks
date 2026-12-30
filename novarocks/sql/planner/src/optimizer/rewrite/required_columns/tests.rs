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

//! Check the required columns recorded on individual plan nodes.

use super::*;
use crate::analysis::cte::CteId;
use crate::analysis::{BinOp, ExprKind, JoinKind, LiteralValue, OutputColumn};
use crate::optimizer::operator::{
    AggregateOutputLayout, CTEAnchorOp, CTEConsumeOp, CTEProduceOp, ExceptOp, FilterOp,
    GenerateSeriesOp, ImvDeltaOp, IntersectOp, LimitOp, LogicalAggregateOp, LogicalJoinOp,
    ProjectOp, RepeatOp, ScalarAggregateSpec, ScalarProjectItem, ScalarWindowSpec, ScanOp, SortOp,
    TableFunctionOp, UnionOp, ValuesOp, WindowOp,
};
use crate::optimizer::scalar::{ScalarArena, ScalarNode, SortKey};
use crate::planner::table::TableDef;
use arrow::datatypes::DataType;
use novarocks_catalog_types::schema::ColumnDef;
use std::cell::RefCell;
use std::rc::Rc;

// -----------------------------------------------------------------------
// Test helpers
// -----------------------------------------------------------------------

fn make_arena() -> Rc<RefCell<ScalarArena>> {
    Rc::new(RefCell::new(ScalarArena::new()))
}

fn make_output_column(id: ColumnId, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: id,
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

        is_internal: false,
    }
}

fn col_ref_scalar(arena: &mut ScalarArena, id: ColumnId) -> crate::optimizer::scalar::ScalarId {
    let expr = crate::analysis::TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: id,
            qualifier: None,
            column: format!("c{}", id.0),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    };
    crate::planner::optimizer_bridge::scalar::intern_typed(
        arena,
        &expr,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap()
}

fn int_literal_scalar(arena: &mut ScalarArena, v: i64) -> crate::optimizer::scalar::ScalarId {
    let expr = crate::analysis::TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(v)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    };
    crate::planner::optimizer_bridge::scalar::intern_typed(
        arena,
        &expr,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap()
}

fn binop_scalar(
    arena: &mut ScalarArena,
    left: crate::optimizer::scalar::ScalarId,
    op: impl Into<crate::common::binary_operator::TestOperator>,
    right: crate::optimizer::scalar::ScalarId,
) -> crate::optimizer::scalar::ScalarId {
    arena.test_intern_operator(
        op,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn make_scan_with_ids(
    arena_rc: &Rc<RefCell<ScalarArena>>,
    id_a: u32,
    id_b: u32,
    id_c: u32,
) -> OptExpr {
    let _ = arena_rc; // scan predicates empty; arena not needed here
    let table = TableDef {
        name: "t".to_string(),
        columns: vec![
            ColumnDef {
                name: "a".to_string(),
                data_type: DataType::Int32,
                nullable: false,
                write_default: None,
                logical_type: None,
            },
            ColumnDef {
                name: "b".to_string(),
                data_type: DataType::Int32,
                nullable: false,
                write_default: None,
                logical_type: None,
            },
            ColumnDef {
                name: "c".to_string(),
                data_type: DataType::Int32,
                nullable: false,
                write_default: None,
                logical_type: None,
            },
        ],
        iceberg_row_lineage_metadata_columns: vec![],
        source: crate::compiler::mv_rewrite::test_scan_source(
            crate::planner::table::SqlScanKind::ConnectorRead,
        ),
    };
    OptExpr::leaf(Operator::LogicalScan(ScanOp {
        database: "d".to_string(),
        table,
        alias: None,
        stats_ref: None,
        columns: vec![
            make_output_column(ColumnId::new_for_test(id_a), "a"),
            make_output_column(ColumnId::new_for_test(id_b), "b"),
            make_output_column(ColumnId::new_for_test(id_c), "c"),
        ],
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    }))
}

fn scan_with_3_cols(arena_rc: &Rc<RefCell<ScalarArena>>) -> OptExpr {
    make_scan_with_ids(arena_rc, 1, 2, 3)
}

fn make_values_with_columns(columns: Vec<OutputColumn>) -> OptExpr {
    OptExpr::leaf(Operator::LogicalValues(ValuesOp {
        rows: vec![],
        columns,
    }))
}

fn make_project_with_columns(
    arena_rc: &Rc<RefCell<ScalarArena>>,
    columns: Vec<OutputColumn>,
) -> OptExpr {
    let mut arena = arena_rc.borrow_mut();
    let items = columns
        .iter()
        .map(|column| ScalarProjectItem {
            expr: col_ref_scalar(&mut arena, column.column_id),
            output_name: column.name.clone(),
            output_column_id: column.column_id,
            expr_display: None,
        })
        .collect::<Vec<_>>();
    drop(arena);
    OptExpr::new(
        Operator::LogicalProject(ProjectOp {
            items,
            output_qualifier: None,
        }),
        vec![make_values_with_columns(columns)],
    )
}

fn needed_set(ids: &[u32]) -> HashSet<ColumnId> {
    ids.iter().map(|&id| ColumnId::new_for_test(id)).collect()
}

fn required_columns(expr: &OptExpr) -> &HashSet<ColumnId> {
    expr.required_output_columns
        .as_ref()
        .expect("expected required_output_columns to be tagged")
}

fn scan_required_columns(expr: &OptExpr) -> &HashSet<ColumnId> {
    assert!(
        matches!(&expr.op, Operator::LogicalScan(_)),
        "expected Scan node"
    );
    required_columns(expr)
}

// -----------------------------------------------------------------------
// Scan tests
// -----------------------------------------------------------------------

#[test]
fn tag_scan_with_none_keeps_all_cols() {
    let arena_rc = make_arena();
    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(scan_with_3_cols(&arena_rc), &arena, None);
    assert!(matches!(&tagged.op, Operator::LogicalScan(_)));
    let req = required_columns(&tagged);
    assert_eq!(req.len(), 3);
    assert!(req.contains(&ColumnId::new_for_test(1)));
    assert!(req.contains(&ColumnId::new_for_test(2)));
    assert!(req.contains(&ColumnId::new_for_test(3)));
}

#[test]
fn tag_scan_with_subset_keeps_only_those() {
    let arena_rc = make_arena();
    let arena = arena_rc.borrow();
    let subset = needed_set(&[2]);
    let tagged = tag_required_columns(scan_with_3_cols(&arena_rc), &arena, Some(subset.clone()));
    assert!(matches!(&tagged.op, Operator::LogicalScan(_)));
    assert_eq!(required_columns(&tagged), &subset);
}

// -----------------------------------------------------------------------
// Project tests
// -----------------------------------------------------------------------

#[test]
fn tag_project_filters_child_needed_by_output_column_id() {
    // Project[a→101, b→102] <- Scan[a@1, b@2, c@3]
    // parent_needed = {102 (b)}
    // Expected: scan.required_output_columns = {2}  (only b from scan)
    let arena_rc = make_arena();
    let mut arena_mut = arena_rc.borrow_mut();
    let col1 = col_ref_scalar(&mut arena_mut, ColumnId::new_for_test(1));
    let col2 = col_ref_scalar(&mut arena_mut, ColumnId::new_for_test(2));
    drop(arena_mut);

    let project = OptExpr::new(
        Operator::LogicalProject(ProjectOp {
            items: vec![
                ScalarProjectItem {
                    output_column_id: ColumnId::new_for_test(101),
                    output_name: "a".to_string(),
                    expr: col1,
                    expr_display: None,
                },
                ScalarProjectItem {
                    output_column_id: ColumnId::new_for_test(102),
                    output_name: "b".to_string(),
                    expr: col2,
                    expr_display: None,
                },
            ],
            output_qualifier: None,
        }),
        vec![scan_with_3_cols(&arena_rc)],
    );
    let arena = arena_rc.borrow();
    let needed = needed_set(&[102]);
    let tagged = tag_required_columns(project, &arena, Some(needed.clone()));

    assert!(matches!(&tagged.op, Operator::LogicalProject(_)));
    assert_eq!(tagged.required_output_columns.as_ref().unwrap(), &needed);

    let input = tagged.unary_input();
    assert!(matches!(&input.op, Operator::LogicalScan(_)));
    let scan_req = required_columns(input);
    assert!(
        scan_req.contains(&ColumnId::new_for_test(2)),
        "scan should keep b"
    );
    assert!(
        !scan_req.contains(&ColumnId::new_for_test(1)),
        "scan should NOT keep a"
    );
}

#[test]
fn tag_project_with_none_parent_includes_all_item_refs() {
    // parent_needed=None: child_needed = union of all items' column refs
    let arena_rc = make_arena();
    let mut arena_mut = arena_rc.borrow_mut();
    let col1 = col_ref_scalar(&mut arena_mut, ColumnId::new_for_test(1));
    let col2 = col_ref_scalar(&mut arena_mut, ColumnId::new_for_test(2));
    drop(arena_mut);

    let project = OptExpr::new(
        Operator::LogicalProject(ProjectOp {
            items: vec![
                ScalarProjectItem {
                    output_column_id: ColumnId::new_for_test(101),
                    output_name: "a".to_string(),
                    expr: col1,
                    expr_display: None,
                },
                ScalarProjectItem {
                    output_column_id: ColumnId::new_for_test(102),
                    output_name: "b".to_string(),
                    expr: col2,
                    expr_display: None,
                },
            ],
            output_qualifier: None,
        }),
        vec![scan_with_3_cols(&arena_rc)],
    );
    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(project, &arena, None);
    assert!(matches!(&tagged.op, Operator::LogicalProject(_)));
    // required_output_columns should be None (transparent)
    assert!(tagged.required_output_columns.is_none());
    let input = tagged.unary_input();
    assert!(matches!(&input.op, Operator::LogicalScan(_)));
    let scan_req = required_columns(input);
    // Both a(1) and b(2) referenced; c(3) not in any item expr
    assert!(scan_req.contains(&ColumnId::new_for_test(1)));
    assert!(scan_req.contains(&ColumnId::new_for_test(2)));
    assert!(!scan_req.contains(&ColumnId::new_for_test(3)));
}

// -----------------------------------------------------------------------
// Filter test
// -----------------------------------------------------------------------

#[test]
fn tag_filter_adds_predicate_cols_to_child_needed() {
    // Filter(c@3 > 0) <- Scan[a@1, b@2, c@3]
    // parent_needed = {1}
    // Expected: child_needed = {1, 3}
    let arena_rc = make_arena();
    let mut arena_mut = arena_rc.borrow_mut();
    let col3 = col_ref_scalar(&mut arena_mut, ColumnId::new_for_test(3));
    let zero = int_literal_scalar(&mut arena_mut, 0);
    let pred = binop_scalar(&mut arena_mut, col3, BinOp::Gt, zero);
    drop(arena_mut);

    let filter = OptExpr::new(
        Operator::LogicalFilter(FilterOp { predicate: pred }),
        vec![scan_with_3_cols(&arena_rc)],
    );
    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(filter, &arena, Some(needed_set(&[1])));
    assert!(matches!(&tagged.op, Operator::LogicalFilter(_)));
    let input = tagged.unary_input();
    assert!(matches!(&input.op, Operator::LogicalScan(_)));
    let req = required_columns(input);
    assert!(
        req.contains(&ColumnId::new_for_test(1)),
        "a needed by parent"
    );
    assert!(
        req.contains(&ColumnId::new_for_test(3)),
        "c needed by predicate"
    );
    assert!(!req.contains(&ColumnId::new_for_test(2)), "b not needed");
}

// -----------------------------------------------------------------------
// Aggregate test
// -----------------------------------------------------------------------

#[test]
fn tag_aggregate_prunes_unused_aggregate_inputs_from_child_needed() {
    let id_group = ColumnId::new_for_test(1);
    let id_sum_arg = ColumnId::new_for_test(2);
    let id_sum_order = ColumnId::new_for_test(3);
    let id_count_arg = ColumnId::new_for_test(4);
    let out_group = ColumnId::new_for_test(101);
    let out_sum = ColumnId::new_for_test(201);
    let out_count = ColumnId::new_for_test(202);

    let arena_rc = make_arena();
    let mut arena_mut = arena_rc.borrow_mut();
    let group_ref = col_ref_scalar(&mut arena_mut, id_group);
    let sum_arg = col_ref_scalar(&mut arena_mut, id_sum_arg);
    let sum_order = col_ref_scalar(&mut arena_mut, id_sum_order);
    let count_arg = col_ref_scalar(&mut arena_mut, id_count_arg);
    drop(arena_mut);

    let group_column = make_output_column(out_group, "g");
    let sum_column = make_output_column(out_sum, "sum_a");
    let count_column = make_output_column(out_count, "count_b");
    let layout = AggregateOutputLayout::new(
        vec![group_column.clone()],
        vec![sum_column.clone(), count_column.clone()],
    );
    let mut aggregate = OptExpr::new(
        Operator::LogicalAggregate(LogicalAggregateOp::single(
            vec![group_ref],
            vec![
                ScalarAggregateSpec {
                    output_column_id: out_sum,
                    name: "sum".to_string(),
                    distinct: false,
                    source: crate::binding::AggregateArgumentSource::uncertified(
                        vec![sum_arg],
                        vec![SortKey {
                            expr: sum_order,
                            asc: true,
                            nulls_first: false,
                            display: None,
                        }],
                        crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
                    ),
                },
                ScalarAggregateSpec {
                    output_column_id: out_count,
                    name: "count".to_string(),
                    distinct: false,
                    source: crate::binding::AggregateArgumentSource::uncertified(
                        vec![count_arg],
                        vec![],
                        crate::functions::test_resolved_aggregate(
                            "count",
                            &[DataType::Int64],
                            false,
                        ),
                    ),
                },
            ],
            layout,
            vec![group_column, sum_column, count_column],
        )),
        vec![make_values_with_columns(vec![
            make_output_column(id_group, "g"),
            make_output_column(id_sum_arg, "a"),
            make_output_column(id_sum_order, "ord"),
            make_output_column(id_count_arg, "b"),
        ])],
    );

    let mut parent_needed = HashSet::new();
    parent_needed.insert(out_sum);
    aggregate.required_output_columns = None;

    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(aggregate, &arena, Some(parent_needed));
    let child_needed = tagged.children[0]
        .required_output_columns
        .as_ref()
        .expect("child must be tagged");

    assert!(child_needed.contains(&id_group), "group-by input must stay");
    assert!(
        child_needed.contains(&id_sum_arg),
        "retained sum input must stay"
    );
    assert!(
        child_needed.contains(&id_sum_order),
        "retained sum order-by input must stay"
    );
    assert!(
        !child_needed.contains(&id_count_arg),
        "unused count input must be pruned"
    );
}

#[test]
fn tag_aggregate_empty_parent_needed_uses_same_fallback_for_child_inputs() {
    let id_arg = ColumnId::new_for_test(2);
    let out_sum = ColumnId::new_for_test(201);

    let arena_rc = make_arena();
    let mut arena_mut = arena_rc.borrow_mut();
    let sum_arg = col_ref_scalar(&mut arena_mut, id_arg);
    drop(arena_mut);

    let sum_column = make_output_column(out_sum, "sum_a");
    let layout = AggregateOutputLayout::new(vec![], vec![sum_column.clone()]);
    let aggregate = OptExpr::new(
        Operator::LogicalAggregate(LogicalAggregateOp::single(
            vec![],
            vec![ScalarAggregateSpec {
                output_column_id: out_sum,
                name: "sum".to_string(),
                distinct: false,
                source: crate::binding::AggregateArgumentSource::uncertified(
                    vec![sum_arg],
                    vec![],
                    crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
                ),
            }],
            layout,
            vec![sum_column],
        )),
        vec![make_values_with_columns(vec![make_output_column(
            id_arg, "a",
        )])],
    );

    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(aggregate, &arena, Some(HashSet::new()));

    assert!(
        tagged
            .required_output_columns
            .as_ref()
            .expect("aggregate must be tagged")
            .contains(&out_sum),
        "fallback output must be the scalar aggregate output"
    );
    assert!(
        tagged.children[0]
            .required_output_columns
            .as_ref()
            .expect("child must be tagged")
            .contains(&id_arg),
        "fallback aggregate output must keep its input dependency"
    );
}

/// tag_aggregate with parent_needed=None propagates None to the child
/// (None-propagation discipline — child keeps all its columns).
#[test]
fn tag_aggregate_none_parent_propagates_none_to_child() {
    let arena_rc = make_arena();
    let mut arena_mut = arena_rc.borrow_mut();
    let col1 = col_ref_scalar(&mut arena_mut, ColumnId::new_for_test(1));
    let col2 = col_ref_scalar(&mut arena_mut, ColumnId::new_for_test(2));
    drop(arena_mut);

    let group_by = vec![col1];
    let aggregates = vec![ScalarAggregateSpec {
        output_column_id: ColumnId::new_for_test(301),
        name: "sum".to_string(),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![col2],
            vec![],
            crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
        ),
    }];
    let output_columns = vec![make_output_column(ColumnId::new_for_test(301), "sum_x")];
    let output_layout = AggregateOutputLayout::new(
        vec![make_output_column(ColumnId::new_for_test(1), "y")],
        output_columns.clone(),
    );
    let agg = OptExpr::new(
        Operator::LogicalAggregate(LogicalAggregateOp::single(
            group_by,
            aggregates,
            output_layout,
            output_columns,
        )),
        vec![scan_with_3_cols(&arena_rc)],
    );
    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(agg, &arena, None);
    assert!(matches!(&tagged.op, Operator::LogicalAggregate(_)));
    // Aggregate receives None → keeps None on itself.
    assert!(tagged.required_output_columns.is_none());
    let input = tagged.unary_input();
    assert!(matches!(&input.op, Operator::LogicalScan(_)));
    // Child got None → Scan expands to all columns.
    let req = required_columns(input);
    assert_eq!(req.len(), 3, "scan keeps all 3 columns");
}

// -----------------------------------------------------------------------
// Join test
// -----------------------------------------------------------------------

#[test]
fn tag_join_splits_needed_by_child_outputs_and_adds_condition_cols() {
    // Join[INNER, on a@1=d@4] <- {Scan_l[a@1,b@2,c@3], Scan_r[d@4,e@5,f@6]}
    // parent_needed = {2, 6}
    // Expected:
    //   left_needed  = {1, 2}  (join cond a + parent b)
    //   right_needed = {4, 6}  (join cond d + parent f)
    let arena_rc = make_arena();
    let mut arena_mut = arena_rc.borrow_mut();
    let col1 = col_ref_scalar(&mut arena_mut, ColumnId::new_for_test(1));
    let col4 = col_ref_scalar(&mut arena_mut, ColumnId::new_for_test(4));
    let cond = binop_scalar(&mut arena_mut, col1, BinOp::Eq, col4);
    drop(arena_mut);

    let join = OptExpr::new(
        Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: Some(cond),
        }),
        vec![
            make_scan_with_ids(&arena_rc, 1, 2, 3),
            make_scan_with_ids(&arena_rc, 4, 5, 6),
        ],
    );
    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(join, &arena, Some(needed_set(&[2, 6])));
    assert!(matches!(&tagged.op, Operator::LogicalJoin(_)));
    let left = tagged.left();
    assert!(matches!(&left.op, Operator::LogicalScan(_)));
    let right = tagged.right();
    assert!(matches!(&right.op, Operator::LogicalScan(_)));
    let lreq = required_columns(left);
    let rreq = required_columns(right);
    assert_eq!(lreq.len(), 2);
    assert!(lreq.contains(&ColumnId::new_for_test(1)));
    assert!(lreq.contains(&ColumnId::new_for_test(2)));
    assert_eq!(rreq.len(), 2);
    assert!(rreq.contains(&ColumnId::new_for_test(4)));
    assert!(rreq.contains(&ColumnId::new_for_test(6)));
}

// -----------------------------------------------------------------------
// Union position-aligned test
// -----------------------------------------------------------------------

#[test]
fn tag_union_position_aligned_propagation() {
    // Union[output: x@1001, y@1002, z@1003]
    //   <- Scan_a[a@1, b@2, c@3]
    //   <- Scan_b[d@4, e@5, f@6]
    // parent_needed = {1002}  (position 1 = y)
    // Expected:
    //   Scan_a: {2}  (position 1 = b@2)
    //   Scan_b: {5}  (position 1 = e@5)
    let arena_rc = make_arena();
    let union = OptExpr::new(
        Operator::LogicalUnion(UnionOp {
            all: true,
            output_columns: vec![
                make_output_column(ColumnId::new_for_test(1001), "x"),
                make_output_column(ColumnId::new_for_test(1002), "y"),
                make_output_column(ColumnId::new_for_test(1003), "z"),
            ],
            child_output_columns: vec![
                vec![
                    make_output_column(ColumnId::new_for_test(1), "a"),
                    make_output_column(ColumnId::new_for_test(2), "b"),
                    make_output_column(ColumnId::new_for_test(3), "c"),
                ],
                vec![
                    make_output_column(ColumnId::new_for_test(4), "d"),
                    make_output_column(ColumnId::new_for_test(5), "e"),
                    make_output_column(ColumnId::new_for_test(6), "f"),
                ],
            ],
        }),
        vec![
            make_scan_with_ids(&arena_rc, 1, 2, 3),
            make_scan_with_ids(&arena_rc, 4, 5, 6),
        ],
    );
    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(union, &arena, Some(needed_set(&[1002])));
    assert!(matches!(&tagged.op, Operator::LogicalUnion(_)));
    let a_req = scan_required_columns(tagged.child(0));
    let b_req = scan_required_columns(tagged.child(1));
    assert_eq!(a_req.len(), 1);
    assert!(
        a_req.contains(&ColumnId::new_for_test(2)),
        "position 1 = b@2"
    );
    assert_eq!(b_req.len(), 1);
    assert!(
        b_req.contains(&ColumnId::new_for_test(5)),
        "position 1 = e@5"
    );
}

#[test]
fn tag_union_distinct_preserves_all_child_columns() {
    let arena_rc = make_arena();
    let union = OptExpr::new(
        Operator::LogicalUnion(UnionOp {
            all: false,
            output_columns: vec![
                make_output_column(ColumnId::new_for_test(1001), "x"),
                make_output_column(ColumnId::new_for_test(1002), "y"),
                make_output_column(ColumnId::new_for_test(1003), "z"),
            ],
            child_output_columns: vec![
                vec![
                    make_output_column(ColumnId::new_for_test(1), "a"),
                    make_output_column(ColumnId::new_for_test(2), "b"),
                    make_output_column(ColumnId::new_for_test(3), "c"),
                ],
                vec![
                    make_output_column(ColumnId::new_for_test(4), "d"),
                    make_output_column(ColumnId::new_for_test(5), "e"),
                    make_output_column(ColumnId::new_for_test(6), "f"),
                ],
            ],
        }),
        vec![
            make_scan_with_ids(&arena_rc, 1, 2, 3),
            make_scan_with_ids(&arena_rc, 4, 5, 6),
        ],
    );
    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(union, &arena, Some(needed_set(&[1002])));
    assert!(matches!(&tagged.op, Operator::LogicalUnion(_)));
    let a_req = scan_required_columns(tagged.child(0));
    let b_req = scan_required_columns(tagged.child(1));
    assert_eq!(a_req.len(), 3);
    assert_eq!(b_req.len(), 3);
    for id in [1, 2, 3] {
        assert!(a_req.contains(&ColumnId::new_for_test(id)));
    }
    for id in [4, 5, 6] {
        assert!(b_req.contains(&ColumnId::new_for_test(id)));
    }
}

#[test]
fn content_apply_keeps_complete_input_columns_when_output_is_projected() {
    use crate::optimizer::operator::ContentApplyOp;

    let arena = make_arena();
    let projects = [[1, 2, 3], [4, 5, 6]].map(|ids| {
        make_project_with_columns(
            &arena,
            ids.into_iter()
                .map(|id| make_output_column(ColumnId::new_for_test(id), "value"))
                .collect(),
        )
    });
    let expr = OptExpr::new(
        Operator::LogicalContentApply(ContentApplyOp {
            verify_only: false,
            route_keys: Box::new([0]),
            demand_keys: Box::default(),
            output_columns: vec![make_output_column(ColumnId::new_for_test(7), "value")],
        }),
        Vec::from(projects),
    );
    let tagged = tag_required_columns(expr, &arena.borrow(), Some(needed_set(&[7])));
    assert_eq!(
        required_columns(tagged.child(0).child(0)),
        &needed_set(&[1, 2, 3])
    );
    assert_eq!(
        required_columns(tagged.child(1).child(0)),
        &needed_set(&[4, 5, 6])
    );
}

#[test]
fn tag_intersect_preserves_all_child_columns() {
    let arena_rc = make_arena();
    let intersect = OptExpr::new(
        Operator::LogicalIntersect(IntersectOp {
            all: false,
            output_columns: vec![
                make_output_column(ColumnId::new_for_test(1001), "x"),
                make_output_column(ColumnId::new_for_test(1002), "y"),
                make_output_column(ColumnId::new_for_test(1003), "z"),
            ],
            child_output_columns: vec![],
        }),
        vec![
            make_scan_with_ids(&arena_rc, 1, 2, 3),
            make_scan_with_ids(&arena_rc, 4, 5, 6),
        ],
    );
    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(intersect, &arena, Some(needed_set(&[1002])));
    assert!(matches!(&tagged.op, Operator::LogicalIntersect(_)));
    assert_eq!(scan_required_columns(tagged.child(0)).len(), 3);
    assert_eq!(scan_required_columns(tagged.child(1)).len(), 3);
}

#[test]
fn tag_except_preserves_all_child_columns() {
    let arena_rc = make_arena();
    let except = OptExpr::new(
        Operator::LogicalExcept(ExceptOp {
            all: false,
            output_columns: vec![
                make_output_column(ColumnId::new_for_test(1001), "x"),
                make_output_column(ColumnId::new_for_test(1002), "y"),
                make_output_column(ColumnId::new_for_test(1003), "z"),
            ],
            child_output_columns: vec![],
        }),
        vec![
            make_scan_with_ids(&arena_rc, 1, 2, 3),
            make_scan_with_ids(&arena_rc, 4, 5, 6),
        ],
    );
    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(except, &arena, Some(needed_set(&[1002])));
    assert!(matches!(&tagged.op, Operator::LogicalExcept(_)));
    assert_eq!(scan_required_columns(tagged.child(0)).len(), 3);
    assert_eq!(scan_required_columns(tagged.child(1)).len(), 3);
}

// -----------------------------------------------------------------------
// CTEAnchor two-walk test
// -----------------------------------------------------------------------

#[test]
fn tag_cte_anchor_translates_consumer_needed_ids_to_producer_ids() {
    let arena_rc = make_arena();
    let arena = arena_rc.borrow();
    let cte_id: CteId = 7;
    let producer_k = make_output_column(ColumnId::new_for_test(101), "k");
    let producer_v = make_output_column(ColumnId::new_for_test(102), "v");
    let consumer_k = make_output_column(ColumnId::new_for_test(201), "k");
    let consumer_v = make_output_column(ColumnId::new_for_test(202), "v");

    let produce = OptExpr::new(
        Operator::LogicalCTEProduce(CTEProduceOp {
            cte_id,
            output_columns: vec![producer_k.clone(), producer_v.clone()],
        }),
        vec![make_scan_with_ids(&arena_rc, 101, 102, 900)],
    );
    let consume = OptExpr::leaf(Operator::LogicalCTEConsume(CTEConsumeOp {
        cte_id,
        alias: "c".to_string(),
        output_columns: vec![consumer_k.clone(), consumer_v.clone()],
        producer_column_ids: vec![producer_k.column_id, producer_v.column_id],
    }));
    let anchor = OptExpr::new(
        Operator::LogicalCTEAnchor(CTEAnchorOp { cte_id }),
        vec![produce, consume],
    );

    let tagged = tag_required_columns(anchor, &arena, Some(needed_set(&[202])));
    let produce = tagged.child(0);
    assert_eq!(
        produce.required_output_columns.as_ref().unwrap(),
        &needed_set(&[102])
    );
    assert_eq!(
        produce.child(0).required_output_columns.as_ref().unwrap(),
        &needed_set(&[102])
    );
}

#[test]
fn tag_cte_anchor_unions_multi_consumer_producer_ids() {
    let cte_id: CteId = 42;
    let arena_rc = make_arena();
    let producer_a = make_output_column(ColumnId::new_for_test(101), "a");
    let producer_b = make_output_column(ColumnId::new_for_test(102), "b");
    let producer_c = make_output_column(ColumnId::new_for_test(103), "c");

    let produce = OptExpr::new(
        Operator::LogicalCTEProduce(CTEProduceOp {
            cte_id,
            output_columns: vec![producer_a.clone(), producer_b.clone(), producer_c.clone()],
        }),
        vec![make_scan_with_ids(&arena_rc, 101, 102, 103)],
    );

    let consume_a = OptExpr::leaf(Operator::LogicalCTEConsume(CTEConsumeOp {
        cte_id,
        alias: "a".to_string(),
        output_columns: vec![
            make_output_column(ColumnId::new_for_test(201), "a0"),
            make_output_column(ColumnId::new_for_test(202), "a1"),
            make_output_column(ColumnId::new_for_test(203), "a2"),
        ],
        producer_column_ids: vec![
            producer_a.column_id,
            producer_b.column_id,
            producer_c.column_id,
        ],
    }));
    let consume_b = OptExpr::leaf(Operator::LogicalCTEConsume(CTEConsumeOp {
        cte_id,
        alias: "b".to_string(),
        output_columns: vec![
            make_output_column(ColumnId::new_for_test(301), "b0"),
            make_output_column(ColumnId::new_for_test(302), "b1"),
            make_output_column(ColumnId::new_for_test(303), "b2"),
        ],
        producer_column_ids: vec![
            producer_a.column_id,
            producer_b.column_id,
            producer_c.column_id,
        ],
    }));

    let consumer = OptExpr::new(
        Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: None,
        }),
        vec![consume_a, consume_b],
    );
    let anchor = OptExpr::new(
        Operator::LogicalCTEAnchor(CTEAnchorOp { cte_id }),
        vec![produce, consumer],
    );

    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(anchor, &arena, Some(needed_set(&[201, 303])));
    let produce = tagged.child(0);
    assert_eq!(
        produce.required_output_columns.as_ref().unwrap(),
        &needed_set(&[101, 103])
    );
    assert_eq!(
        produce.child(0).required_output_columns.as_ref().unwrap(),
        &needed_set(&[101, 103])
    );
}

// -----------------------------------------------------------------------
// Window test
// -----------------------------------------------------------------------

fn row_number_window(arena_rc: &Rc<RefCell<ScalarArena>>) -> OptExpr {
    let mut arena_mut = arena_rc.borrow_mut();
    let part_by = col_ref_scalar(&mut arena_mut, ColumnId::new_for_test(2));
    let order_by = col_ref_scalar(&mut arena_mut, ColumnId::new_for_test(3));
    drop(arena_mut);

    OptExpr::new(
        Operator::LogicalWindow(WindowOp {
            owns_sort: false,
            planning: Default::default(),
            window_exprs: vec![ScalarWindowSpec {
                output_column_id: ColumnId::new_for_test(301),
                name: "row_number".to_string(),
                args: vec![],
                distinct: false,
                binding: crate::analysis::test_window_binding(
                    "row_number",
                    &[],
                    DataType::Int64,
                    false,
                ),
                function_order_by: vec![],
                aggregate_binding: None,
                partition_by: vec![part_by],
                order_by: vec![SortKey {
                    expr: order_by,
                    asc: true,
                    nulls_first: false,
                    display: None,
                }],
                window_frame: None,
                ignore_nulls: false,
            }],
            output_columns: vec![
                make_output_column(ColumnId::new_for_test(1), "a"),
                make_output_column(ColumnId::new_for_test(2), "b"),
                make_output_column(ColumnId::new_for_test(301), "row_number"),
            ],
        }),
        vec![scan_with_3_cols(arena_rc)],
    )
}

#[test]
fn tag_window_only_requests_dependencies_of_retained_calls() {
    let arena_rc = make_arena();
    let window = row_number_window(&arena_rc);
    let arena = arena_rc.borrow();
    for (requested, inputs) in [
        (&[1][..], &[1][..]),
        (&[301], &[2, 3]),
        (&[1, 301], &[1, 2, 3]),
    ] {
        let tagged = tag_required_columns(window.clone(), &arena, Some(needed_set(requested)));
        assert_eq!(required_columns(&tagged), &needed_set(requested));
        assert_eq!(
            scan_required_columns(tagged.unary_input()),
            &needed_set(inputs)
        );
    }
    let rules = ColumnDemand {
        arena: &arena,
        prune_windows: false,
        prune_row_patterns: true,
        prune_projects: true,
        prune_aggregates: true,
        prune_unions: true,
    };
    let tagged = tag(window, rules, Some(needed_set(&[1])));
    assert_eq!(
        scan_required_columns(tagged.unary_input()),
        &needed_set(&[1, 2, 3])
    );
}

#[test]
fn tag_window_with_none_parent_child_also_keeps_all() {
    let arena_rc = make_arena();
    let window = row_number_window(&arena_rc);
    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(window, &arena, None);
    assert!(matches!(&tagged.op, Operator::LogicalWindow(_)));
    assert!(tagged.required_output_columns.is_none());
    let input = tagged.unary_input();
    assert!(matches!(&input.op, Operator::LogicalScan(_)));
    // None propagated → Scan keeps all columns.
    let req = required_columns(input);
    assert_eq!(req.len(), 3);
}

#[test]
fn tag_window_skips_only_the_discarded_groups_own_unlimited_sort() {
    let arena_rc = make_arena();
    let mut window = row_number_window(&arena_rc);
    let Operator::LogicalWindow(node) = &window.op else {
        unreachable!();
    };
    let sort = SortOp {
        items: node.window_exprs[0].order_by.clone(),
        analytic_partition_exprs: node.window_exprs[0].partition_by.clone(),
        partition_limit: None,
        topn_type: None,
    };
    let scan = window.children.remove(0);
    window
        .children
        .push(OptExpr::new(Operator::LogicalSort(sort), vec![scan]));
    let arena = arena_rc.borrow();
    for (owned, limit, needed, expected) in [
        (true, None, 1, vec![1]),
        (true, None, 301, vec![2, 3]),
        (false, None, 1, vec![1, 2, 3]),
        (true, Some(2), 1, vec![1, 2, 3]),
    ] {
        let mut plan = window.clone();
        let Operator::LogicalWindow(node) = &mut plan.op else {
            unreachable!();
        };
        node.owns_sort = owned;
        let Operator::LogicalSort(sort) = &mut plan.children[0].op else {
            unreachable!();
        };
        sort.partition_limit = limit;
        sort.topn_type = limit.map(|_| crate::common::SqlTopNType::RowNumber);
        let tagged = tag_required_columns(plan, &arena, Some(needed_set(&[needed])));
        assert_eq!(
            required_columns(tagged.unary_input().unary_input()),
            &needed_set(&expected),
        );
    }
}

// -----------------------------------------------------------------------
// Sort / Limit passthrough tests
// -----------------------------------------------------------------------

#[test]
fn tag_sort_adds_key_cols_to_child_needed() {
    let arena_rc = make_arena();
    let mut arena_mut = arena_rc.borrow_mut();
    let col3 = col_ref_scalar(&mut arena_mut, ColumnId::new_for_test(3));
    drop(arena_mut);

    let sort = OptExpr::new(
        Operator::LogicalSort(SortOp {
            items: vec![SortKey {
                expr: col3,
                asc: true,
                nulls_first: false,
                display: None,
            }],
            analytic_partition_exprs: vec![],
            partition_limit: None,
            topn_type: None,
        }),
        vec![scan_with_3_cols(&arena_rc)],
    );
    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(sort, &arena, Some(needed_set(&[1])));
    assert!(matches!(&tagged.op, Operator::LogicalSort(_)));
    let input = tagged.unary_input();
    assert!(matches!(&input.op, Operator::LogicalScan(_)));
    let req = required_columns(input);
    assert!(req.contains(&ColumnId::new_for_test(1)), "parent needed a");
    assert!(
        req.contains(&ColumnId::new_for_test(3)),
        "sort key c needed"
    );
    assert!(!req.contains(&ColumnId::new_for_test(2)));
}

#[test]
fn tag_limit_passes_needed_through() {
    let arena_rc = make_arena();
    let limit = OptExpr::new(
        Operator::LogicalLimit(LimitOp {
            requires_order: false,
            limit: Some(10),
            offset: None,
            with_ties: false,
        }),
        vec![scan_with_3_cols(&arena_rc)],
    );
    let needed = needed_set(&[2]);
    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(limit, &arena, Some(needed.clone()));
    assert!(matches!(&tagged.op, Operator::LogicalLimit(_)));
    assert_eq!(tagged.required_output_columns.as_ref().unwrap(), &needed);
    let input = tagged.unary_input();
    assert!(matches!(&input.op, Operator::LogicalScan(_)));
    // Exactly the parent needed set passed through.
    assert_eq!(required_columns(input), &needed_set(&[2]));
}

// -----------------------------------------------------------------------
// Values leaf test
// -----------------------------------------------------------------------

#[test]
fn tag_values_with_none_stamps_all_ids() {
    let arena_rc = make_arena();
    let arena = arena_rc.borrow();
    let values = OptExpr::leaf(Operator::LogicalValues(ValuesOp {
        rows: vec![],
        columns: vec![
            make_output_column(ColumnId::new_for_test(5), "x"),
            make_output_column(ColumnId::new_for_test(6), "y"),
        ],
    }));
    let tagged = tag_required_columns(values, &arena, None);
    assert!(matches!(&tagged.op, Operator::LogicalValues(_)));
    let req = required_columns(&tagged);
    assert_eq!(req.len(), 2);
    assert!(req.contains(&ColumnId::new_for_test(5)));
    assert!(req.contains(&ColumnId::new_for_test(6)));
}

// -----------------------------------------------------------------------
// None-propagation tests (Fix 4/5/6: Filter/Sort/Join must not collapse
// None to an empty set — they must pass None through to children).
// -----------------------------------------------------------------------

#[test]
fn tag_filter_none_parent_propagates_none_to_child() {
    // Filter(pred on c@3) <- Scan[a@1, b@2, c@3]
    // parent_needed = None
    // Correct: child gets None → Scan keeps all {1,2,3}.
    let arena_rc = make_arena();
    let mut arena_mut = arena_rc.borrow_mut();
    let col3 = col_ref_scalar(&mut arena_mut, ColumnId::new_for_test(3));
    let zero = int_literal_scalar(&mut arena_mut, 0);
    let pred = binop_scalar(&mut arena_mut, col3, BinOp::Gt, zero);
    drop(arena_mut);

    let filter = OptExpr::new(
        Operator::LogicalFilter(FilterOp { predicate: pred }),
        vec![scan_with_3_cols(&arena_rc)],
    );
    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(filter, &arena, None);
    assert!(matches!(&tagged.op, Operator::LogicalFilter(_)));
    assert!(
        tagged.required_output_columns.is_none(),
        "filter keeps None on itself"
    );
    let input = tagged.unary_input();
    assert!(matches!(&input.op, Operator::LogicalScan(_)));
    // None propagated → Scan expands to all columns.
    let req = required_columns(input);
    assert_eq!(
        req.len(),
        3,
        "scan must keep all 3 columns, not just predicate ref c"
    );
    assert!(req.contains(&ColumnId::new_for_test(1)), "a@1 kept");
    assert!(req.contains(&ColumnId::new_for_test(2)), "b@2 kept");
    assert!(req.contains(&ColumnId::new_for_test(3)), "c@3 kept");
}

#[test]
fn tag_sort_none_parent_propagates_none_to_child() {
    // Sort(order by c@3) <- Scan[a@1, b@2, c@3]
    // parent_needed = None
    // Correct: child gets None → Scan keeps all {1,2,3}.
    let arena_rc = make_arena();
    let mut arena_mut = arena_rc.borrow_mut();
    let col3 = col_ref_scalar(&mut arena_mut, ColumnId::new_for_test(3));
    let col2 = col_ref_scalar(&mut arena_mut, ColumnId::new_for_test(2));
    drop(arena_mut);

    let sort = OptExpr::new(
        Operator::LogicalSort(SortOp {
            items: vec![SortKey {
                expr: col3,
                asc: true,
                nulls_first: false,
                display: None,
            }],
            analytic_partition_exprs: vec![col2],
            partition_limit: None,
            topn_type: None,
        }),
        vec![scan_with_3_cols(&arena_rc)],
    );
    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(sort, &arena, None);
    assert!(matches!(&tagged.op, Operator::LogicalSort(_)));
    assert!(
        tagged.required_output_columns.is_none(),
        "sort keeps None on itself"
    );
    let input = tagged.unary_input();
    assert!(matches!(&input.op, Operator::LogicalScan(_)));
    // None propagated → Scan expands to all columns.
    let req = required_columns(input);
    assert_eq!(
        req.len(),
        3,
        "scan must keep all 3 columns, not just sort/partition refs"
    );
    assert!(req.contains(&ColumnId::new_for_test(1)), "a@1 kept");
    assert!(req.contains(&ColumnId::new_for_test(2)), "b@2 kept");
    assert!(req.contains(&ColumnId::new_for_test(3)), "c@3 kept");
}

#[test]
fn tag_join_none_parent_propagates_none_to_both_children() {
    // Join[INNER, on a@1=d@4] <- {Scan_l[a@1,b@2,c@3], Scan_r[d@4,e@5,f@6]}
    // parent_needed = None
    // Correct: both children get None → each Scan keeps all its columns.
    let arena_rc = make_arena();
    let mut arena_mut = arena_rc.borrow_mut();
    let col1 = col_ref_scalar(&mut arena_mut, ColumnId::new_for_test(1));
    let col4 = col_ref_scalar(&mut arena_mut, ColumnId::new_for_test(4));
    let cond = binop_scalar(&mut arena_mut, col1, BinOp::Eq, col4);
    drop(arena_mut);

    let join = OptExpr::new(
        Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: Some(cond),
        }),
        vec![
            make_scan_with_ids(&arena_rc, 1, 2, 3),
            make_scan_with_ids(&arena_rc, 4, 5, 6),
        ],
    );
    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(join, &arena, None);
    assert!(matches!(&tagged.op, Operator::LogicalJoin(_)));
    assert!(
        tagged.required_output_columns.is_none(),
        "join keeps None on itself"
    );
    let left = tagged.left();
    assert!(matches!(&left.op, Operator::LogicalScan(_)));
    let right = tagged.right();
    assert!(matches!(&right.op, Operator::LogicalScan(_)));
    // None propagated → each Scan expands to all its columns.
    let lreq = required_columns(left);
    let rreq = required_columns(right);
    assert_eq!(lreq.len(), 3, "left scan keeps all 3 columns");
    assert!(lreq.contains(&ColumnId::new_for_test(1)));
    assert!(lreq.contains(&ColumnId::new_for_test(2)));
    assert!(lreq.contains(&ColumnId::new_for_test(3)));
    assert_eq!(rreq.len(), 3, "right scan keeps all 3 columns");
    assert!(rreq.contains(&ColumnId::new_for_test(4)));
    assert!(rreq.contains(&ColumnId::new_for_test(5)));
    assert!(rreq.contains(&ColumnId::new_for_test(6)));
}

#[test]
fn tag_join_splits_needed_columns_through_imv_delta_marker() {
    let arena_rc = make_arena();
    let delta_action = ColumnId::new_for_test(14);
    let left_scan = make_scan_with_ids(&arena_rc, 1, delta_action.0, 3);
    let left_delta = OptExpr::new(
        Operator::LogicalImvDelta(ImvDeltaOp {
            is_root: false,
            action_column: Some(delta_action),
            branch_scope: None,
        }),
        vec![left_scan],
    );
    let right_scan = make_scan_with_ids(&arena_rc, 4, 5, 6);
    let join = OptExpr::new(
        Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: None,
        }),
        vec![left_delta, right_scan],
    );

    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(join, &arena, Some(needed_set(&[14])));
    let left_marker = tagged.left();
    let left_scan = left_marker.unary_input();
    let right_scan = tagged.right();

    assert_eq!(required_columns(left_marker), &needed_set(&[14]));
    assert_eq!(required_columns(left_scan), &needed_set(&[14]));
    assert!(
        required_columns(right_scan).is_empty(),
        "right side should not receive left delta action requirement"
    );
}

// -----------------------------------------------------------------------
// Keep-all tests for Repeat and TableFunction (Fix 1/2):
// even when parent_needed omits a column the operator needs from its input,
// the child retains all columns because the handler passes None.
// -----------------------------------------------------------------------

#[test]
fn tag_repeat_maps_parent_needed_and_rollup_keys_to_child_ids() {
    // Repeat node referencing rollup columns b@2 by ColumnId.
    // parent_needed = {1}  (only a — does NOT include the rollup column b@2).
    // The handler sends {1,2} to the child: parent output a@1 plus
    // rollup key b@2 needed by Repeat's nulling/grouping logic.
    let arena_rc = make_arena();
    let repeat = OptExpr::new(
        Operator::LogicalRepeat(RepeatOp {
            repeat_column_ref_list: vec![vec!["b".to_string()]],
            repeat_column_ref_ids: vec![vec![ColumnId::new_for_test(2)]],
            all_rollup_columns: vec!["b".to_string()],
            all_rollup_column_ids: vec![ColumnId::new_for_test(2)],
            grouping_key_aliases: vec![],
            grouping_fn_args: vec![],
            grouping_fn_arg_ids: vec![],
            grouping_fn_ids: vec![],
        }),
        vec![scan_with_3_cols(&arena_rc)],
    );
    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(repeat, &arena, Some(needed_set(&[1])));
    assert!(matches!(&tagged.op, Operator::LogicalRepeat(_)));
    // Repeat records parent_needed on itself.
    assert_eq!(
        tagged.required_output_columns.as_ref().unwrap(),
        &needed_set(&[1])
    );
    let input = tagged.unary_input();
    assert!(matches!(&input.op, Operator::LogicalScan(_)));
    let req = required_columns(input);
    assert_eq!(req.len(), 2, "scan keeps parent-needed and rollup key ids");
    assert!(req.contains(&ColumnId::new_for_test(1)));
    assert!(req.contains(&ColumnId::new_for_test(2)));
    assert!(!req.contains(&ColumnId::new_for_test(3)));
}

#[test]
fn tag_repeat_parent_none_preserves_all_child_outputs() {
    let arena_rc = make_arena();
    let repeat = OptExpr::new(
        Operator::LogicalRepeat(RepeatOp {
            repeat_column_ref_list: vec![vec!["b".to_string()]],
            repeat_column_ref_ids: vec![vec![ColumnId::new_for_test(2)]],
            all_rollup_columns: vec!["b".to_string()],
            all_rollup_column_ids: vec![ColumnId::new_for_test(2)],
            grouping_key_aliases: vec![],
            grouping_fn_args: vec![],
            grouping_fn_arg_ids: vec![],
            grouping_fn_ids: vec![],
        }),
        vec![scan_with_3_cols(&arena_rc)],
    );
    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(repeat, &arena, None);
    assert!(matches!(&tagged.op, Operator::LogicalRepeat(_)));
    assert!(
        tagged.required_output_columns.is_none(),
        "Repeat root should keep the all-required None marker"
    );
    let input = tagged.unary_input();
    assert!(matches!(&input.op, Operator::LogicalScan(_)));
    let req = required_columns(input);
    assert_eq!(req.len(), 3, "child scan must keep all outputs");
    assert!(req.contains(&ColumnId::new_for_test(1)));
    assert!(req.contains(&ColumnId::new_for_test(2)));
    assert!(req.contains(&ColumnId::new_for_test(3)));
}

#[test]
fn change_event_expand_required_columns_include_predicates_and_assignments() {
    use crate::optimizer::operator::{ChangeEventExpandOp, ChangeEventOutputExpr, ChangeEventSpec};

    let arena_rc = make_arena();
    let predicate;
    let assignment_expr;
    {
        let mut arena = arena_rc.borrow_mut();
        let c1 = col_ref_scalar(&mut arena, ColumnId::new_for_test(1));
        let one = int_literal_scalar(&mut arena, 1);
        predicate = binop_scalar(&mut arena, c1, BinOp::Eq, one);
        assignment_expr = col_ref_scalar(&mut arena, ColumnId::new_for_test(2));
    }

    let output_columns = vec![
        make_output_column(ColumnId::new_for_test(101), "_file"),
        make_output_column(ColumnId::new_for_test(102), "_pos"),
        make_output_column(ColumnId::new_for_test(103), "__change_op"),
    ];
    let expand = OptExpr::new(
        Operator::LogicalChangeEventExpand(ChangeEventExpandOp {
            old_row_selection: None,
            events: vec![ChangeEventSpec {
                predicate: Some(predicate),
                effect: novarocks_connector_types::ConnectorRowMutationEffect::Delete,
                assignments: vec![
                    ChangeEventOutputExpr {
                        write_input: None,
                        output_column_id: ColumnId::new_for_test(101),
                        expr: Some(assignment_expr),
                    },
                    ChangeEventOutputExpr {
                        write_input: None,
                        output_column_id: ColumnId::new_for_test(103),
                        expr: None,
                    },
                ],
            }],
            output_columns,
            effect_column_id: ColumnId::new_for_test(103),
        }),
        vec![scan_with_3_cols(&arena_rc)],
    );

    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(expand, &arena, Some(needed_set(&[103])));
    assert!(matches!(&tagged.op, Operator::LogicalChangeEventExpand(_)));
    assert_eq!(required_columns(&tagged), &needed_set(&[103]));
    assert_eq!(
        scan_required_columns(tagged.unary_input()),
        &needed_set(&[1, 2])
    );
}

#[test]
fn tag_generate_series_parent_none_requires_output_id() {
    let output_id = ColumnId::new_for_test(301);
    let arena_rc = make_arena();
    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(
        OptExpr::leaf(Operator::LogicalGenerateSeries(GenerateSeriesOp {
            start: 1,
            end: 3,
            step: 1,
            column_name: "x".to_string(),
            alias: Some("gs".to_string()),
            output_column_id: output_id,
        })),
        &arena,
        None,
    );
    assert!(matches!(&tagged.op, Operator::LogicalGenerateSeries(_)));
    let req = required_columns(&tagged);
    assert_eq!(req.len(), 1);
    assert!(req.contains(&output_id));
}

#[test]
fn tag_table_function_passes_none_to_child_even_when_parent_needed_is_narrow() {
    // TableFunction: UNNEST(arr@2) → exploded_col@401
    // parent_needed = {401}  (only the function output — does NOT include arr@2).
    // The handler must pass None to the child so arr@2 (the arg) is not dropped.
    let arena_rc = make_arena();
    let mut arena_mut = arena_rc.borrow_mut();
    let col2 = col_ref_scalar(&mut arena_mut, ColumnId::new_for_test(2));
    drop(arena_mut);

    let tf = OptExpr::new(
        Operator::LogicalTableFunction(TableFunctionOp {
            function_name: "unnest".to_string(),
            args: vec![col2],
            binding: crate::optimizer::scalar::test_table_binding(
                &arena_rc.borrow(),
                "unnest",
                &[col2],
                &[novarocks_functions::FunctionValueType::new(
                    DataType::Int64,
                    true,
                )],
            ),
            output_columns: vec![
                make_output_column(ColumnId::new_for_test(1), "a"),
                make_output_column(ColumnId::new_for_test(401), "unnested"),
            ],
            alias: None,
            ordinality: None,
            is_left_join: false,
        }),
        vec![scan_with_3_cols(&arena_rc)],
    );
    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(tf, &arena, Some(needed_set(&[401])));
    assert!(matches!(&tagged.op, Operator::LogicalTableFunction(_)));
    // TableFunction records parent_needed on itself.
    assert_eq!(
        tagged.required_output_columns.as_ref().unwrap(),
        &needed_set(&[401])
    );
    let input = tagged.unary_input();
    assert!(matches!(&input.op, Operator::LogicalScan(_)));
    // Child got None → Scan expands to all columns, including arr@2.
    let req = required_columns(input);
    assert_eq!(
        req.len(),
        3,
        "scan keeps all 3 columns, including arr@2 needed by function arg"
    );
    assert!(req.contains(&ColumnId::new_for_test(1)));
    assert!(
        req.contains(&ColumnId::new_for_test(2)),
        "arr@2 must be kept for UNNEST arg"
    );
    assert!(req.contains(&ColumnId::new_for_test(3)));
}

// -----------------------------------------------------------------------
// TagRequiredColumns rule end-to-end pipeline test
// -----------------------------------------------------------------------

/// Verify that `TagRequiredColumns` runs through the full
/// `query_rewrite_pipeline` and stamps `required_output_columns = Some(_)`
/// on both nodes of a Project → Scan plan.
#[test]
fn tag_required_columns_rule_runs_through_pipeline_and_stamps_nodes() {
    use crate::optimizer::rewrite::context::RewriteContext;
    use crate::optimizer::rewrite::registry::query_rewrite_pipeline;
    use std::collections::HashMap;

    let arena_rc = make_arena();
    let mut arena_mut = arena_rc.borrow_mut();
    let col1 = col_ref_scalar(&mut arena_mut, ColumnId::new_for_test(1));
    drop(arena_mut);

    let plan = OptExpr::new(
        Operator::LogicalProject(ProjectOp {
            items: vec![ScalarProjectItem {
                output_column_id: ColumnId::new_for_test(101),
                output_name: "a".to_string(),
                expr: col1,
                expr_display: None,
            }],
            output_qualifier: None,
        }),
        vec![OptExpr::leaf(Operator::LogicalScan(ScanOp {
            database: "db".to_string(),
            table: crate::planner::table::TableDef {
                name: "t".to_string(),
                columns: vec![novarocks_catalog_types::schema::ColumnDef {
                    name: "a".to_string(),
                    data_type: arrow::datatypes::DataType::Int32,
                    nullable: false,
                    write_default: None,
                    logical_type: None,
                }],
                iceberg_row_lineage_metadata_columns: vec![],
                source: crate::compiler::mv_rewrite::test_scan_source(
                    crate::planner::table::SqlScanKind::ConnectorRead,
                ),
            },
            alias: None,
            stats_ref: None,
            columns: vec![make_output_column(ColumnId::new_for_test(1), "a")],
            predicates: vec![],
            required_columns: None,
            mv_rewritten_from: None,
        }))],
    );

    let pipeline = query_rewrite_pipeline();
    let mut ctx =
        RewriteContext::for_query(["FoldConstant".into(), "RewriteCalendarPreimage".into()]);
    ctx.set_query_stats_input(
        crate::optimizer::stats_input::OptimizerStatsInput::from_test_table_statistics(
            &HashMap::new(),
        ),
    );
    ctx.set_scalar_arena(arena_rc.clone());
    let result = pipeline.rewrite(plan, &mut ctx).unwrap();

    // After the pipeline, the Scan leaf must have Some(_) on
    // required_output_columns — proof that TagRequiredColumns ran and
    // stamped the leaf.
    //
    // Note: the root Project carries `required_output_columns = None`
    // because it was called as the tree root (parent_needed = None), which
    // is the correct metadata: "no parent restriction on the root".
    // Only leaf nodes are guaranteed to hold `Some(_)` after tagging.
    assert!(
        matches!(&result.op, Operator::LogicalProject(_)),
        "expected Project at root after pipeline rewrite"
    );

    let input = result.unary_input();
    assert!(
        matches!(&input.op, Operator::LogicalScan(_)),
        "expected Scan child after pipeline rewrite"
    );
    assert!(
        input.required_output_columns.is_some(),
        "Scan.required_output_columns must be Some(_) after TagRequiredColumns stage ran"
    );
}

// -----------------------------------------------------------------------
// tag_cte_consume with None parent — must store Some(all output ids)
// -----------------------------------------------------------------------

#[test]
fn tag_cte_consume_with_none_parent_stores_some_all_output_ids() {
    let cte_id: CteId = 99;
    let consume = OptExpr::leaf(Operator::LogicalCTEConsume(CTEConsumeOp {
        cte_id,
        alias: "c".to_string(),
        output_columns: vec![
            make_output_column(ColumnId::new_for_test(10), "x"),
            make_output_column(ColumnId::new_for_test(20), "y"),
            make_output_column(ColumnId::new_for_test(30), "z"),
        ],
        producer_column_ids: vec![
            ColumnId::new_for_test(10),
            ColumnId::new_for_test(20),
            ColumnId::new_for_test(30),
        ],
    }));

    let tagged = tag_cte_consume(consume, None);

    assert!(matches!(&tagged.op, Operator::LogicalCTEConsume(_)));
    let req = tagged
        .required_output_columns
        .as_ref()
        .expect("required_output_columns must be Some(_) after tagging with None parent");
    assert!(
        req.contains(&ColumnId::new_for_test(10)),
        "x@10 must be kept"
    );
    assert!(
        req.contains(&ColumnId::new_for_test(20)),
        "y@20 must be kept"
    );
    assert!(
        req.contains(&ColumnId::new_for_test(30)),
        "z@30 must be kept"
    );
    assert_eq!(req.len(), 3, "all 3 output ids kept");
}

#[test]
fn tag_cte_anchor_with_none_parent_consume_leaf_is_some() {
    let cte_id: CteId = 88;
    let arena_rc = make_arena();

    let scan = make_scan_with_ids(&arena_rc, 10, 20, 30);
    let produce = OptExpr::new(
        Operator::LogicalCTEProduce(CTEProduceOp {
            cte_id,
            output_columns: vec![
                make_output_column(ColumnId::new_for_test(10), "a"),
                make_output_column(ColumnId::new_for_test(20), "b"),
                make_output_column(ColumnId::new_for_test(30), "c"),
            ],
        }),
        vec![scan],
    );

    let consume = OptExpr::leaf(Operator::LogicalCTEConsume(CTEConsumeOp {
        cte_id,
        alias: "u".to_string(),
        output_columns: vec![
            make_output_column(ColumnId::new_for_test(101), "p"),
            make_output_column(ColumnId::new_for_test(102), "q"),
        ],
        producer_column_ids: vec![ColumnId::new_for_test(10), ColumnId::new_for_test(20)],
    }));

    let anchor = OptExpr::new(
        Operator::LogicalCTEAnchor(CTEAnchorOp { cte_id }),
        vec![produce, consume],
    );

    let arena = arena_rc.borrow();
    let tagged = tag_required_columns(anchor, &arena, None);

    assert!(matches!(&tagged.op, Operator::LogicalCTEAnchor(_)));
    let consumer = tagged.child(1);
    assert!(matches!(&consumer.op, Operator::LogicalCTEConsume(_)));
    // The leaf must be Some(_) — not None — so subtree_untagged is false.
    assert!(
        consumer.required_output_columns.is_some(),
        "CTEConsume.required_output_columns must be Some(_) after tagging with None parent"
    );
    // All output ids must be present (keep-all semantics).
    let req = required_columns(consumer);
    assert!(req.contains(&ColumnId::new_for_test(101)), "p@101 kept");
    assert!(req.contains(&ColumnId::new_for_test(102)), "q@102 kept");
    assert_eq!(req.len(), 2, "both output ids kept");
}

#[test]
fn ordered_array_agg_window_retains_function_ordering_dependencies_and_error_effect() {
    use novarocks_scalar_types::DecimalOverflowPolicy::ReportError;
    let mut arena = ScalarArena::new();
    let arg = arena.intern(
        ScalarNode::ColumnRef(ColumnId::new_for_test(11)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true),
    );
    let key = arena.intern(
        ScalarNode::ColumnRef(ColumnId::new_for_test(12)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Decimal128(38, 0), true),
    );
    let order = arena.intern(
        ScalarNode::Cast {
            cast_mode: None,
            child: key,
            target: DataType::Decimal128(9, 0),
            decimal_overflow_policy: ReportError,
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Decimal128(9, 0), true),
    );
    let partition = arena.intern(
        ScalarNode::ColumnRef(ColumnId::new_for_test(13)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true),
    );
    let over_order = arena.intern(
        ScalarNode::ColumnRef(ColumnId::new_for_test(14)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true),
    );
    let binding = crate::functions::test_resolved_aggregate("array_agg", &[DataType::Int32], false);
    assert_eq!(
        binding.semantics.intrinsic_row_error,
        novarocks_scalar_types::FunctionIntrinsicRowError::NotRowEvaluated
    );
    let sort = |expr| SortKey {
        expr,
        asc: true,
        nulls_first: true,
        display: None,
    };
    let window = arena.intern(
        ScalarNode::WindowCall {
            name: "array_agg".into(),
            args: vec![arg],
            distinct: false,
            binding: binding.clone(),
            function_order_by: vec![sort(order)],
            aggregate_binding: Some(binding),
            partition_by: vec![partition],
            order_by: vec![sort(over_order)],
            window_frame: None,
            ignore_nulls: false,
        },
        novarocks_scalar_types::FunctionValueType::new(
            DataType::List(std::sync::Arc::new(arrow::datatypes::Field::new(
                "item",
                DataType::Int32,
                true,
            ))),
            true,
        ),
    );
    assert_eq!(
        collect_column_ids(&arena, window),
        needed_set(&[11, 12, 13, 14])
    );
    assert!(arena.effects(window).may_raise_data());
    assert_eq!(
        crate::optimizer::scalar_expr::collect_column_ids_strict(&arena, window),
        Some(needed_set(&[11, 12, 13, 14]))
    );
    let unset = arena.intern(
        ScalarNode::ColumnRef(ColumnId::UNSET),
        novarocks_scalar_types::FunctionValueType::new(DataType::Decimal128(9, 0), true),
    );
    let mut invalid = arena.node(window).clone();
    let ScalarNode::WindowCall {
        function_order_by, ..
    } = &mut invalid
    else {
        unreachable!()
    };
    *function_order_by = vec![sort(unset)];
    let invalid = arena.intern(
        invalid,
        novarocks_scalar_types::FunctionValueType::new(arena.data_type(window).clone(), true),
    );
    assert_eq!(
        crate::optimizer::scalar_expr::collect_column_ids_strict(&arena, invalid),
        None
    );
}

#[test]
fn stacked_windows_retain_arguments_order_and_variable_frame_inputs() {
    use crate::common::{WindowBound, WindowFrame, WindowFrameType};
    use novarocks_scalar_types::{WindowFrameExclusion, WindowFrameOffset};
    let id = ColumnId::new_for_test;
    let arena = make_arena();
    let [argument, ordering, offset, result] =
        [1, 2, 3, 301].map(|column| col_ref_scalar(&mut arena.borrow_mut(), id(column)));
    let call = |output, arg| ScalarWindowSpec {
        output_column_id: id(output),
        name: "sum".into(),
        args: vec![arg],
        distinct: false,
        binding: crate::analysis::test_window_binding("sum", &[], DataType::Int64, true),
        function_order_by: vec![],
        aggregate_binding: None,
        partition_by: vec![],
        order_by: vec![],
        window_frame: None,
        ignore_nulls: false,
    };
    let lower = OptExpr::new(
        Operator::LogicalWindow(WindowOp {
            planning: Default::default(),
            owns_sort: false,
            window_exprs: vec![call(301, argument)],
            output_columns: [2, 3, 301]
                .map(|n| make_output_column(id(n), &format!("c{n}")))
                .to_vec(),
        }),
        vec![scan_with_3_cols(&arena)],
    );
    let mut upper = call(302, result);
    upper.function_order_by.push(SortKey {
        expr: ordering,
        asc: true,
        nulls_first: false,
        display: None,
    });
    upper.window_frame = Some(WindowFrame {
        source: None,
        frame_type: WindowFrameType::Rows,
        start: WindowBound::Preceding(WindowFrameOffset::Count(offset)),
        end: WindowBound::CurrentRow,
        exclusion: WindowFrameExclusion::NoOthers,
    });
    let outer = OptExpr::new(
        Operator::LogicalWindow(WindowOp {
            planning: Default::default(),
            owns_sort: false,
            window_exprs: vec![upper],
            output_columns: vec![make_output_column(id(302), "total")],
        }),
        vec![lower],
    );
    let tagged = tag_required_columns(outer, &arena.borrow(), Some(needed_set(&[302])));
    assert_eq!(
        required_columns(tagged.unary_input()),
        &needed_set(&[2, 3, 301])
    );
    assert_eq!(
        scan_required_columns(tagged.unary_input().unary_input()),
        &needed_set(&[1, 2, 3])
    );
}

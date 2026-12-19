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

//! Check private column requirements and child projections in the pruning rule.

use super::*;
use crate::column_id::ColumnId;
use crate::optimizer::operator::{Operator, UnionOp, ValuesOp};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::context::{RewriteConsumer, RewriteContext};

fn ctx() -> RewriteContext<'static> {
    RewriteContext::new(
        RewriteConsumer::Query,
        crate::optimizer::options::SessionOptimizerSettings::default(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
}

fn make_output_column(id: ColumnId, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: id,
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

        is_internal: false,
    }
}

fn dummy_input() -> OptExpr {
    OptExpr::leaf(Operator::LogicalValues(ValuesOp {
        rows: vec![],
        columns: vec![],
    }))
}

fn values_input(columns: Vec<OutputColumn>) -> OptExpr {
    OptExpr::leaf(Operator::LogicalValues(ValuesOp {
        rows: vec![],
        columns,
    }))
}

#[test]
fn prune_union_filters_to_needed_subset() {
    let id_a = ColumnId::new_for_test(1);
    let id_b = ColumnId::new_for_test(2);
    let id_c = ColumnId::new_for_test(3);

    let mut needed = HashSet::new();
    needed.insert(id_b);

    let mut expr = OptExpr::new(
        Operator::LogicalUnion(UnionOp {
            all: true,
            output_columns: vec![
                make_output_column(id_a, "a"),
                make_output_column(id_b, "b"),
                make_output_column(id_c, "c"),
            ],
            child_output_columns: vec![],
        }),
        vec![dummy_input(), dummy_input()],
    );
    expr.required_output_columns = Some(needed);

    let rule = PruneUnionColumns;
    let result = rule.apply(expr, &mut ctx()).unwrap();

    let changed = match result {
        RewriteResult::Changed(p) => p,
        other => panic!("expected Changed, got {:?}", other),
    };
    let Operator::LogicalUnion(pruned) = &changed.op else {
        panic!("expected Union");
    };

    assert_eq!(pruned.output_columns.len(), 1);
    assert_eq!(pruned.output_columns[0].column_id, id_b);
    // inputs are untouched
    assert_eq!(changed.children.len(), 2);
}

#[test]
fn prune_union_filters_child_output_columns_by_position() {
    let id_a = ColumnId::new_for_test(1);
    let id_b = ColumnId::new_for_test(2);
    let id_c = ColumnId::new_for_test(3);
    let left_a = ColumnId::new_for_test(11);
    let left_b = ColumnId::new_for_test(12);
    let left_c = ColumnId::new_for_test(13);
    let right_a = ColumnId::new_for_test(21);
    let right_b = ColumnId::new_for_test(22);
    let right_c = ColumnId::new_for_test(23);

    let mut needed = HashSet::new();
    needed.insert(id_a);
    needed.insert(id_c);

    let mut expr = OptExpr::new(
        Operator::LogicalUnion(UnionOp {
            all: true,
            output_columns: vec![
                make_output_column(id_a, "a"),
                make_output_column(id_b, "b"),
                make_output_column(id_c, "c"),
            ],
            child_output_columns: vec![
                vec![
                    make_output_column(left_a, "left_a"),
                    make_output_column(left_b, "left_b"),
                    make_output_column(left_c, "left_c"),
                ],
                vec![
                    make_output_column(right_a, "right_a"),
                    make_output_column(right_b, "right_b"),
                    make_output_column(right_c, "right_c"),
                ],
            ],
        }),
        vec![dummy_input(), dummy_input()],
    );
    expr.required_output_columns = Some(needed);

    let rule = PruneUnionColumns;
    let result = rule.apply(expr, &mut ctx()).unwrap();

    let changed = match result {
        RewriteResult::Changed(p) => p,
        other => panic!("expected Changed, got {:?}", other),
    };
    let Operator::LogicalUnion(pruned) = &changed.op else {
        panic!("expected Union");
    };

    assert_eq!(
        pruned
            .output_columns
            .iter()
            .map(|column| column.column_id)
            .collect::<Vec<_>>(),
        vec![id_a, id_c]
    );
    assert_eq!(
        pruned.child_output_columns[0]
            .iter()
            .map(|column| column.column_id)
            .collect::<Vec<_>>(),
        vec![left_a, left_c]
    );
    assert_eq!(
        pruned.child_output_columns[1]
            .iter()
            .map(|column| column.column_id)
            .collect::<Vec<_>>(),
        vec![right_a, right_c]
    );
}

#[test]
fn prune_union_syncs_child_output_columns_even_when_schema_width_is_unchanged() {
    let id_a = ColumnId::new_for_test(1);
    let id_row = ColumnId::new_for_test(6);
    let stale_left_row = ColumnId::new_for_test(7);
    let stale_right_row = ColumnId::new_for_test(8);

    let mut needed = HashSet::new();
    needed.insert(id_a);
    needed.insert(id_row);

    let mut expr = OptExpr::new(
        Operator::LogicalUnion(UnionOp {
            all: true,
            output_columns: vec![
                make_output_column(id_a, "a"),
                make_output_column(id_row, "_row_id"),
            ],
            child_output_columns: vec![
                vec![
                    make_output_column(id_a, "left_a"),
                    make_output_column(stale_left_row, "_row_id"),
                ],
                vec![
                    make_output_column(id_a, "right_a"),
                    make_output_column(stale_right_row, "_row_id"),
                ],
            ],
        }),
        vec![
            values_input(vec![
                make_output_column(id_a, "left_a"),
                make_output_column(id_row, "_row_id"),
            ]),
            values_input(vec![
                make_output_column(id_a, "right_a"),
                make_output_column(id_row, "_row_id"),
            ]),
        ],
    );
    expr.required_output_columns = Some(needed);

    let rule = PruneUnionColumns;
    let result = rule.apply(expr, &mut ctx()).unwrap();

    let changed = match result {
        RewriteResult::Changed(p) => p,
        other => panic!("expected Changed, got {:?}", other),
    };
    let Operator::LogicalUnion(pruned) = &changed.op else {
        panic!("expected Union");
    };
    assert_eq!(
        pruned
            .child_output_columns
            .iter()
            .map(|columns| columns[1].column_id)
            .collect::<Vec<_>>(),
        vec![id_row, id_row]
    );
}

#[test]
fn prune_union_noop_when_required_output_columns_is_none() {
    let id_a = ColumnId::new_for_test(1);

    let expr = OptExpr::new(
        Operator::LogicalUnion(UnionOp {
            all: false,
            output_columns: vec![make_output_column(id_a, "a")],
            child_output_columns: vec![],
        }),
        vec![dummy_input()],
    );
    // required_output_columns = None (default), also all=false

    let rule = PruneUnionColumns;
    let result = rule.apply(expr, &mut ctx()).unwrap();

    assert!(
        matches!(result, RewriteResult::Unchanged),
        "must be no-op when required_output_columns is None"
    );
}

#[test]
fn prune_union_keeps_at_least_one_when_needed_empty() {
    let id_a = ColumnId::new_for_test(1);
    let id_b = ColumnId::new_for_test(2);

    // needed is empty — must keep first column.
    let mut expr = OptExpr::new(
        Operator::LogicalUnion(UnionOp {
            all: true,
            output_columns: vec![make_output_column(id_a, "a"), make_output_column(id_b, "b")],
            child_output_columns: vec![],
        }),
        vec![dummy_input()],
    );
    expr.required_output_columns = Some(HashSet::new());

    let rule = PruneUnionColumns;
    let result = rule.apply(expr, &mut ctx()).unwrap();

    let changed = match result {
        RewriteResult::Changed(p) => p,
        other => panic!("expected Changed, got {:?}", other),
    };
    let Operator::LogicalUnion(pruned) = &changed.op else {
        panic!("expected Union");
    };

    assert_eq!(pruned.output_columns.len(), 1);
    assert_eq!(pruned.output_columns[0].column_id, id_a, "first col kept");
}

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

//! Inspect the internal ordering and row bounds used to justify TopN.

use super::*;
use crate::analysis::{ExprKind, LiteralValue, ProjectItem, SortItem, TypedExpr};
use crate::optimizer::scalar::{
    ColumnDisplay, HashableLiteral, ScalarArena, ScalarNode, SortKey as ScalarSortKey,
};
use crate::planner::optimizer_bridge::scalar::{intern_project_items, intern_sort_items};
use arrow::datatypes::DataType;

fn col(id: u32, name: &str) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(id),
            qualifier: None,
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    }
}

fn qualified_col(id: u32, qualifier: &str, name: &str, nullable: bool) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(id),
            qualifier: Some(qualifier.to_string()),
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, nullable),
    }
}

fn sort_item(id: u32, asc: bool, nulls_first: bool) -> SortItem {
    SortItem {
        expr: col(id, &format!("c{id}")),
        asc,
        nulls_first,
    }
}

fn sort_key(id: u32, asc: bool, nulls_first: bool) -> SortKey {
    SortKey {
        column: ColumnId(id),
        asc,
        nulls_first,
    }
}

fn scalar_col(arena: &mut ScalarArena, id: u32, ty: DataType, nullable: bool) -> ScalarSortKey {
    let expr = arena.intern(
        ScalarNode::ColumnRef(ColumnId(id)),
        novarocks_scalar_types::FunctionValueType::new(ty, nullable),
    );
    ScalarSortKey {
        expr,
        asc: true,
        nulls_first: false,
        display: Some(ColumnDisplay {
            qualifier: None,
            column: format!("c{id}"),
        }),
    }
}

#[test]
fn topn_window_requires_finite_non_negative_limit_and_offset() {
    assert_eq!(
        TopNWindow::from_limit_offset(Some(10), Some(2)),
        Some(TopNWindow {
            limit: 10,
            offset: 2
        })
    );
    assert_eq!(TopNWindow::from_limit_offset(None, Some(2)), None);
    assert_eq!(TopNWindow::from_limit_offset(Some(-1), Some(0)), None);
    assert_eq!(TopNWindow::from_limit_offset(Some(1), Some(-1)), None);
}

#[test]
fn topn_window_covers_required_range() {
    let inner = TopNWindow {
        limit: 20,
        offset: 0,
    };
    let outer = TopNWindow {
        limit: 5,
        offset: 10,
    };
    assert!(inner.covers(outer));
    assert!(!outer.covers(inner));
}

#[test]
fn collect_column_ids_finds_nested_binary_columns() {
    let mut arena = ScalarArena::new();
    let left = arena.intern(
        ScalarNode::ColumnRef(ColumnId(1)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let right = arena.intern(
        ScalarNode::ColumnRef(ColumnId(2)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let expr = arena.test_intern_operator(
        crate::common::BinOp::Add,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );

    let columns = collect_column_ids(&arena, expr);

    assert!(columns.contains(ColumnId(1)));
    assert!(columns.contains(ColumnId(2)));
    assert_eq!(columns.len(), 2);
}

#[test]
fn collect_column_ids_ignores_literals_and_unset_columns() {
    let mut arena = ScalarArena::new();
    let unset = arena.intern(
        ScalarNode::ColumnRef(ColumnId::UNSET),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let lit = arena.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Int(7))),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    );
    assert!(collect_column_ids(&arena, unset).is_empty());
    assert!(collect_column_ids(&arena, lit).is_empty());
}

#[test]
fn sort_keys_use_equivalence_classes() {
    let mut eq = EquivalenceClasses::default();
    eq.merge_pair(ColumnId(1), ColumnId(2));
    let mut arena = ScalarArena::new();
    let left_items = intern_sort_items(
        &mut arena,
        &[sort_item(1, true, false)],
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let right_items = intern_sort_items(
        &mut arena,
        &[sort_item(2, true, false)],
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let left = sort_keys_to_keys(&arena, &left_items).unwrap();
    let right = sort_keys_to_keys(&arena, &right_items).unwrap();
    assert!(sort_keys_equivalent(&left, &right, Some(&eq)));
}

#[test]
fn sort_keys_reject_direction_or_null_order_mismatch() {
    let mut arena = ScalarArena::new();
    let asc_items = intern_sort_items(
        &mut arena,
        &[sort_item(1, true, false)],
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let desc_items = intern_sort_items(
        &mut arena,
        &[sort_item(1, false, false)],
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let nulls_first_items = intern_sort_items(
        &mut arena,
        &[sort_item(1, true, true)],
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let asc = sort_keys_to_keys(&arena, &asc_items).unwrap();
    let desc = sort_keys_to_keys(&arena, &desc_items).unwrap();
    let nulls_first = sort_keys_to_keys(&arena, &nulls_first_items).unwrap();
    assert!(!sort_keys_equivalent(&asc, &desc, None));
    assert!(!sort_keys_equivalent(&asc, &nulls_first, None));
}

#[test]
fn ordering_covers_required_prefix() {
    let provided = vec![sort_key(1, true, false), sort_key(2, false, true)];
    let required = vec![sort_key(1, true, false)];
    assert!(ordering_covers(&provided, &required, None));
}

#[test]
fn ordering_covers_rejects_shorter_provided_ordering() {
    let provided = vec![sort_key(1, true, false)];
    let required = vec![sort_key(1, true, false), sort_key(2, true, false)];
    assert!(!ordering_covers(&provided, &required, None));
}

#[test]
fn ordering_covers_rejects_direction_or_null_order_mismatch() {
    let required = vec![sort_key(1, true, false)];
    assert!(!ordering_covers(
        &[sort_key(1, false, false)],
        &required,
        None
    ));
    assert!(!ordering_covers(
        &[sort_key(1, true, true)],
        &required,
        None
    ));
}

#[test]
fn ordering_covers_uses_equivalence_classes() {
    let mut eq = EquivalenceClasses::default();
    eq.merge_pair(ColumnId(1), ColumnId(2));
    assert!(ordering_covers(
        &[sort_key(1, true, false)],
        &[sort_key(2, true, false)],
        Some(&eq)
    ));
}

#[test]
fn project_remap_accepts_column_refs_only() {
    let project_items = vec![
        ProjectItem {
            expr: col(1, "a"),
            output_name: "x".to_string(),
            output_column_id: ColumnId(10),
        },
        ProjectItem {
            expr: TypedExpr {
                kind: ExprKind::Literal(LiteralValue::Int(7)),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
            },
            output_name: "lit".to_string(),
            output_column_id: ColumnId(11),
        },
    ];
    let mut arena = ScalarArena::new();
    let project_items = intern_project_items(
        &mut arena,
        &project_items,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let sort_10 = intern_sort_items(
        &mut arena,
        &[sort_item(10, true, false)],
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let sort_11 = intern_sort_items(
        &mut arena,
        &[sort_item(11, true, false)],
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let source_columns = ColumnIdSet::from_columns([ColumnId(1)]);

    assert_eq!(
        passthrough_project_column_remap(&arena, &project_items),
        vec![(ColumnId(10), ColumnId(1))]
    );
    assert!(
        remap_sort_keys_through_project(&arena, &sort_10, &project_items, &source_columns)
            .is_some()
    );
    assert!(
        remap_sort_keys_through_project(&arena, &sort_11, &project_items, &source_columns)
            .is_none()
    );
}

#[test]
fn scalar_project_remap_accepts_column_refs_only() {
    let mut arena = ScalarArena::new();
    let source_key = scalar_col(&mut arena, 1, DataType::Utf8, false);
    let output_key = scalar_col(&mut arena, 10, DataType::Utf8, false);
    let literal = arena.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Int(7))),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    );
    let project_items = vec![
        ScalarProjectItem {
            expr: source_key.expr,
            output_name: "x".to_string(),
            output_column_id: ColumnId(10),
            expr_display: Some(ColumnDisplay {
                qualifier: Some("src".to_string()),
                column: "source_name".to_string(),
            }),
        },
        ScalarProjectItem {
            expr: literal,
            output_name: "lit".to_string(),
            output_column_id: ColumnId(11),
            expr_display: None,
        },
    ];
    let source_columns = ColumnIdSet::from_columns([ColumnId(1)]);

    assert_eq!(
        passthrough_project_column_remap(&arena, &project_items),
        vec![(ColumnId(10), ColumnId(1))]
    );
    let remapped =
        remap_sort_keys_through_project(&arena, &[output_key], &project_items, &source_columns)
            .expect("sort key should remap through passthrough scalar project");
    assert_eq!(remapped.len(), 1);
    assert_eq!(remapped[0].expr, source_key.expr);
    assert_eq!(remapped[0].display, project_items[0].expr_display);

    let literal_output_key = scalar_col(&mut arena, 11, DataType::Int64, false);
    assert!(
        remap_sort_keys_through_project(
            &arena,
            &[literal_output_key],
            &project_items,
            &source_columns
        )
        .is_none()
    );
}

#[test]
fn project_remap_rejects_source_missing_from_child() {
    let mut arena = ScalarArena::new();
    let identity = scalar_col(&mut arena, 29, DataType::Int64, true);
    let project_items = vec![ScalarProjectItem {
        expr: identity.expr,
        output_name: "k1".to_string(),
        output_column_id: ColumnId(29),
        expr_display: Some(ColumnDisplay {
            qualifier: None,
            column: "k1".to_string(),
        }),
    }];
    let source_columns = ColumnIdSet::from_columns([ColumnId(30)]);

    assert!(
        remap_sort_keys_through_project(&arena, &[identity], &project_items, &source_columns)
            .is_none(),
        "a source slot that is not produced by the child must not be pushed below the Project"
    );
}

#[test]
fn project_remap_accepts_unqualified_identity_produced_by_child() {
    let mut arena = ScalarArena::new();
    let identity = scalar_col(&mut arena, 5, DataType::Int64, true);
    let project_items = vec![ScalarProjectItem {
        expr: identity.expr,
        output_name: "id".to_string(),
        output_column_id: ColumnId(5),
        expr_display: Some(ColumnDisplay {
            qualifier: None,
            column: "id".to_string(),
        }),
    }];
    let source_columns = ColumnIdSet::from_columns([ColumnId(5)]);

    assert!(
        remap_sort_keys_through_project(&arena, &[identity], &project_items, &source_columns)
            .is_some(),
        "an identity projection is executable when the child exposes the same slot"
    );
}

#[test]
fn project_remap_preserves_passthrough_expr_metadata() {
    let project_items = vec![ProjectItem {
        expr: qualified_col(1, "src", "source_name", false),
        output_name: "alias_name".to_string(),
        output_column_id: ColumnId(10),
    }];
    let mut arena = ScalarArena::new();
    let project_items = intern_project_items(
        &mut arena,
        &project_items,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let sort_10 = intern_sort_items(
        &mut arena,
        &[sort_item(10, false, true)],
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let source_columns = ColumnIdSet::from_columns([ColumnId(1)]);

    let remapped =
        remap_sort_keys_through_project(&arena, &sort_10, &project_items, &source_columns)
            .expect("sort item should remap through passthrough project");

    assert_eq!(remapped.len(), 1);
    assert!(!remapped[0].asc);
    assert!(remapped[0].nulls_first);
    assert_eq!(arena.data_type(remapped[0].expr), &DataType::Utf8);
    assert!(!arena.nullable(remapped[0].expr));
    assert_eq!(
        scalar_expr_to_column_id(&arena, remapped[0].expr),
        Some(ColumnId(1))
    );
    let display = remapped[0].display.as_ref().unwrap();
    assert_eq!(display.qualifier.as_deref(), Some("src"));
    assert_eq!(display.column, "source_name");
}

#[test]
fn default_scan_capability_does_not_claim_ordered_topk() {
    assert_eq!(
        default_scan_topn_capability(),
        ScanTopNCapability::NoOrdering
    );
}

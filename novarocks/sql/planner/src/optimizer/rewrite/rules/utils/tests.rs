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

//! Exercise individual rules on optimizer trees without running the complete pipeline.

use super::*;
use crate::analysis::{ExprKind, OutputColumn, ProjectItem, TypedExpr};
use crate::column_id::ColumnId;
use crate::planner::logical::*;
use crate::planner::payload::*;
use crate::planner::table::TableDef;
use arrow::datatypes::DataType;
use novarocks_catalog_types::schema::ColumnDef;

// -----------------------------------------------------------------------
// collect_column_id_refs tests
// -----------------------------------------------------------------------

fn col_ref_expr(id: ColumnId) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: id,
            qualifier: None,
            column: format!("c{}", id.0),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    }
}

#[test]
fn simple_column_ref_collects_its_id() {
    let id = ColumnId::new_for_test(42);
    let expr = col_ref_expr(id);
    let result = collect_column_id_refs(&expr);
    assert_eq!(result.len(), 1);
    assert!(result.contains(&id));
}

#[test]
fn binary_op_collects_both_ids() {
    let id_left = ColumnId::new_for_test(1);
    let id_right = ColumnId::new_for_test(2);
    let expr = crate::common::binary_operator::test_operator(
        crate::analysis::BinOp::Eq,
        col_ref_expr(id_left),
        col_ref_expr(id_right),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let result = collect_column_id_refs(&expr);
    assert_eq!(result.len(), 2);
    assert!(result.contains(&id_left));
    assert!(result.contains(&id_right));
}

#[test]
fn unset_column_ref_collects_nothing() {
    let expr = col_ref_expr(ColumnId::UNSET);
    let result = collect_column_id_refs(&expr);
    assert!(result.is_empty(), "UNSET must be excluded from the result");
}

#[test]
fn scalar_column_ref_strict_collects_its_id() {
    let id = ColumnId::new_for_test(42);
    let mut arena = ScalarArena::new();
    let expr = arena.intern(
        ScalarNode::ColumnRef(id),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    );

    let result = collect_scalar_column_id_refs_strict(&arena, expr)
        .expect("resolved scalar column refs should be collected");

    assert_eq!(result.len(), 1);
    assert!(result.contains(&id));
}

#[test]
fn scalar_unset_column_ref_strict_returns_none() {
    let mut arena = ScalarArena::new();
    let expr = arena.intern(
        ScalarNode::ColumnRef(ColumnId::UNSET),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    );

    assert!(collect_scalar_column_id_refs_strict(&arena, expr).is_none());
}

// -----------------------------------------------------------------------
// collect_output_ids / collect_output_ids_ordered tests
// -----------------------------------------------------------------------

fn make_output_column(id: ColumnId, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: id,
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

        is_internal: false,
    }
}

fn three_col_scan(ids: [ColumnId; 3]) -> LogicalPlanNode {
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
    LogicalPlanNode::new(
        LogicalPlanKind::scan(PlanScanNode {
            database: "default".to_string(),
            table,
            alias: None,
            columns: vec![
                make_output_column(ids[0], "a"),
                make_output_column(ids[1], "b"),
                make_output_column(ids[2], "c"),
            ],
            predicates: vec![],
            required_columns: None,
            mv_rewritten_from: None,
        }),
        vec![],
        None,
    )
}

#[test]
fn scan_with_three_output_columns_returns_all_ids() {
    let ids = [
        ColumnId::new_for_test(1),
        ColumnId::new_for_test(2),
        ColumnId::new_for_test(3),
    ];
    let plan = three_col_scan(ids);
    let result = collect_output_ids(&plan);
    assert_eq!(result.len(), 3);
    for id in &ids {
        assert!(result.contains(id), "expected {:?} in result", id);
    }
}

#[test]
fn scan_output_ids_ordered_preserves_column_order() {
    let ids = [
        ColumnId::new_for_test(10),
        ColumnId::new_for_test(20),
        ColumnId::new_for_test(30),
    ];
    let plan = three_col_scan(ids);
    let ordered = collect_output_ids_ordered(&plan);
    assert_eq!(ordered, vec![ids[0], ids[1], ids[2]]);
}

#[test]
fn join_output_ids_are_left_then_right() {
    let left_ids = [
        ColumnId::new_for_test(1),
        ColumnId::new_for_test(2),
        ColumnId::new_for_test(3),
    ];
    let right_ids = [
        ColumnId::new_for_test(4),
        ColumnId::new_for_test(5),
        ColumnId::new_for_test(6),
    ];
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Join(LogicalJoinNode {
            naa_author: None,
            join_type: crate::analysis::JoinKind::Inner,
            condition: None,
        }),
        vec![three_col_scan(left_ids), three_col_scan(right_ids)],
        None,
    );
    let ordered = collect_output_ids_ordered(&plan);
    let expected: Vec<ColumnId> = left_ids.iter().chain(right_ids.iter()).copied().collect();
    assert_eq!(ordered, expected);
}

/// A Project with one passthrough ColumnRef item and one computed item
/// (whose output_column_id is explicitly set) must return both ids.
/// This validates that `collect_output_ids_ordered` now reads
/// `output_column_id` instead of peeking at the expr's ColumnRef.
#[test]
fn project_passthrough_and_computed_both_collected() {
    use crate::analysis::{BinOp, ProjectItem};

    let pass_id = ColumnId::new_for_test(10);
    let comp_id = ColumnId::new_for_test(20);

    let scan = three_col_scan([
        pass_id,
        ColumnId::new_for_test(11),
        ColumnId::new_for_test(12),
    ]);

    // Passthrough item: expr is a ColumnRef with pass_id.
    let passthrough_item = ProjectItem {
        expr: col_ref_expr(pass_id),
        output_name: "a".to_string(),
        output_column_id: pass_id,
    };

    // Computed item: expr is a BinaryOp (not a ColumnRef), but output_column_id is set.
    let computed_item = ProjectItem {
        expr: crate::common::binary_operator::test_operator(
            BinOp::Add,
            col_ref_expr(pass_id),
            col_ref_expr(ColumnId::new_for_test(11)),
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        ),
        output_name: "computed".to_string(),
        output_column_id: comp_id,
    };

    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items: vec![passthrough_item, computed_item],
            output_qualifier: None,
        }),
        vec![scan],
        None,
    );

    let ordered = collect_output_ids_ordered(&plan);
    assert_eq!(
        ordered,
        vec![pass_id, comp_id],
        "both passthrough and computed output_column_ids must be returned"
    );
}

/// A Project item with UNSET output_column_id must be excluded
/// (synthetic dict-slot items that are never addressed by pruning).
#[test]
fn project_unset_output_column_id_excluded() {
    use crate::analysis::ProjectItem;

    let real_id = ColumnId::new_for_test(5);
    let scan = three_col_scan([
        real_id,
        ColumnId::new_for_test(6),
        ColumnId::new_for_test(7),
    ]);

    let real_item = ProjectItem {
        expr: col_ref_expr(real_id),
        output_name: "c".to_string(),
        output_column_id: real_id,
    };
    let unset_item = ProjectItem {
        expr: col_ref_expr(ColumnId::UNSET),
        output_name: "__synthetic".to_string(),
        output_column_id: ColumnId::UNSET,
    };

    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items: vec![real_item, unset_item],
            output_qualifier: None,
        }),
        vec![scan],
        None,
    );

    let ordered = collect_output_ids_ordered(&plan);
    assert_eq!(ordered, vec![real_id], "UNSET items must be filtered out");
}

#[test]
fn generate_series_output_id_is_collected() {
    use crate::planner::payload::PlanGenerateSeriesNode;

    let output_id = ColumnId::new_for_test(88);
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::GenerateSeries(PlanGenerateSeriesNode {
            start: 1,
            end: 3,
            step: 1,
            column_name: "x".to_string(),
            alias: Some("gs".to_string()),
            output_column_id: output_id,
        }),
        vec![],
        None,
    );

    let ordered = collect_output_ids_ordered(&plan);
    assert_eq!(
        ordered,
        vec![output_id],
        "GenerateSeries must expose its output ColumnId to pruning helpers"
    );
    let unordered = collect_output_ids(&plan);
    assert_eq!(unordered.len(), 1);
    assert!(unordered.contains(&output_id));
}

// ---------------------------------------------------------------------
// join_equi_keys tests
// ---------------------------------------------------------------------

fn nullable_scan(alias: &str, table: &str, cols: &[(&str, u32)]) -> LogicalPlanNode {
    let column_defs = cols
        .iter()
        .map(|(name, _)| ColumnDef {
            name: name.to_string(),
            data_type: DataType::Int32,
            nullable: true,
            write_default: None,
            logical_type: None,
        })
        .collect();
    let output = cols
        .iter()
        .map(|(name, id)| OutputColumn {
            column_id: ColumnId::new_for_test(*id),
            name: name.to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true),

            is_internal: false,
        })
        .collect();
    LogicalPlanNode::new(
        LogicalPlanKind::scan(PlanScanNode {
            database: "default".to_string(),
            table: TableDef {
                name: table.to_string(),
                columns: column_defs,
                iceberg_row_lineage_metadata_columns: vec![],
                source: crate::compiler::mv_rewrite::test_scan_source(
                    crate::planner::table::SqlScanKind::ConnectorRead,
                ),
            },
            alias: Some(alias.to_string()),
            columns: output,
            predicates: vec![],
            required_columns: None,
            mv_rewritten_from: None,
        }),
        vec![],
        None,
    )
}

fn qcol(qualifier: &str, name: &str, id: u32) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId::new_for_test(id),
            qualifier: Some(qualifier.to_string()),
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true),
    }
}

fn eq_expr(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        crate::analysis::BinOp::Eq,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn and_expr(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::BooleanConnective {
            left: novarocks_sql_parser::ast::AstBox::new(left),
            op: crate::common::BooleanOp::And,
            right: novarocks_sql_parser::ast::AstBox::new(right),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),
    }
}

fn two_table_join(condition: Option<TypedExpr>) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Join(LogicalJoinNode {
            naa_author: None,
            join_type: crate::analysis::JoinKind::Inner,
            condition,
        }),
        vec![
            nullable_scan("l", "tl", &[("a", 1), ("a2", 3)]),
            nullable_scan("r", "tr", &[("b", 2), ("b2", 4)]),
        ],
        None,
    )
}

fn test_join_equi_keys(join_plan: &LogicalPlanNode) -> Vec<JoinEquiKey> {
    let LogicalPlanKind::Join(join) = &join_plan.kind else {
        panic!("expected Join test plan");
    };
    join_equi_keys(join, join_plan.left(), join_plan.right())
}

fn test_join_equi_keys_opt(join_plan: &LogicalPlanNode) -> (Vec<ScalarJoinEquiKey>, ScalarArena) {
    let mut arena = ScalarArena::new();
    let expr = crate::planner::optimizer_bridge::logical::to_optimizer_expr(join_plan, &mut arena);
    let Operator::LogicalJoin(join) = &expr.op else {
        panic!("expected LogicalJoin test expression");
    };
    (
        join_equi_keys_opt(join, expr.left(), expr.right(), &arena),
        arena,
    )
}

fn scalar_column_qualifier(arena: &ScalarArena, expr: ScalarId) -> Option<String> {
    let ScalarNode::ColumnRef(column_id) = arena.node(expr) else {
        panic!("expected ColumnRef scalar");
    };
    arena
        .column_display(*column_id)
        .and_then(|display| display.qualifier.clone())
}

#[test]
fn join_equi_keys_extracts_single_pair_oriented_left_right() {
    let join = two_table_join(Some(eq_expr(qcol("l", "a", 1), qcol("r", "b", 2))));
    let keys = test_join_equi_keys(&join);
    assert_eq!(keys.len(), 1);
    // left operand belongs to join.left, right operand to join.right.
    assert!(matches!(&keys[0].left.kind, ExprKind::ColumnRef { column, .. } if column == "a"));
    assert!(matches!(&keys[0].right.kind, ExprKind::ColumnRef { column, .. } if column == "b"));
}

#[test]
fn join_equi_keys_orients_reversed_pair() {
    // r.b = l.a  -> still left=a, right=b
    let join = two_table_join(Some(eq_expr(qcol("r", "b", 2), qcol("l", "a", 1))));
    let keys = test_join_equi_keys(&join);
    assert_eq!(keys.len(), 1);
    assert!(matches!(&keys[0].left.kind, ExprKind::ColumnRef { column, .. } if column == "a"));
    assert!(matches!(&keys[0].right.kind, ExprKind::ColumnRef { column, .. } if column == "b"));
}

#[test]
fn join_equi_keys_collects_each_and_conjunct() {
    let join = two_table_join(Some(and_expr(
        eq_expr(qcol("l", "a", 1), qcol("r", "b", 2)),
        eq_expr(qcol("l", "a2", 3), qcol("r", "b2", 4)),
    )));
    let keys = test_join_equi_keys(&join);
    assert_eq!(keys.len(), 2);
}

#[test]
fn join_equi_keys_skips_non_equi_and_missing_condition() {
    assert!(test_join_equi_keys(&two_table_join(None)).is_empty());
    let gt = crate::common::binary_operator::test_operator(
        crate::analysis::BinOp::Gt,
        qcol("l", "a", 1),
        qcol("r", "b", 2),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    assert!(test_join_equi_keys(&two_table_join(Some(gt))).is_empty());
}

#[test]
fn join_equi_keys_peels_cast_wrapper() {
    let cast_col = TypedExpr {
        kind: ExprKind::Cast {
            cast_mode: None,
            expr: novarocks_sql_parser::ast::AstBox::new(qcol("l", "a", 1)),
            target: DataType::Int64,
            decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    };
    let join = two_table_join(Some(eq_expr(cast_col, qcol("r", "b", 2))));
    let keys = test_join_equi_keys(&join);
    assert_eq!(keys.len(), 1);
    assert!(matches!(&keys[0].left.kind, ExprKind::ColumnRef { column, .. } if column == "a"));
}

#[test]
fn join_equi_keys_excludes_null_safe_eq() {
    let cond = crate::common::binary_operator::test_operator(
        crate::analysis::BinOp::EqForNull,
        qcol("l", "a", 1),
        qcol("r", "b", 2),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    assert!(test_join_equi_keys(&two_table_join(Some(cond))).is_empty());
}

#[test]
fn join_equi_keys_opt_excludes_null_safe_eq() {
    let cond = crate::common::binary_operator::test_operator(
        crate::analysis::BinOp::EqForNull,
        qcol("l", "a", 1),
        qcol("r", "b", 2),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    assert!(
        test_join_equi_keys_opt(&two_table_join(Some(cond)))
            .0
            .is_empty()
    );
}

#[test]
fn join_equi_keys_disambiguates_self_join_by_qualifier() {
    // q22 shape: same column name on both sides, distinct aliases.
    let join = LogicalPlanNode::new(
        LogicalPlanKind::Join(LogicalJoinNode {
            naa_author: None,
            join_type: crate::analysis::JoinKind::LeftSemi,
            condition: Some(eq_expr(qcol("a", "k", 1), qcol("b", "k", 2))),
        }),
        vec![
            nullable_scan("a", "t", &[("k", 1)]),
            nullable_scan("b", "t", &[("k", 2)]),
        ],
        None,
    );
    let keys = test_join_equi_keys(&join);
    assert_eq!(keys.len(), 1);
    assert!(
        matches!(&keys[0].left.kind, ExprKind::ColumnRef { qualifier: Some(q), .. } if q == "a")
    );
    assert!(
        matches!(&keys[0].right.kind, ExprKind::ColumnRef { qualifier: Some(q), .. } if q == "b")
    );
}

#[test]
fn join_equi_keys_opt_disambiguates_self_join_by_qualifier() {
    let join = LogicalPlanNode::new(
        LogicalPlanKind::Join(LogicalJoinNode {
            naa_author: None,
            join_type: crate::analysis::JoinKind::LeftSemi,
            condition: Some(eq_expr(qcol("a", "k", 1), qcol("b", "k", 2))),
        }),
        vec![
            nullable_scan("a", "t", &[("k", 1)]),
            nullable_scan("b", "t", &[("k", 2)]),
        ],
        None,
    );
    let (keys, arena) = test_join_equi_keys_opt(&join);
    assert_eq!(keys.len(), 1);
    assert_eq!(
        scalar_column_qualifier(&arena, keys[0].left).as_deref(),
        Some("a")
    );
    assert_eq!(
        scalar_column_qualifier(&arena, keys[0].right).as_deref(),
        Some("b")
    );
}

fn derived_project_with_output_id(name: &str, source_id: u32, output_id: u32) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items: vec![ProjectItem {
                expr: TypedExpr {
                    kind: ExprKind::ColumnRef {
                        column_id: ColumnId::new_for_test(source_id),
                        qualifier: None,
                        column: format!("{name}_source"),
                    },
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int32,
                        true,
                    ),
                },
                output_name: "k".to_string(),
                output_column_id: ColumnId::new_for_test(output_id),
            }],
            output_qualifier: None,
        }),
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Values(PlanValuesNode {
                rows: vec![],
                columns: vec![OutputColumn {
                    column_id: ColumnId::new_for_test(source_id),
                    name: format!("{name}_source"),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int32,
                        true,
                    ),

                    is_internal: false,
                }],
            }),
            vec![],
            None,
        )],
        None,
    )
}

#[test]
fn join_equi_keys_classifies_alias_free_project_outputs_by_column_id() {
    let join = LogicalPlanNode::new(
        LogicalPlanKind::Join(LogicalJoinNode {
            naa_author: None,
            join_type: crate::analysis::JoinKind::Inner,
            condition: Some(eq_expr(qcol("a", "k", 101), qcol("b", "k", 202))),
        }),
        vec![
            derived_project_with_output_id("left", 11, 101),
            derived_project_with_output_id("right", 22, 202),
        ],
        None,
    );

    let keys = test_join_equi_keys(&join);
    assert_eq!(keys.len(), 1);
    assert!(
        matches!(&keys[0].left.kind, ExprKind::ColumnRef { column_id, qualifier: Some(q), column, .. }
                if *column_id == ColumnId::new_for_test(101) && q == "a" && column == "k")
    );
    assert!(
        matches!(&keys[0].right.kind, ExprKind::ColumnRef { column_id, qualifier: Some(q), column, .. }
                if *column_id == ColumnId::new_for_test(202) && q == "b" && column == "k")
    );
}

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

//! Check the child requirements and project items on either side of pruning.

use super::*;
use crate::analysis::OutputColumn;
use crate::column_id::{ColumnId, ColumnRefFactory};
use crate::optimizer::operator::{Operator, ProjectOp, ScalarProjectItem, ScanOp};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::context::{RewriteConsumer, RewriteContext};
use crate::optimizer::scalar::{self, ScalarArena, ScalarNode};
use crate::planner::table::TableDef;
use arrow::datatypes::DataType;
use novarocks_catalog_types::schema::ColumnDef;
use std::cell::RefCell;
use std::collections::HashSet;
use std::rc::Rc;

fn make_scan(id_a: ColumnId, id_b: ColumnId, id_c: ColumnId) -> OptExpr {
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
        database: "db".to_string(),
        table,
        alias: None,
        stats_ref: None,
        columns: vec![
            OutputColumn {
                column_id: id_a,
                name: "a".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

                is_internal: false,
            },
            OutputColumn {
                column_id: id_b,
                name: "b".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

                is_internal: false,
            },
            OutputColumn {
                column_id: id_c,
                name: "c".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

                is_internal: false,
            },
        ],
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    }))
}

/// Intern a simple column-ref expression into the arena.
fn col_ref_item(arena: &mut ScalarArena, id: ColumnId, name: &str) -> ScalarProjectItem {
    let expr = arena.intern(
        ScalarNode::ColumnRef(id),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    );
    ScalarProjectItem {
        expr,
        output_name: name.to_string(),
        output_column_id: id,
        expr_display: None,
    }
}

fn ctx_with_factory_and_arena() -> (RewriteContext<'static>, Rc<RefCell<ScalarArena>>) {
    let mut ctx = RewriteContext::new(
        RewriteConsumer::Query,
        crate::optimizer::options::SessionOptimizerSettings::default(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    );
    let factory = Rc::new(RefCell::new(ColumnRefFactory::new()));
    ctx.set_column_ref_factory(factory);
    let arena = Rc::new(RefCell::new(ScalarArena::new()));
    ctx.set_scalar_arena(Rc::clone(&arena));
    (ctx, arena)
}

fn project_expr(
    input: OptExpr,
    items: Vec<ScalarProjectItem>,
    required_output_columns: Option<HashSet<ColumnId>>,
) -> OptExpr {
    OptExpr {
        op: Operator::LogicalProject(ProjectOp {
            items,
            output_qualifier: None,
        }),
        children: vec![input],
        required_output_columns,
    }
}

#[test]
fn prune_project_filters_items_to_needed_subset() {
    let id_a = ColumnId::new_for_test(1);
    let id_b = ColumnId::new_for_test(2);
    let id_c = ColumnId::new_for_test(3);

    let (mut ctx, arena_rc) = ctx_with_factory_and_arena();
    let items = {
        let mut arena = arena_rc.borrow_mut();
        vec![
            col_ref_item(&mut arena, id_a, "a"),
            col_ref_item(&mut arena, id_b, "b"),
            col_ref_item(&mut arena, id_c, "c"),
        ]
    };

    // Only b is needed.
    let mut needed = HashSet::new();
    needed.insert(id_b);

    let expr = project_expr(make_scan(id_a, id_b, id_c), items, Some(needed));
    let rule = PruneProjectColumns;
    let result = rule.apply(expr, &mut ctx).unwrap();

    let changed = match result {
        RewriteResult::Changed(p) => p,
        other => panic!("expected Changed, got {:?}", other),
    };
    let Operator::LogicalProject(pruned) = &changed.op else {
        panic!("expected Project");
    };

    assert_eq!(pruned.items.len(), 1);
    assert_eq!(pruned.items[0].output_column_id, id_b);
}

#[test]
fn prune_project_noop_when_required_output_columns_is_none() {
    let id_a = ColumnId::new_for_test(1);
    let id_b = ColumnId::new_for_test(2);
    let id_c = ColumnId::new_for_test(3);

    let (mut ctx, arena_rc) = ctx_with_factory_and_arena();
    let items = {
        let mut arena = arena_rc.borrow_mut();
        vec![
            col_ref_item(&mut arena, id_a, "a"),
            col_ref_item(&mut arena, id_b, "b"),
            col_ref_item(&mut arena, id_c, "c"),
        ]
    };

    let expr = project_expr(make_scan(id_a, id_b, id_c), items, None);

    let rule = PruneProjectColumns;
    let result = rule.apply(expr, &mut ctx).unwrap();

    assert!(
        matches!(result, RewriteResult::Unchanged),
        "must be no-op when required_output_columns is None"
    );
}

#[test]
fn prune_project_all_items_dropped_produces_auto_fill() {
    // needed is a set that contains no item output_column_ids.
    let id_a = ColumnId::new_for_test(1);
    let id_b = ColumnId::new_for_test(2);
    let id_c = ColumnId::new_for_test(3);
    let id_unknown = ColumnId::new_for_test(999);

    let (mut ctx, arena_rc) = ctx_with_factory_and_arena();
    let items = {
        let mut arena = arena_rc.borrow_mut();
        vec![
            col_ref_item(&mut arena, id_a, "a"),
            col_ref_item(&mut arena, id_b, "b"),
        ]
    };

    // Needed is {999} — not present in any item's output_column_id.
    let mut needed = HashSet::new();
    needed.insert(id_unknown);

    let expr = project_expr(make_scan(id_a, id_b, id_c), items, Some(needed));
    let rule = PruneProjectColumns;
    let result = rule.apply(expr, &mut ctx).unwrap();

    let changed = match result {
        RewriteResult::Changed(p) => p,
        other => panic!("expected Changed, got {:?}", other),
    };
    let Operator::LogicalProject(pruned) = &changed.op else {
        panic!("expected Project");
    };

    assert_eq!(
        pruned.items.len(),
        1,
        "auto-fill must produce exactly 1 item"
    );
    // The auto-fill item's output_name must follow the auto_fill_ convention.
    assert!(
        pruned.items[0].output_name.starts_with("auto_fill_"),
        "auto-fill item name must start with 'auto_fill_'"
    );
}

/// Regression test for the false-Unchanged bug: a Project with exactly ONE item
/// whose `output_column_id` is NOT in `needed`. Auto-fill fires and replaces the
/// single item — lengths coincidentally match (1 == 1) but the result must be
/// `Changed` and the surviving item must be the auto-fill const, not the original.
#[test]
fn prune_project_single_item_dropped_auto_fill_is_changed() {
    let id_a = ColumnId::new_for_test(1);
    let id_unknown = ColumnId::new_for_test(999);

    let id_b = ColumnId::new_for_test(2);
    let id_c = ColumnId::new_for_test(3);

    let (mut ctx, arena_rc) = ctx_with_factory_and_arena();
    let items = {
        let mut arena = arena_rc.borrow_mut();
        vec![col_ref_item(&mut arena, id_a, "a")] // single item, NOT in needed
    };

    // needed = {999} — not present in the single item's output_column_id.
    let mut needed = HashSet::new();
    needed.insert(id_unknown);

    let expr = project_expr(make_scan(id_a, id_b, id_c), items, Some(needed));
    let rule = PruneProjectColumns;
    let result = rule.apply(expr, &mut ctx).unwrap();

    // Must be Changed — not Unchanged — even though original_len == new_items.len() == 1.
    let changed = match result {
        RewriteResult::Changed(p) => p,
        other => panic!(
            "expected Changed but got {:?} — auto-fill false-Unchanged bug is present",
            other
        ),
    };
    let Operator::LogicalProject(pruned) = &changed.op else {
        panic!("expected Project");
    };

    assert_eq!(
        pruned.items.len(),
        1,
        "must have exactly one item (auto-fill)"
    );
    // The auto-fill item's output name must follow the auto_fill_ convention.
    assert!(
        pruned.items[0].output_name.starts_with("auto_fill_"),
        "surviving item must be the auto-fill literal, not the original ColumnRef"
    );
    assert!(matches!(
        rule.apply(changed, &mut ctx).unwrap(),
        RewriteResult::Unchanged
    ));
}

/// Carve-out regression test: an `assert_true` item in a Project is
/// NEVER dropped by `PruneProjectColumns`, even when nothing upstream
/// references its `output_column_id`.
#[test]
fn prune_project_assert_true_item_survives_even_when_not_in_needed() {
    for (id, name) in [
        (crate::functions::ASSERT_TRUE_ID, "assert_true"),
        (
            crate::functions::ASSERT_SCALAR_SUBQUERY_ID,
            "assert_scalar_subquery",
        ),
        (crate::functions::ASSERT_INSERT_ROW_ID, "assert_insert_row"),
    ] {
        use novarocks_scalar_types::FunctionValueType;
        let count_id = ColumnId::new_for_test(2);
        let id_x = ColumnId::new_for_test(1);
        let out_x = ColumnId::new_for_test(101);
        let assert_id = ColumnId::new_for_test(200);

        let (mut ctx, arena_rc) = ctx_with_factory_and_arena();
        let items = {
            let mut arena = arena_rc.borrow_mut();
            // x → out_x item
            let x_expr = arena.intern(
                ScalarNode::ColumnRef(id_x),
                novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
            );
            let x_item = ScalarProjectItem {
                expr: x_expr,
                output_name: "x".to_string(),
                output_column_id: out_x,
                expr_display: None,
            };
            let count = arena.intern(
                ScalarNode::ColumnRef(count_id),
                FunctionValueType::new(DataType::Int64, false),
            );
            let one = arena.intern(
                ScalarNode::Literal(scalar::HashableLiteral(crate::analysis::LiteralValue::Int(
                    1,
                ))),
                FunctionValueType::new(DataType::Int64, false),
            );
            let valid = arena.test_intern_operator(
                crate::analysis::BinOp::Le,
                count,
                one,
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            );
            let control = crate::optimizer::test_optimizer_control();
            let argument =
                crate::optimizer::scalar::function_argument(&arena, valid, control).unwrap();
            let selected = crate::functions::bind_assertion(
                test_metadata![Value, System],
                id,
                &[argument],
                control,
            )
            .unwrap();
            let binding = crate::binding::SqlFunctionBinding::from_plan(
                crate::binding::PlanBindingAuthority::Optimizer(
                    crate::optimizer::BindingAuthority(()),
                ),
                selected,
                novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
            );
            let assert_expr = arena.intern(
                ScalarNode::FunctionCall {
                    binding,
                    volatility: crate::functions::FunctionVolatility::Immutable,
                    name: name.to_string(),
                    args: vec![valid],
                    distinct: false,
                },
                novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
            );
            let assert_item = ScalarProjectItem {
                expr: assert_expr,
                output_name: "__assert".to_string(),
                output_column_id: assert_id,
                expr_display: None,
            };
            vec![x_item, assert_item]
        };

        let mut scan = make_scan(id_x, count_id, ColumnId::new_for_test(3));
        let Operator::LogicalScan(scan_op) = &mut scan.op else {
            unreachable!()
        };
        scan_op.columns[1].value_type = FunctionValueType::new(DataType::Int64, false);
        scan_op.table.columns[1].data_type = DataType::Int64;
        let tagged = crate::optimizer::rewrite::required_columns::tag_required_columns(
            project_expr(scan, items, None),
            &arena_rc.borrow(),
            Some(HashSet::from([out_x])),
        );
        assert_eq!(
            tagged.children[0].required_output_columns,
            Some(HashSet::from([id_x, count_id]))
        );
        assert!(matches!(
            PruneProjectColumns.apply(tagged, &mut ctx).unwrap(),
            RewriteResult::Unchanged
        ));
    }
}

#[test]
fn only_consumed_project_values_and_their_inputs_survive_pruning() {
    use crate::analysis::BinOp;
    use novarocks_scalar_types::DecimalOverflowPolicy::{OutputNull, ReportError};
    let input = ColumnId::new_for_test(1);
    let unused_input = ColumnId::new_for_test(2);
    let third_input = ColumnId::new_for_test(3);
    let kept = ColumnId::new_for_test(4);
    let side = ColumnId::new_for_test(5);
    for (carrier, op, policy, may_raise) in [
        (DataType::Decimal128(38, 0), BinOp::Mul, OutputNull, true),
        (DataType::Decimal128(38, 0), BinOp::Add, ReportError, true),
        (DataType::Decimal128(38, 0), BinOp::Add, OutputNull, true),
        (DataType::Float64, BinOp::Add, OutputNull, false),
    ] {
        let (mut ctx, arena_rc) = ctx_with_factory_and_arena();
        let mut scan = make_scan(input, unused_input, third_input);
        let Operator::LogicalScan(scan_op) = &mut scan.op else {
            unreachable!()
        };
        scan_op.columns[1].value_type =
            novarocks_scalar_types::FunctionValueType::try_with_logical_type(
                carrier.clone(),
                scan_op.columns[1].value_type.nullable(),
                scan_op.columns[1].value_type.logical_type(),
            )
            .unwrap();
        scan_op.table.columns[1].data_type = carrier.clone();
        let items = {
            let mut arena = arena_rc.borrow_mut();
            let mut plain = col_ref_item(&mut arena, input, "kept");
            plain.output_column_id = kept;
            let source = arena.intern(
                ScalarNode::ColumnRef(unused_input),
                novarocks_scalar_types::FunctionValueType::new(carrier.clone(), false),
            );
            let expr = arena.test_intern_operator(op, source, source, policy);
            assert_eq!(arena.effects(expr).may_raise_data(), may_raise);
            vec![
                plain,
                ScalarProjectItem {
                    expr,
                    output_name: "side".into(),
                    output_column_id: side,
                    expr_display: None,
                },
            ]
        };
        let expr = project_expr(scan, items, None);
        let consumed = crate::optimizer::rewrite::required_columns::tag_required_columns(
            expr.clone(),
            &arena_rc.borrow(),
            Some(HashSet::from([kept, side])),
        );
        assert_eq!(
            consumed.children[0].required_output_columns,
            Some(HashSet::from([input, unused_input])),
        );
        assert!(matches!(
            PruneProjectColumns.apply(consumed, &mut ctx).unwrap(),
            RewriteResult::Unchanged
        ));
        let unused = crate::optimizer::rewrite::required_columns::tag_required_columns(
            expr,
            &arena_rc.borrow(),
            Some(HashSet::from([kept])),
        );
        assert_eq!(
            unused.children[0].required_output_columns,
            Some(HashSet::from([input])),
            "{carrier:?}/{op:?}/{policy:?}"
        );
        let RewriteResult::Changed(changed) = PruneProjectColumns.apply(unused, &mut ctx).unwrap()
        else {
            panic!("unused {carrier:?}/{op:?}/{policy:?} should be pruned");
        };
        let Operator::LogicalProject(project) = changed.op else {
            unreachable!()
        };
        assert_eq!(project.items.len(), 1);
        assert_eq!(project.items[0].output_column_id, kept);
    }
}

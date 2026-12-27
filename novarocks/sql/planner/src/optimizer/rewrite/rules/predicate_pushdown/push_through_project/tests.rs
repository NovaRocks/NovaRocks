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

// Inspect rule-local scalar identities and residual locations before further rewrites.

use std::cell::RefCell;
use std::rc::Rc;

use super::*;
use crate::analysis::{BinOp, ExprKind, LiteralValue, OutputColumn, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::operator::{FilterOp, Operator, ProjectOp, ScalarProjectItem, ScanOp};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::tree_binder::bind_tree;
use crate::optimizer::scalar::ScalarArena;
use crate::planner::table::TableDef;
use arrow::datatypes::DataType;
use novarocks_catalog_types::schema::ColumnDef;

// Helper: intern a TypedExpr that uses ColumnId::UNSET (used for
// passthrough project tests where column ids are not resolved).
// NOTE: intern_typed panics on UNSET column refs — so we build items
// using real ColumnIds here. Use ColumnId::new_for_test to keep tests
// simple with stable ids.

fn col_id(n: u32) -> ColumnId {
    ColumnId::new_for_test(n)
}

fn col_ref(name: &str, id: ColumnId) -> TypedExpr {
    TypedExpr {
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

        kind: ExprKind::ColumnRef {
            column_id: id,
            qualifier: None,
            column: name.into(),
        },
    }
}

fn qualified_col_ref(qualifier: &str, name: &str, id: ColumnId) -> TypedExpr {
    TypedExpr {
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

        kind: ExprKind::ColumnRef {
            column_id: id,
            qualifier: Some(qualifier.into()),
            column: name.into(),
        },
    }
}

fn int_lit(v: i64) -> TypedExpr {
    TypedExpr {
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

        kind: ExprKind::Literal(LiteralValue::Int(v)),
    }
}

fn is_not_null(expr: TypedExpr) -> TypedExpr {
    TypedExpr {
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),

        kind: ExprKind::IsNull {
            expr: novarocks_sql_parser::ast::AstBox::new(expr),
            negated: true,
        },
    }
}

fn eq(a: TypedExpr, b: TypedExpr) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        BinOp::Eq,
        a,
        b,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn and(a: TypedExpr, b: TypedExpr) -> TypedExpr {
    TypedExpr {
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),

        kind: ExprKind::BooleanConnective {
            left: novarocks_sql_parser::ast::AstBox::new(a),
            op: crate::common::BooleanOp::And,
            right: novarocks_sql_parser::ast::AstBox::new(b),
        },
    }
}

fn make_table_def(cols: &[(&str, ColumnId)]) -> TableDef {
    TableDef {
        name: "t".into(),
        columns: cols
            .iter()
            .map(|(n, _)| ColumnDef {
                name: (*n).into(),
                data_type: DataType::Int64,
                nullable: true,
                write_default: None,
                logical_type: None,
            })
            .collect(),
        iceberg_row_lineage_metadata_columns: vec![],
        source: crate::compiler::mv_rewrite::test_scan_source(
            crate::planner::table::SqlScanKind::ConnectorRead,
        ),
    }
}

fn scan_opt(_arena: &mut ScalarArena, cols: &[(&str, ColumnId)]) -> OptExpr {
    OptExpr::leaf(Operator::LogicalScan(ScanOp {
        database: "db".into(),
        table: make_table_def(cols),
        alias: None,
        stats_ref: None,
        columns: cols
            .iter()
            .map(|(n, id)| OutputColumn {
                column_id: *id,
                name: (*n).into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

                is_internal: false,
            })
            .collect(),
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    }))
}

/// Build a passthrough project: each column in `cols` is a bare ColumnRef.
fn passthrough_project_opt(
    arena: &mut ScalarArena,
    cols: &[(&str, ColumnId)],
    output_qualifier: Option<String>,
    input: OptExpr,
) -> OptExpr {
    let items: Vec<ScalarProjectItem> = cols
        .iter()
        .map(|(name, id)| {
            let expr_id = crate::planner::optimizer_bridge::scalar::intern_typed(
                arena,
                &col_ref(name, *id),
                crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
            )
            .unwrap();
            ScalarProjectItem {
                expr: expr_id,
                output_name: (*name).into(),
                output_column_id: *id,
                expr_display: None,
            }
        })
        .collect();
    OptExpr::new(
        Operator::LogicalProject(ProjectOp {
            items,
            output_qualifier,
        }),
        vec![input],
    )
}

fn filter_opt(arena: &mut ScalarArena, predicate: TypedExpr, child: OptExpr) -> OptExpr {
    let pred_id = crate::planner::optimizer_bridge::scalar::intern_typed(
        arena,
        &predicate,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    OptExpr::new(
        Operator::LogicalFilter(FilterOp { predicate: pred_id }),
        vec![child],
    )
}

fn make_ctx(arena: ScalarArena) -> RewriteContext<'static> {
    let mut ctx = RewriteContext::for_query(std::iter::empty::<String>());
    ctx.set_scalar_arena(Rc::new(RefCell::new(arena)));
    ctx
}

// Test 1: SELECT a, b FROM (SELECT a, b FROM t) WHERE a = 1
// Expected: Project(Filter(Scan)) — the predicate is pushed below the project.
#[test]
fn pushes_through_passthrough_project() {
    let mut arena = ScalarArena::new();
    let a_id = col_id(1);
    let b_id = col_id(2);
    let scan = scan_opt(&mut arena, &[("a", a_id), ("b", b_id)]);
    let project = passthrough_project_opt(&mut arena, &[("a", a_id), ("b", b_id)], None, scan);
    let filter = filter_opt(&mut arena, eq(col_ref("a", a_id), int_lit(1)), project);

    let rule = PushDownPredicateProject;
    let mut ctx = make_ctx(arena);
    assert!(
        bind_tree(
            &rule.pattern(),
            &filter,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_some()
    );
    let result = rule.apply(filter, &mut ctx).unwrap();

    match result {
        RewriteResult::Changed(out) => match &out.op {
            Operator::LogicalProject(_) => match &out.children[0].op {
                Operator::LogicalFilter(_) => match &out.children[0].children[0].op {
                    Operator::LogicalScan(_) => {}
                    other => panic!("expected Scan under Filter, got {:?}", other),
                },
                other => panic!("expected Filter under Project, got {:?}", other),
            },
            other => panic!("expected Project at top, got {:?}", other),
        },
        other => panic!("expected Changed, got {:?}", other),
    }
}

#[test]
fn rewrites_qualified_alias_predicate_before_pushdown() {
    let mut arena = ScalarArena::new();
    let item_sk_id = col_id(10);
    let scan = scan_opt(&mut arena, &[("item_sk", item_sk_id)]);
    let project = passthrough_project_opt(
        &mut arena,
        &[("item_sk", item_sk_id)],
        Some("asceding".into()),
        scan,
    );
    let filter = filter_opt(
        &mut arena,
        is_not_null(qualified_col_ref("asceding", "item_sk", item_sk_id)),
        project,
    );

    let rule = PushDownPredicateProject;
    let mut ctx = make_ctx(arena);
    let result = rule.apply(filter, &mut ctx).unwrap();

    match result {
        RewriteResult::Changed(out) => {
            assert!(matches!(out.op, Operator::LogicalProject(_)));
            let inner = &out.children[0];
            let Operator::LogicalFilter(inner_filter) = &inner.op else {
                panic!("expected pushed Filter below Project");
            };
            let arena_ref = ctx.scalar_arena();
            let arena = arena_ref.borrow();
            let pred_expr = crate::planner::optimizer_bridge::scalar::materialize(
                &arena,
                inner_filter.predicate,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap();
            let ExprKind::IsNull { expr, negated } = &pred_expr.kind else {
                panic!("expected pushed IS NOT NULL predicate");
            };
            assert!(*negated);
            let ExprKind::ColumnRef {
                column_id: pushed_col_id,
                column,
                ..
            } = &expr.kind
            else {
                panic!("expected pushed predicate to reference the Project input column");
            };
            // The pushed predicate must reference the underlying input column
            // (by column_id, which is the semantic identity in the arena model).
            // The qualifier is display-only and may reflect the intern_typed order,
            // so we do not assert on it here.
            assert_eq!(*pushed_col_id, item_sk_id);
            assert_eq!(column, "item_sk");
        }
        other => panic!("expected Changed, got {:?}", other),
    }
}

// Test 2: SELECT a+1 AS x FROM t WHERE x = 5
// No conjuncts are pushable; rule must return Unchanged.
#[test]
fn does_not_push_through_computed_projection() {
    let mut arena = ScalarArena::new();
    let a_id = col_id(1);
    let x_id = col_id(2);
    let scan = scan_opt(&mut arena, &[("a", a_id)]);
    // Build: Project(Scan) with computed item x = a + 1.
    let computed_expr = crate::common::binary_operator::test_operator(
        BinOp::Add,
        col_ref("a", a_id),
        int_lit(1),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let computed_id = crate::planner::optimizer_bridge::scalar::intern_typed(
        &mut arena,
        &computed_expr,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let project = OptExpr::new(
        Operator::LogicalProject(ProjectOp {
            items: vec![ScalarProjectItem {
                expr: computed_id,
                output_name: "x".into(),
                output_column_id: x_id,
                expr_display: None,
            }],
            output_qualifier: None,
        }),
        vec![scan],
    );
    let filter = filter_opt(&mut arena, eq(col_ref("x", x_id), int_lit(5)), project);

    let rule = PushDownPredicateProject;
    let mut ctx = make_ctx(arena);
    assert!(
        bind_tree(
            &rule.pattern(),
            &filter,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_some()
    );
    let result = rule.apply(filter, &mut ctx).unwrap();
    assert!(
        matches!(result, RewriteResult::Unchanged),
        "should not push through a computed projection"
    );
}

// Test 4: WHERE 1=1 (constant predicate, no column refs).
// Expected shape: Project(Filter(Scan))
#[test]
fn pushes_constant_predicate_through_project() {
    let mut arena = ScalarArena::new();
    let a_id = col_id(1);
    let scan = scan_opt(&mut arena, &[("a", a_id)]);
    let project = passthrough_project_opt(&mut arena, &[("a", a_id)], None, scan);
    let one_eq_one = eq(int_lit(1), int_lit(1));
    let filter = filter_opt(&mut arena, one_eq_one, project);
    let rule = PushDownPredicateProject;
    let mut ctx = make_ctx(arena);
    let result = rule.apply(filter, &mut ctx).unwrap();
    match result {
        RewriteResult::Changed(out) => {
            assert!(matches!(out.op, Operator::LogicalProject(_)));
            assert!(matches!(out.children[0].op, Operator::LogicalFilter(_)));
        }
        other => panic!("expected Changed, got {:?}", other),
    }
}

// Test 3: AND of a pass-through ref (a = 1) and a computed-expr ref (x = 1)
// Expected shape: Filter(Project(Filter(Scan)))
#[test]
fn partial_pushdown_through_project() {
    let mut arena = ScalarArena::new();
    let a_id = col_id(1);
    let x_id = col_id(2);
    let scan = scan_opt(&mut arena, &[("a", a_id)]);
    let computed_expr = crate::common::binary_operator::test_operator(
        BinOp::Add,
        col_ref("a", a_id),
        int_lit(1),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let passthrough_id = crate::planner::optimizer_bridge::scalar::intern_typed(
        &mut arena,
        &col_ref("a", a_id),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let computed_id = crate::planner::optimizer_bridge::scalar::intern_typed(
        &mut arena,
        &computed_expr,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let project = OptExpr::new(
        Operator::LogicalProject(ProjectOp {
            items: vec![
                ScalarProjectItem {
                    expr: passthrough_id,
                    output_name: "a".into(),
                    output_column_id: a_id,
                    expr_display: None,
                },
                ScalarProjectItem {
                    expr: computed_id,
                    output_name: "x".into(),
                    output_column_id: x_id,
                    expr_display: None,
                },
            ],
            output_qualifier: None,
        }),
        vec![scan],
    );
    let pred = and(
        eq(col_ref("a", a_id), int_lit(1)),
        eq(col_ref("x", x_id), int_lit(1)),
    );
    let filter = filter_opt(&mut arena, pred, project);
    let rule = PushDownPredicateProject;
    let mut ctx = make_ctx(arena);
    let result = rule.apply(filter, &mut ctx).unwrap();

    // Expected: Filter(Project(Filter(Scan)))
    match result {
        RewriteResult::Changed(out) => match &out.op {
            Operator::LogicalFilter(_) => match &out.children[0].op {
                Operator::LogicalProject(project) => {
                    assert_eq!(project.items[1].expr, computed_id);
                    match &out.children[0].children[0].op {
                        Operator::LogicalFilter(_) => {
                            match &out.children[0].children[0].children[0].op {
                                Operator::LogicalScan(_) => {}
                                other => panic!("expected Scan at bottom, got {:?}", other),
                            }
                        }
                        other => panic!("expected Filter under Project, got {:?}", other),
                    }
                }
                other => panic!("expected Project under outer Filter, got {:?}", other),
            },
            other => panic!("expected outer Filter at top, got {:?}", other),
        },
        other => panic!("expected Changed, got {:?}", other),
    }
}
#[test]
fn project_pushes_mapped_terms_in_order_including_fallible_terms() {
    let a = col_ref("a", col_id(1));
    let b = col_ref("b", col_id(2));
    let guard = eq(a, int_lit(3));
    let checked = eq(
        crate::common::binary_operator::test_operator(
            BinOp::Div,
            int_lit(12),
            b,
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        ),
        int_lit(4),
    );
    for predicate in [and(guard.clone(), checked.clone()), and(checked, guard)] {
        let mut arena = ScalarArena::new();
        let columns = [("a", col_id(1)), ("b", col_id(2))];
        let scan = scan_opt(&mut arena, &columns);
        let project = passthrough_project_opt(&mut arena, &columns, None, scan);
        let filter = filter_opt(&mut arena, predicate, project);
        let Operator::LogicalFilter(original) = &filter.op else {
            unreachable!()
        };
        let mut conjuncts = Vec::new();
        scalar_expr::split_conjuncts(&arena, original.predicate, &mut conjuncts);
        let mut ctx = make_ctx(arena);
        let result = PushDownPredicateProject.apply(filter, &mut ctx).unwrap();
        let RewriteResult::Changed(out) = result else {
            unreachable!()
        };
        assert!(matches!(out.op, Operator::LogicalProject(_)));
        let Operator::LogicalFilter(pushed) = &out.unary_input().op else {
            unreachable!()
        };
        let mut parts = Vec::new();
        scalar_expr::split_conjuncts(&ctx.scalar_arena().borrow(), pushed.predicate, &mut parts);
        assert_eq!(parts, conjuncts);
    }
}

#[test]
fn filter_eliminates_unused_rows_of_pure_projection_but_retains_internal_assertions() {
    use novarocks_functions::{
        FunctionArgument, FunctionBindingRequest, FunctionKind, FunctionResultType,
        FunctionValueType,
    };
    for (name, input_type, ordinary_row_error, expected_change) in [
        ("assert_true", DataType::Boolean, true, false),
        ("json_parse", DataType::Utf8, true, true),
        ("__json_try_read_text", DataType::Utf8, false, true),
    ] {
        let mut arena = ScalarArena::with_test_catalog(sql_catalog![Value, Json, System]);
        let scan = scan_opt(&mut arena, &[("a", col_id(1))]);
        let mut project = passthrough_project_opt(&mut arena, &[("a", col_id(1))], None, scan);
        let literal = if input_type == DataType::Boolean {
            LiteralValue::Bool(false)
        } else {
            LiteralValue::String("{".into())
        };
        let input = arena.intern(
            ScalarNode::Literal(crate::optimizer::scalar::HashableLiteral(literal)),
            novarocks_scalar_types::FunctionValueType::new(input_type.clone(), false),
        );
        let args = [FunctionArgument::Value {
            value_type: FunctionValueType::new(input_type, false),
            constant: None,
        }];
        let catalog = test_metadata![Value, Json, System];
        let bound = catalog
            .resolve_bound_trusted(
                name,
                FunctionKind::Scalar,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &args,
                    logical_argument_count: 1,
                },
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
        catalog
            .validate_bound(
                &bound,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &args,
                    logical_argument_count: 1,
                },
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
        let FunctionResultType::Scalar(output) = bound.selected.result_type.clone() else {
            unreachable!()
        };
        let volatility = bound.semantics.volatility;
        let call = arena.intern(
            ScalarNode::FunctionCall {
                name: name.into(),
                args: vec![input],
                distinct: false,
                binding: crate::binding::SqlFunctionBinding::from_plan(
                    crate::binding::PlanBindingAuthority::Optimizer(
                        crate::optimizer::BindingAuthority(()),
                    ),
                    bound,
                    novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
                ),
                volatility,
            },
            output,
        );
        let effects = arena.effects(call).expression;
        assert_eq!(effects.may_raise_row_error, ordinary_row_error, "{name}");
        assert!(!effects.may_raise_invocation_data, "{name}");
        let Operator::LogicalProject(proj) = &mut project.op else {
            unreachable!()
        };
        proj.items.push(ScalarProjectItem {
            expr: call,
            output_name: "side".into(),
            output_column_id: col_id(2),
            expr_display: None,
        });
        if name == "assert_true" {
            let left = scan_opt(&mut arena, &[("a", col_id(1))]);
            let right = scan_opt(&mut arena, &[("a", col_id(3))]);
            let join = OptExpr::new(
                Operator::LogicalJoin(crate::optimizer::operator::LogicalJoinOp {
                    output_columns: None,
                    join_type: crate::common::JoinKind::LeftOuter,
                    condition: None,
                    naa_author: None,
                }),
                vec![left, right],
            );
            let value = arena.intern(
                ScalarNode::ColumnRef(col_id(3)),
                FunctionValueType::new(DataType::Int64, true),
            );
            for id in [3, 4] {
                let mut items = proj.items.clone();
                items.push(ScalarProjectItem {
                    expr: value,
                    output_column_id: col_id(id),
                    output_name: "a".into(),
                    expr_display: None,
                });
                let mapped = project_bindings(&arena, &items, &join);
                assert!(mapped[&col_id(1)].is_some());
                assert!(mapped[&col_id(id)].is_none());
            }
        }
        let filter = filter_opt(&mut arena, eq(col_ref("a", col_id(1)), int_lit(1)), project);
        let mut ctx = make_ctx(arena);
        let result = PushDownPredicateProject.apply(filter, &mut ctx).unwrap();
        match (expected_change, result) {
            (true, RewriteResult::Changed(out)) => {
                let Operator::LogicalProject(project) = &out.op else {
                    panic!("new Filter belongs below the original Project");
                };
                assert!(project.items.iter().any(|item| item.expr == call));
                assert!(matches!(out.unary_input().op, Operator::LogicalFilter(_)));
            }
            (false, RewriteResult::Unchanged) => {}
            (_, other) => panic!("unexpected {name} rewrite: {other:?}"),
        }
    }
}
#[test]
fn filter_can_eliminate_rows_before_strict_or_catching_cast_without_omitting_projection() {
    use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType, TrinoCastMode};

    for (cast_mode, raises) in [(TrinoCastMode::Explicit, true), (TrinoCastMode::Try, false)] {
        let mut arena = ScalarArena::new();
        let key = col_id(1);
        let text = col_id(2);
        let result = col_id(3);
        let mut scan = scan_opt(&mut arena, &[("key", key), ("text", text)]);
        let Operator::LogicalScan(scan_op) = &mut scan.op else {
            unreachable!()
        };
        let source_type = FunctionValueType::new(DataType::Utf8, true);
        scan_op.columns[1].value_type = source_type.clone();
        let input = arena.intern(ScalarNode::ColumnRef(text), source_type);
        let cast = arena.intern(
            ScalarNode::Cast {
                child: input,
                target: DataType::Int64,
                decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
                cast_mode: Some(cast_mode),
            },
            FunctionValueType::new(DataType::Int64, true),
        );
        let effects = arena.effects(cast);
        assert_eq!(effects.expression.may_raise_row_error, raises);
        assert_eq!(effects.may_fail(), raises);

        let mut project = passthrough_project_opt(&mut arena, &[("key", key)], None, scan);
        let Operator::LogicalProject(project_op) = &mut project.op else {
            unreachable!()
        };
        project_op.items.push(ScalarProjectItem {
            expr: cast,
            output_name: "cast_result".into(),
            output_column_id: result,
            expr_display: None,
        });
        let filter = filter_opt(&mut arena, eq(col_ref("key", key), int_lit(42)), project);
        let mut ctx = make_ctx(arena);
        let RewriteResult::Changed(out) = PushDownPredicateProject.apply(filter, &mut ctx).unwrap()
        else {
            panic!("the bare key can filter before {cast_mode:?}");
        };
        let Operator::LogicalProject(project) = &out.op else {
            panic!("the required Project remains the output owner");
        };
        assert_eq!(project.items[1].expr, cast);
        assert!(matches!(out.unary_input().op, Operator::LogicalFilter(_)));
    }
}

#[test]
fn mv_sum_finish_keeps_invocation_data_and_only_moves_independent_filters() {
    use novarocks_functions::{
        FunctionArgument, FunctionBindingRequest, FunctionResultType, FunctionValueType,
        MvNumericKernel,
    };
    use novarocks_scalar_types::DecimalOverflowPolicy;
    let catalog = test_metadata![Value, Mv];
    let control = crate::compiler::SqlCompileControl::unbounded();
    for (filter_name, filter_column) in [("a", 1), ("sum_result", 2)] {
        let mut arena = ScalarArena::with_test_catalog(sql_catalog![Value, Mv]);
        let mut scan = scan_opt(
            &mut arena,
            &[
                ("a", col_id(1)),
                ("total", col_id(3)),
                ("n", col_id(4)),
                ("rows", col_id(5)),
                ("witness", col_id(6)),
            ],
        );
        let Operator::LogicalScan(source) = &mut scan.op else {
            unreachable!()
        };
        let types = [
            FunctionValueType::new(DataType::FixedSizeBinary(16), false),
            FunctionValueType::new(DataType::Int64, false),
            FunctionValueType::new(DataType::Int64, false),
            FunctionValueType::new(DataType::Int64, true),
        ];
        let args = source.columns[1..]
            .iter_mut()
            .zip(&types)
            .map(|(column, ty)| {
                column.value_type = ty.clone();
                arena.intern(ScalarNode::ColumnRef(column.column_id), ty.clone())
            })
            .collect();
        let arguments = types.map(|value_type| FunctionArgument::Value {
            value_type,
            constant: None,
        });
        let request = FunctionBindingRequest {
            arguments: &arguments,
            logical_argument_count: arguments.len(),
            expected_result_type: None,
        };
        let bound = MvNumericKernel::SumFinalize
            .bind(catalog, request, &control)
            .unwrap();
        catalog.validate_bound(&bound, request, &control).unwrap();
        let FunctionResultType::Scalar(output) = bound.selected.result_type.clone() else {
            unreachable!()
        };
        assert_eq!(output, FunctionValueType::new(DataType::Int64, true));
        let call = arena.intern(
            ScalarNode::FunctionCall {
                name: MvNumericKernel::SumFinalize.name().into(),
                args,
                distinct: false,
                volatility: bound.semantics.volatility,
                binding: crate::binding::SqlFunctionBinding::from_plan(
                    crate::binding::PlanBindingAuthority::Optimizer(
                        crate::optimizer::BindingAuthority(()),
                    ),
                    bound,
                    DecimalOverflowPolicy::ReportError,
                ),
            },
            output,
        );
        let effects = arena.effects(call);
        assert!(effects.expression.may_raise_invocation_data);
        assert!(effects.may_fail());
        let mut project = passthrough_project_opt(&mut arena, &[("a", col_id(1))], None, scan);
        let Operator::LogicalProject(proj) = &mut project.op else {
            unreachable!()
        };
        proj.items.push(ScalarProjectItem {
            expr: call,
            output_name: "sum_result".into(),
            output_column_id: col_id(2),
            expr_display: None,
        });
        let filter = filter_opt(
            &mut arena,
            eq(col_ref(filter_name, col_id(filter_column)), int_lit(1)),
            project,
        );
        let result = PushDownPredicateProject
            .apply(filter, &mut make_ctx(arena))
            .unwrap();
        match (filter_column, result) {
            (1, RewriteResult::Changed(out)) => {
                let Operator::LogicalProject(project) = &out.op else {
                    panic!("lost original projection")
                };
                assert!(project.items.iter().any(|item| item.expr == call));
                assert!(matches!(out.unary_input().op, Operator::LogicalFilter(_)));
            }
            (2, RewriteResult::Unchanged) => {}
            (_, other) => panic!("unexpected filter on {filter_name}: {other:?}"),
        }
    }
}

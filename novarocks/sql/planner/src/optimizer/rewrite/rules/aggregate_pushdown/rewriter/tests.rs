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

//! Check the types of the original and rewritten aggregate stages.

use super::*;
use crate::analysis::{BinOp, ExprKind, JoinKind, OutputColumn};
use crate::column_id::ColumnId;
use crate::optimizer::operator::{LogicalJoinOp, ScanOp};
use crate::optimizer::scalar::ScalarArena;
use crate::planner::table::TableDef;

use crate::planner::optimizer_bridge::scalar::{intern_typed, materialize};
use arrow::datatypes::DataType;

/// Deterministic test ColumnId for a column name: hash the name bytes to get a
/// non-zero u32 that is stable across invocations.
fn test_col_id(name: &str) -> ColumnId {
    let mut h: u32 = 2166136261;
    for b in name.bytes() {
        h ^= b as u32;
        h = h.wrapping_mul(16777619);
    }
    // Ensure non-zero (ColumnId(0) is UNSET).
    ColumnId::new_for_test((h % 10000) + 1)
}

fn col_ref_typed(name: &str, ty: DataType) -> crate::analysis::TypedExpr {
    crate::analysis::TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: test_col_id(name),
            qualifier: None,
            column: name.into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(ty, true),
    }
}

fn scan_opt(name: &str, cols: &[(&str, DataType)]) -> OptExpr {
    scan_opt_with_alias(
        name,
        None,
        &cols
            .iter()
            .map(|(c, ty)| (*c, test_col_id(c), ty.clone()))
            .collect::<Vec<_>>(),
    )
}

fn scan_opt_with_alias(
    name: &str,
    alias: Option<&str>,
    cols: &[(&str, ColumnId, DataType)],
) -> OptExpr {
    OptExpr::leaf(Operator::LogicalScan(ScanOp {
        database: "db".into(),
        table: TableDef {
            name: name.into(),
            columns: vec![],
            iceberg_row_lineage_metadata_columns: vec![],
            source: crate::compiler::mv_rewrite::test_scan_source(
                crate::planner::table::SqlScanKind::ConnectorRead,
            ),
        },
        alias: alias.map(str::to_string),
        stats_ref: None,
        columns: cols
            .iter()
            .map(|(n, id, ty)| OutputColumn {
                column_id: *id,
                name: (*n).into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(ty.clone(), false),

                is_internal: false,
            })
            .collect(),
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    }))
}

fn eq_typed(a: &str, b: &str) -> crate::analysis::TypedExpr {
    crate::common::binary_operator::test_operator(
        BinOp::Eq,
        col_ref_typed(a, DataType::Int64),
        col_ref_typed(b, DataType::Int64),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn join_opt(
    left: OptExpr,
    right: OptExpr,
    cond: Option<crate::analysis::TypedExpr>,
    arena: &mut ScalarArena,
) -> OptExpr {
    let cond_id = cond.as_ref().map(|c| {
        intern_typed(
            arena,
            c,
            crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
        )
        .unwrap()
    });
    OptExpr::new(
        Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: cond_id,
        }),
        vec![left, right],
    )
}

fn make_agg(
    group_by_typed: Vec<crate::analysis::TypedExpr>,
    mut agg_specs: Vec<ScalarAggregateSpec>,
    output_columns: Vec<OutputColumn>,
    arena: &mut ScalarArena,
) -> LogicalAggregateOp {
    let mut output_columns = output_columns;
    for (idx, column) in output_columns
        .iter_mut()
        .take(group_by_typed.len())
        .enumerate()
    {
        if column.column_id == ColumnId::UNSET {
            column.column_id = match &group_by_typed[idx].kind {
                ExprKind::ColumnRef { column_id, .. } => *column_id,
                _ => ColumnId::new_for_test(7000 + idx as u32),
            };
        }
    }
    for (idx, spec) in agg_specs.iter_mut().enumerate() {
        let output_idx = group_by_typed.len() + idx;
        if let Some(column) = output_columns.get_mut(output_idx) {
            let column_id = if column.column_id == ColumnId::UNSET {
                spec.output_column_id
            } else {
                column.column_id
            };
            column.column_id = column_id;
            spec.output_column_id = column_id;
        }
    }
    let group_key_columns: Vec<OutputColumn> = if output_columns.is_empty() {
        group_by_typed
            .iter()
            .enumerate()
            .map(|(idx, expr)| {
                let (column_id, name) = match &expr.kind {
                    ExprKind::ColumnRef {
                        column_id, column, ..
                    } => (*column_id, column.clone()),
                    _ => (
                        ColumnId::new_for_test(7000 + idx as u32),
                        format!("group_{idx}"),
                    ),
                };
                OutputColumn {
                    column_id,
                    name,
                    value_type: expr.value_type.clone(),

                    is_internal: false,
                }
            })
            .collect()
    } else {
        output_columns
            .iter()
            .take(group_by_typed.len())
            .cloned()
            .collect()
    };
    let aggregate_columns: Vec<OutputColumn> = if output_columns.is_empty() {
        agg_specs
            .iter()
            .map(|spec| OutputColumn {
                column_id: spec.output_column_id,
                name: agg_spec_display_name(spec, arena),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

                is_internal: false,
            })
            .collect()
    } else {
        output_columns
            .iter()
            .skip(group_by_typed.len())
            .cloned()
            .collect()
    };
    let group_by: Vec<ScalarId> = group_by_typed
        .iter()
        .map(|e| {
            intern_typed(
                arena,
                e,
                crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
            )
            .unwrap()
        })
        .collect();
    let state_inputs = vec![None; agg_specs.len()];
    let output_layout = AggregateOutputLayout::new(group_key_columns, aggregate_columns);
    LogicalAggregateOp::staged(
        AggStage::Single,
        group_by,
        agg_specs,
        output_layout,
        output_columns,
        state_inputs,
        false,
    )
}

fn count_spec(col: &str, arena: &mut ScalarArena) -> ScalarAggregateSpec {
    let arg = col_ref_typed(col, DataType::Int64);
    ScalarAggregateSpec {
        output_column_id: test_col_id(&format!("count({col})")),
        name: "count".into(),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![
                intern_typed(
                    arena,
                    &arg,
                    crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
                )
                .unwrap(),
            ],
            vec![],
            crate::functions::test_resolved_aggregate("count", &[DataType::Int64], false),
        ),
    }
}

fn sum_spec(col: &str, arena: &mut ScalarArena) -> ScalarAggregateSpec {
    let arg = col_ref_typed(col, DataType::Int64);
    ScalarAggregateSpec {
        output_column_id: test_col_id(&format!("sum({col})")),
        name: "sum".into(),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![
                intern_typed(
                    arena,
                    &arg,
                    crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
                )
                .unwrap(),
            ],
            vec![],
            crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
        ),
    }
}

fn unwrap_exposure_project(plan: OptExpr) -> (Vec<ScalarProjectItem>, OptExpr) {
    let Operator::LogicalProject(project) = plan.op else {
        panic!("expected exposure Project")
    };
    let aggregate_plan = plan.children.into_iter().next().expect("project child");
    assert!(
        matches!(&aggregate_plan.op, Operator::LogicalAggregate(_)),
        "expected final Aggregate under exposure Project"
    );
    (project.items, aggregate_plan)
}

#[test]
fn rewrites_count_to_sum_at_final_preserving_original_decimal_policy() {
    let mut arena = ScalarArena::new();
    let a = scan_opt("a", &[("k", DataType::Int64), ("v", DataType::Int64)]);
    let b = scan_opt("b", &[("k", DataType::Int64)]);
    let join = join_opt(a.clone(), b, Some(eq_typed("k", "k")), &mut arena);

    let mut count = count_spec("v", &mut arena);
    count.source = crate::binding::AggregateArgumentSource::uncertified(
        count.source.arguments().to_vec(),
        count.source.order_by().to_vec(),
        crate::binding::SqlFunctionBinding::from_plan(
            crate::binding::PlanBindingAuthority::Optimizer(crate::optimizer::BindingAuthority(())),
            count.source.binding().resolved().clone(),
            novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
        ),
    );
    let original = make_agg(
        vec![col_ref_typed("k", DataType::Int64)],
        vec![count.clone()],
        vec![
            OutputColumn {
                column_id: ColumnId::UNSET,
                name: "k".into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

                is_internal: false,
            },
            OutputColumn {
                column_id: ColumnId::UNSET,
                name: "count(v)".into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

                is_internal: false,
            },
        ],
        &mut arena,
    );
    let push = PushPlan {
        side: super::super::context::Side::Left,
        target_subtree: a,
        partial_groupby: original.group_by.clone(),
        partial_extra_groupby: vec![],
        partial_aggregates: vec![count],
    };
    let mut factory = ColumnRefFactory::new();
    let out = rewrite(
        &original,
        &join,
        push,
        &mut factory,
        &mut arena,
        sql_catalog![Value, Aggregate],
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect("aggregate pushdown rewrite");
    let (_, top_plan) = unwrap_exposure_project(out);
    let Operator::LogicalAggregate(top) = &top_plan.op else {
        panic!("expected final Aggregate");
    };
    assert!(top.is_split);
    assert_eq!(top.aggregates[0].name, "sum");
    assert_eq!(
        top.aggregates[0].source.binding().decimal_overflow_policy(),
        novarocks_scalar_types::DecimalOverflowPolicy::ReportError
    );
    let join_plan = top_plan.children.first().expect("final agg child");
    assert!(matches!(&join_plan.op, Operator::LogicalJoin(_)));
    let partial_plan = join_plan.children.first().expect("join left child");
    let Operator::LogicalAggregate(partial) = &partial_plan.op else {
        panic!("partial on left")
    };
    assert!(!partial.is_split);
    assert_eq!(partial.aggregates[0].name, "count");
    assert_eq!(
        partial.aggregates[0]
            .source
            .binding()
            .decimal_overflow_policy(),
        novarocks_scalar_types::DecimalOverflowPolicy::ReportError
    );
}

#[test]
fn pushdown_preserves_selected_domains_in_partial_final_and_exposure() {
    use arrow::datatypes::Field;
    use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};
    use std::sync::Arc;

    for (name, source) in [
        (
            "any_value",
            FunctionValueType::try_with_logical_type(
                DataType::LargeBinary,
                false,
                ValueLogicalType::Json,
            )
            .unwrap(),
        ),
        (
            "any_value",
            FunctionValueType::new(
                DataType::List(Arc::new(
                    Field::new("item", DataType::LargeBinary, false).with_metadata(
                        std::collections::HashMap::<String, String>::from([
                            ("nr_logical_type".into(), "json".into()),
                            ("provider.field-id".into(), "71".into()),
                        ]),
                    ),
                )),
                false,
            ),
        ),
        (
            "sum",
            FunctionValueType::try_with_logical_type(
                DataType::FixedSizeBinary(16),
                false,
                ValueLogicalType::LargeInt,
            )
            .unwrap(),
        ),
    ] {
        let mut arena = ScalarArena::new();
        let input = OutputColumn {
            column_id: ColumnId(1),
            name: "v".into(),
            value_type: source.clone(),
            is_internal: false,
        };
        let a = OptExpr::new(
            Operator::LogicalValues(crate::optimizer::operator::ValuesOp {
                rows: vec![],
                columns: vec![input.clone()],
            }),
            vec![],
        );
        let b = OptExpr::new(
            Operator::LogicalValues(crate::optimizer::operator::ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            vec![],
        );
        let join = join_opt(a.clone(), b, None, &mut arena);
        let arg = column_ref_scalar(
            &mut arena,
            input.column_id,
            input.name,
            source,
            crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
        )
        .unwrap();
        let resolved = crate::optimizer::scalar::resolve_aggregate_binding(
            sql_catalog![Aggregate],
            &arena,
            name,
            &[arg],
            &[],
            true,
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
        let mut expected = crate::functions::aggregate_result_type(&resolved).clone();
        expected = expected.with_nullable(true).unwrap();
        let spec = ScalarAggregateSpec {
            output_column_id: ColumnId(2),
            name: name.into(),
            distinct: false,
            source: crate::binding::AggregateArgumentSource::uncertified(
                vec![arg],
                vec![],
                resolved,
            ),
        };
        let original = make_agg(
            vec![],
            vec![spec.clone()],
            vec![OutputColumn {
                column_id: ColumnId(2),
                name: format!("{name}(v)"),
                value_type: expected.clone(),
                is_internal: false,
            }],
            &mut arena,
        );
        let push = PushPlan {
            side: super::super::context::Side::Left,
            target_subtree: a,
            partial_groupby: vec![],
            partial_extra_groupby: vec![],
            partial_aggregates: vec![spec],
        };
        let mut factory = ColumnRefFactory::new();
        factory.reserve_until(2);
        let out = rewrite(
            &original,
            &join,
            push,
            &mut factory,
            &mut arena,
            sql_catalog![Aggregate],
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
        let (exposure, final_plan) = unwrap_exposure_project(out);
        let Operator::LogicalAggregate(final_aggregate) = &final_plan.op else {
            panic!("final aggregate");
        };
        let partial_plan = &final_plan.children[0].children[0];
        let Operator::LogicalAggregate(partial) = &partial_plan.op else {
            panic!("partial aggregate");
        };
        assert_eq!(
            partial.output_layout.aggregate_columns[0].value_type,
            expected
        );
        assert_eq!(
            final_aggregate.output_layout.aggregate_columns[0].value_type,
            expected
        );
        assert_eq!(
            arena.value_type(final_aggregate.aggregates[0].source.arguments()[0]),
            &expected
        );
        assert_eq!(arena.value_type(exposure[0].expr), &expected);
        assert_eq!(
            factory.get(partial.output_columns[0].column_id).value_type,
            expected
        );
        assert_eq!(
            factory
                .get(final_aggregate.output_columns[0].column_id)
                .value_type,
            expected
        );
        assert_eq!(
            crate::functions::aggregate_result_type(partial.aggregates[0].source.binding()),
            crate::functions::aggregate_result_type(final_aggregate.aggregates[0].source.binding())
        );
    }
}

#[test]
fn rewrites_sum_stays_sum() {
    let mut arena = ScalarArena::new();
    let a = scan_opt("a", &[("k", DataType::Int64), ("v", DataType::Int64)]);
    let b = scan_opt("b", &[("k", DataType::Int64)]);
    let join = join_opt(a.clone(), b, Some(eq_typed("k", "k")), &mut arena);

    let sum = sum_spec("v", &mut arena);
    let original = make_agg(
        vec![col_ref_typed("k", DataType::Int64)],
        vec![sum.clone()],
        vec![],
        &mut arena,
    );
    let push = PushPlan {
        side: super::super::context::Side::Left,
        target_subtree: a,
        partial_groupby: original.group_by.clone(),
        partial_extra_groupby: vec![],
        partial_aggregates: vec![sum],
    };
    let mut factory = ColumnRefFactory::new();
    let out = rewrite(
        &original,
        &join,
        push,
        &mut factory,
        &mut arena,
        sql_catalog![Value, Aggregate],
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect("aggregate pushdown rewrite");
    let (_, top_plan) = unwrap_exposure_project(out);
    let Operator::LogicalAggregate(top) = &top_plan.op else {
        panic!("expected final Aggregate");
    };
    assert_eq!(top.aggregates[0].name, "sum");
    // The final SUM arg must be a ColumnRef into partial output.
    let final_arg = materialize(
        &arena,
        top.aggregates[0].source.arguments()[0],
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    match &final_arg.kind {
        ExprKind::ColumnRef { column, .. } => {
            assert_eq!(column, "sum(v)");
        }
        _ => panic!("final SUM arg must be a ColumnRef"),
    }
}

#[test]
fn rewriter_exposure_project_preserves_group_and_original_aggregate_names() {
    let mut arena = ScalarArena::new();
    let a = scan_opt("a", &[("k", DataType::Int64), ("v", DataType::Int64)]);
    let b = scan_opt("b", &[("k", DataType::Int64)]);
    let join = join_opt(a.clone(), b, Some(eq_typed("k", "k")), &mut arena);

    let sum = sum_spec("v", &mut arena);
    let original = make_agg(
        vec![col_ref_typed("k", DataType::Int64)],
        vec![sum.clone()],
        vec![
            OutputColumn {
                column_id: ColumnId::UNSET,
                name: "k".into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

                is_internal: false,
            },
            OutputColumn {
                column_id: ColumnId::UNSET,
                name: "total".into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

                is_internal: false,
            },
        ],
        &mut arena,
    );
    let push = PushPlan {
        side: super::super::context::Side::Left,
        target_subtree: a,
        partial_groupby: original.group_by.clone(),
        partial_extra_groupby: vec![],
        partial_aggregates: vec![sum],
    };
    let mut factory = ColumnRefFactory::new();
    let out = rewrite(
        &original,
        &join,
        push,
        &mut factory,
        &mut arena,
        sql_catalog![Value, Aggregate],
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect("aggregate pushdown rewrite");
    let (items, top_plan) = unwrap_exposure_project(out);
    let Operator::LogicalAggregate(top) = &top_plan.op else {
        panic!("expected final Aggregate");
    };
    assert_eq!(top.output_columns.len(), 2);
    assert_eq!(top.output_columns[0].name, "k");
    // The final SUM of partial SUM produces "sum(sum(v))"
    assert_eq!(top.output_columns[1].name, "sum(sum(v))");
    assert!(items.iter().any(|item| item.output_name == "k"));
    assert!(items.iter().any(|item| item.output_name == "sum(v)"));
}

#[test]
fn rewrite_keeps_partial_source_columns_visible_in_partial_aggregate() {
    // This test replaces the original "required_column_tagging" test.
    // Since TagRequiredColumns still operates on LogicalPlanNode (not yet
    // migrated), we verify the structural invariant directly: the partial
    // aggregate's input must be the chosen scan, which carries both the
    // group-by key column and the aggregate input column.
    let mut factory = ColumnRefFactory::new();
    let mut arena = ScalarArena::new();
    let c_key = factory.create(
        Some("t1".into()),
        "c_key".into(),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    );
    let c_bigint = factory.create(
        Some("t1".into()),
        "c_bigint".into(),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let c_int = factory.create(
        Some("t2".into()),
        "c_int".into(),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true),
    );

    let left = scan_opt_with_alias(
        "t1",
        Some("t1"),
        &[
            ("c_key", c_key, DataType::Int32),
            ("c_bigint", c_bigint, DataType::Int64),
        ],
    );
    let right = scan_opt_with_alias("t2", Some("t2"), &[("c_int", c_int, DataType::Int32)]);

    let qualified_col =
        |qualifier: &str, name: &str, id: ColumnId, ty: DataType| crate::analysis::TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: id,
                qualifier: Some(qualifier.into()),
                column: name.into(),
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(ty, true),
        };

    let join_cond = crate::common::binary_operator::test_operator(
        BinOp::Eq,
        qualified_col("t1", "c_bigint", c_bigint, DataType::Int64),
        qualified_col("t2", "c_int", c_int, DataType::Int32),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let join = join_opt(left.clone(), right, Some(join_cond), &mut arena);

    let sum_arg = intern_typed(
        &mut arena,
        &qualified_col("t1", "c_key", c_key, DataType::Int32),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let sum = ScalarAggregateSpec {
        output_column_id: c_key,
        name: "sum".into(),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![sum_arg],
            vec![],
            crate::functions::test_resolved_aggregate("sum", &[DataType::Int32], false),
        ),
    };
    let gb_id = intern_typed(
        &mut arena,
        &qualified_col("t1", "c_bigint", c_bigint, DataType::Int64),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let original_group_by = vec![gb_id];
    let original_output_columns = vec![
        OutputColumn {
            column_id: c_bigint,
            name: "c_bigint".into(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

            is_internal: false,
        },
        OutputColumn {
            column_id: c_key,
            name: "sum(t1.c_key)".into(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

            is_internal: false,
        },
    ];
    let original_output_layout = AggregateOutputLayout::new(
        original_output_columns
            .iter()
            .take(original_group_by.len())
            .cloned()
            .collect(),
        original_output_columns
            .iter()
            .skip(original_group_by.len())
            .cloned()
            .collect(),
    );
    let original = LogicalAggregateOp::staged(
        AggStage::Single,
        original_group_by,
        vec![sum.clone()],
        original_output_layout,
        original_output_columns,
        vec![None],
        false,
    );
    let push = PushPlan {
        side: super::super::context::Side::Left,
        target_subtree: left.clone(),
        partial_groupby: original.group_by.clone(),
        partial_extra_groupby: vec![],
        partial_aggregates: vec![sum],
    };

    let rewritten = rewrite(
        &original,
        &join,
        push,
        &mut factory,
        &mut arena,
        sql_catalog![Value, Aggregate],
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect("aggregate pushdown rewrite");

    // Verify structure: Project → Aggregate → Join → [partial_Aggregate → Scan, Scan]
    let Operator::LogicalProject(_) = &rewritten.op else {
        panic!("expected exposure project");
    };
    let top_plan = rewritten.children.first().expect("project child");
    let Operator::LogicalAggregate(_) = &top_plan.op else {
        panic!("expected final aggregate");
    };
    let join_plan = top_plan.children.first().expect("final agg child");
    let Operator::LogicalJoin(_) = &join_plan.op else {
        panic!("expected rewritten join");
    };
    let partial_plan = join_plan.children.first().expect("join left child");
    let Operator::LogicalAggregate(partial_agg) = &partial_plan.op else {
        panic!("expected partial aggregate on left");
    };
    // Partial aggregate's input is the left scan.
    let scan_plan = partial_plan.children.first().expect("partial agg child");
    let Operator::LogicalScan(scan_op) = &scan_plan.op else {
        panic!("expected scan under partial aggregate");
    };
    // The scan must expose c_key and c_bigint.
    assert!(scan_op.columns.iter().any(|c| c.column_id == c_key));
    assert!(scan_op.columns.iter().any(|c| c.column_id == c_bigint));
    // The partial agg group_by must include c_bigint.
    assert!(!partial_agg.group_by.is_empty());
}

#[test]
fn rewrite_interns_extra_join_key_into_partial_groupby_output() {
    let mut factory = ColumnRefFactory::new();
    let mut arena = ScalarArena::new();
    let call_center = factory.create(
        Some("cs".into()),
        "cs_call_center_sk".into(),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let sold_date = factory.create(
        Some("cs".into()),
        "cs_sold_date_sk".into(),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let sales_price = factory.create(
        Some("cs".into()),
        "cs_sales_price".into(),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let date_sk = factory.create(
        Some("d".into()),
        "d_date_sk".into(),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );

    let qualified_col =
        |qualifier: &str, name: &str, id: ColumnId, ty: DataType| crate::analysis::TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: id,
                qualifier: Some(qualifier.into()),
                column: name.into(),
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(ty, true),
        };

    let left = scan_opt_with_alias(
        "catalog_sales",
        Some("cs"),
        &[
            ("cs_call_center_sk", call_center, DataType::Int64),
            ("cs_sold_date_sk", sold_date, DataType::Int64),
            ("cs_sales_price", sales_price, DataType::Int64),
        ],
    );
    let right = scan_opt_with_alias(
        "date_dim",
        Some("d"),
        &[("d_date_sk", date_sk, DataType::Int64)],
    );
    let join_cond = crate::common::binary_operator::test_operator(
        BinOp::Eq,
        qualified_col("cs", "cs_sold_date_sk", sold_date, DataType::Int64),
        qualified_col("d", "d_date_sk", date_sk, DataType::Int64),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let join = join_opt(left.clone(), right, Some(join_cond), &mut arena);

    let sum_arg = intern_typed(
        &mut arena,
        &qualified_col("cs", "cs_sales_price", sales_price, DataType::Int64),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let sum = ScalarAggregateSpec {
        output_column_id: sales_price,
        name: "sum".into(),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![sum_arg],
            vec![],
            crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
        ),
    };
    let gb_id = intern_typed(
        &mut arena,
        &qualified_col("cs", "cs_call_center_sk", call_center, DataType::Int64),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let original_group_by = vec![gb_id];
    let original_output_columns = vec![
        OutputColumn {
            column_id: call_center,
            name: "cs_call_center_sk".into(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

            is_internal: false,
        },
        OutputColumn {
            column_id: sales_price,
            name: "sum(cs.cs_sales_price)".into(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

            is_internal: false,
        },
    ];
    let original_output_layout = AggregateOutputLayout::new(
        original_output_columns
            .iter()
            .take(original_group_by.len())
            .cloned()
            .collect(),
        original_output_columns
            .iter()
            .skip(original_group_by.len())
            .cloned()
            .collect(),
    );
    let original = LogicalAggregateOp::staged(
        AggStage::Single,
        original_group_by,
        vec![sum.clone()],
        original_output_layout,
        original_output_columns,
        vec![None],
        false,
    );
    let sold_date_id = intern_typed(
        &mut arena,
        &qualified_col("cs", "cs_sold_date_sk", sold_date, DataType::Int64),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let push = PushPlan {
        side: super::super::context::Side::Left,
        target_subtree: left,
        partial_groupby: original.group_by.clone(),
        partial_extra_groupby: vec![sold_date_id],
        partial_aggregates: vec![sum],
    };

    let rewritten = rewrite(
        &original,
        &join,
        push,
        &mut factory,
        &mut arena,
        sql_catalog![Value, Aggregate],
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect("aggregate pushdown rewrite");
    let (_, top_plan) = unwrap_exposure_project(rewritten);
    let join_plan = top_plan.children.first().expect("final agg child");
    let partial_plan = join_plan.children.first().expect("join left child");
    let Operator::LogicalAggregate(partial_agg) = &partial_plan.op else {
        panic!("expected partial aggregate on left");
    };

    let partial_group_ids = partial_agg
        .group_by
        .iter()
        .map(|id| {
            match materialize(&arena, *id, crate::optimizer::test_optimizer_control())
                .unwrap()
                .kind
            {
                ExprKind::ColumnRef { column_id, .. } => column_id,
                other => panic!("expected ColumnRef partial group-by, got {:?}", other),
            }
        })
        .collect::<Vec<_>>();
    assert_eq!(partial_group_ids, vec![call_center, sold_date]);
    assert_eq!(partial_agg.output_columns[0].column_id, call_center);
    assert_eq!(partial_agg.output_columns[1].column_id, sold_date);
}

#[test]
fn rewrite_exposes_original_count_display_after_final_sum_merge() {
    let mut factory = ColumnRefFactory::new();
    let mut arena = ScalarArena::new();
    let c_key = factory.create(
        Some("t1".into()),
        "c_key".into(),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    );
    let c_bigint = factory.create(
        Some("t1".into()),
        "c_bigint".into(),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let c_int = factory.create(
        Some("t2".into()),
        "c_int".into(),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true),
    );

    let qualified_col =
        |qualifier: &str, name: &str, id: ColumnId, ty: DataType| crate::analysis::TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: id,
                qualifier: Some(qualifier.into()),
                column: name.into(),
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(ty, true),
        };

    let left = scan_opt_with_alias(
        "t1",
        Some("t1"),
        &[
            ("c_key", c_key, DataType::Int32),
            ("c_bigint", c_bigint, DataType::Int64),
        ],
    );
    let right = scan_opt_with_alias("t2", Some("t2"), &[("c_int", c_int, DataType::Int32)]);
    let join_cond = crate::common::binary_operator::test_operator(
        BinOp::Eq,
        qualified_col("t1", "c_bigint", c_bigint, DataType::Int64),
        qualified_col("t2", "c_int", c_int, DataType::Int32),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let join = join_opt(left.clone(), right, Some(join_cond), &mut arena);

    let count_arg = intern_typed(
        &mut arena,
        &qualified_col("t1", "c_key", c_key, DataType::Int32),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let count_spec = ScalarAggregateSpec {
        output_column_id: ColumnId::new_for_test(9003),
        name: "count".into(),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![count_arg],
            vec![],
            crate::functions::test_resolved_aggregate("count", &[DataType::Int32], false),
        ),
    };
    let expected_count_display = agg_spec_display_name(&count_spec, &arena);

    let gb_id = intern_typed(
        &mut arena,
        &qualified_col("t1", "c_bigint", c_bigint, DataType::Int64),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let original_group_by = vec![gb_id];
    let original_output_layout = AggregateOutputLayout::new(
        vec![OutputColumn {
            column_id: c_bigint,
            name: "c_bigint".into(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

            is_internal: false,
        }],
        vec![OutputColumn {
            column_id: count_spec.output_column_id,
            name: expected_count_display.clone(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

            is_internal: false,
        }],
    );
    let original = LogicalAggregateOp::staged(
        AggStage::Single,
        original_group_by,
        vec![count_spec.clone()],
        original_output_layout,
        vec![],
        vec![None],
        false,
    );
    let push = PushPlan {
        side: super::super::context::Side::Left,
        target_subtree: left,
        partial_groupby: original.group_by.clone(),
        partial_extra_groupby: vec![],
        partial_aggregates: vec![count_spec],
    };

    let rewritten = rewrite(
        &original,
        &join,
        push,
        &mut factory,
        &mut arena,
        sql_catalog![Value, Aggregate],
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect("aggregate pushdown rewrite");
    let (items, top_plan) = unwrap_exposure_project(rewritten);
    let Operator::LogicalAggregate(top) = &top_plan.op else {
        panic!("expected final Aggregate");
    };
    assert_eq!(top.aggregates[0].name, "sum");
    // Exposure project must use the original count display name.
    assert!(
        items
            .iter()
            .any(|item| item.output_name == expected_count_display)
    );
}

#[test]
fn actual_pushdown_retains_partial_origin_and_authors_only_new_final_update() {
    let control = crate::compiler::SqlCompileControl::unbounded();
    for authored in [false, true] {
        let mut arena = ScalarArena::new();
        let a = scan_opt("a", &[("k", DataType::Int64), ("v", DataType::Int64)]);
        let b = scan_opt("b", &[("k", DataType::Int64)]);
        let join = join_opt(a.clone(), b, Some(eq_typed("k", "k")), &mut arena);
        let input = count_spec("v", &mut arena);
        // Use the actual installed binding rather than the fixture declaration.
        let binding = crate::optimizer::scalar::resolve_aggregate_binding(
            sql_catalog![Value, Aggregate],
            &arena,
            "count",
            input.source.arguments(),
            &[],
            false,
            novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
            &control,
        )
        .unwrap();
        let original_binding = binding.clone();
        let original_argument = input.source.arguments()[0];
        let source = if authored {
            crate::binding::AggregateArgumentSource::logical_update(
                vec![original_argument],
                vec![],
                binding,
            )
        } else {
            crate::binding::AggregateArgumentSource::uncertified(
                vec![original_argument],
                vec![],
                binding,
            )
        };
        let count = ScalarAggregateSpec { source, ..input };
        let original = make_agg(
            vec![col_ref_typed("k", DataType::Int64)],
            vec![count.clone()],
            vec![],
            &mut arena,
        );
        let push = PushPlan {
            side: super::super::context::Side::Left,
            target_subtree: a,
            partial_groupby: original.group_by.clone(),
            partial_extra_groupby: vec![],
            partial_aggregates: vec![count],
        };
        let mut factory = ColumnRefFactory::new();
        let out = rewrite(
            &original,
            &join,
            push,
            &mut factory,
            &mut arena,
            sql_catalog![Value, Aggregate],
            &control,
        )
        .expect("actual aggregate pushdown");
        let (_, top_plan) = unwrap_exposure_project(out);
        let Operator::LogicalAggregate(top) = &top_plan.op else {
            panic!("expected final aggregate");
        };
        let final_call = &top.aggregates[0];
        assert_eq!(final_call.name, "sum");
        assert!(final_call.source.logical_parts().is_some());
        assert_ne!(
            final_call.source.binding().function_id,
            original_binding.function_id
        );
        assert_eq!(
            final_call.source.binding().decimal_overflow_policy(),
            novarocks_scalar_types::DecimalOverflowPolicy::ReportError
        );
        let join_plan = top_plan.children.first().expect("final join child");
        let partial_plan = join_plan.children.first().expect("partial child");
        let Operator::LogicalAggregate(partial) = &partial_plan.op else {
            panic!("expected retained partial aggregate");
        };
        let partial_call = &partial.aggregates[0];
        assert_eq!(partial_call.name, "count");
        assert_eq!(partial_call.source.arguments(), &[original_argument]);
        assert_eq!(partial_call.source.logical_parts().is_some(), authored);
        assert!(std::ptr::eq(
            partial_call.source.binding().resolved(),
            original_binding.resolved()
        ));
        assert_eq!(
            partial_call.source.binding().decimal_overflow_policy(),
            novarocks_scalar_types::DecimalOverflowPolicy::ReportError
        );
        // The final call reads the new selected partial result, not the original input.
        assert_ne!(
            final_call.source.arguments(),
            partial_call.source.arguments()
        );
        let ExprKind::ColumnRef { column_id, .. } = materialize(
            &arena,
            final_call.source.arguments()[0],
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap()
        .kind
        else {
            panic!("expected actual partial result reference");
        };
        assert_eq!(column_id, partial_call.output_column_id);
    }
}

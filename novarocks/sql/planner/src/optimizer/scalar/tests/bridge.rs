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

use super::super::*;
use crate::analysis::{
    BinOp, ExprKind, LambdaParam, LiteralValue, ProjectItem, SortItem, TypedExpr, WindowBound,
    WindowFrame, WindowFrameType,
};
use crate::column_id::ColumnId;
use crate::planner::optimizer_bridge::scalar::{
    intern_project_item, intern_typed, materialize, materialize_project_item,
};
use arrow::datatypes::DataType;

fn col(id: u32, ty: DataType) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(id),
            qualifier: None,
            column: format!("col{id}"),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(ty, false),
    }
}

fn lit_int(v: i64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(v)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

fn lit_int_as(v: i64, ty: DataType) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(v)),
        value_type: novarocks_scalar_types::FunctionValueType::new(ty, false),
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

fn typed(kind: ExprKind, data_type: DataType, nullable: bool) -> TypedExpr {
    TypedExpr {
        kind,
        value_type: novarocks_scalar_types::FunctionValueType::new(data_type, nullable),
    }
}

fn lit_bool(v: bool) -> TypedExpr {
    typed(
        ExprKind::Literal(LiteralValue::Bool(v)),
        DataType::Boolean,
        false,
    )
}

fn lit_string(v: &str) -> TypedExpr {
    typed(
        ExprKind::Literal(LiteralValue::String(v.to_string())),
        DataType::Utf8,
        false,
    )
}

fn sort(expr: TypedExpr, asc: bool, nulls_first: bool) -> SortItem {
    SortItem {
        expr,
        asc,
        nulls_first,
    }
}

#[test]
fn intern_typed_dedups_independent_identical_exprs() {
    let mut a = ScalarArena::new();
    // Independently constructed but structurally identical TypedExpr trees
    // must intern to the same ScalarId.
    let id1 = intern_typed(
        &mut a,
        &eq(col(1, DataType::Int64), lit_int(5)),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let id2 = intern_typed(
        &mut a,
        &eq(col(1, DataType::Int64), lit_int(5)),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    assert_eq!(
        id1, id2,
        "structurally-identical TypedExprs must intern to one ScalarId"
    );

    let id3 = intern_typed(
        &mut a,
        &eq(col(1, DataType::Int64), lit_int(6)),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    assert_ne!(id1, id3);
}

#[test]
fn intern_typed_separates_literals_by_type_metadata() {
    let mut a = ScalarArena::new();
    let int8 = intern_typed(
        &mut a,
        &lit_int_as(1, DataType::Int8),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let int64 = intern_typed(
        &mut a,
        &lit_int_as(1, DataType::Int64),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();

    assert_ne!(
        int8, int64,
        "same literal value with different types must not share one ScalarId"
    );
    assert_eq!(a.data_type(int8), &DataType::Int8);
    assert_eq!(a.data_type(int64), &DataType::Int64);
}

#[test]
#[should_panic(expected = "ColumnId::UNSET cannot be interned")]
fn intern_typed_rejects_unset_column_ref() {
    let mut a = ScalarArena::new();
    let expr = TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId::UNSET,
            qualifier: Some("q".into()),
            column: "name_a".into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    };

    intern_typed(&mut a, &expr, crate::optimizer::test_optimizer_control()).unwrap();
}

#[test]
fn materialize_preserves_column_ref_display_metadata() {
    let mut a = ScalarArena::new();
    let expr = TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(7),
            qualifier: Some("t".into()),
            column: "k".into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    };

    let id = intern_typed(&mut a, &expr, crate::optimizer::test_optimizer_control()).unwrap();
    let back = materialize(&a, id, crate::optimizer::test_optimizer_control()).unwrap();

    let ExprKind::ColumnRef {
        column_id,
        qualifier,
        column,
    } = back.kind
    else {
        panic!("expected materialized ColumnRef");
    };
    assert_eq!(column_id, ColumnId(7));
    assert_eq!(qualifier.as_deref(), Some("t"));
    assert_eq!(column, "k");
}

#[test]
fn project_item_materialize_uses_item_display_before_output_alias() {
    let mut a = ScalarArena::new();
    let item = ProjectItem {
        expr: TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: ColumnId(7),
                qualifier: None,
                column: "id".into(),
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        },
        output_name: "alias_id".into(),
        output_column_id: ColumnId(7),
    };

    let scalar_item =
        intern_project_item(&mut a, &item, crate::optimizer::test_optimizer_control()).unwrap();

    let general = materialize(
        &a,
        scalar_item.expr,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let ExprKind::ColumnRef { column, .. } = general.kind else {
        panic!("expected materialized ColumnRef");
    };
    assert_eq!(column, "alias_id");

    let projected =
        materialize_project_item(&a, &scalar_item, crate::optimizer::test_optimizer_control())
            .unwrap();
    let ExprKind::ColumnRef { column, .. } = projected.expr.kind else {
        panic!("expected materialized project ColumnRef");
    };
    assert_eq!(column, "id");
    assert_eq!(projected.output_name, "alias_id");
}

#[test]
fn project_output_does_not_drop_existing_source_qualifier_for_same_name() {
    let mut a = ScalarArena::new();
    let item = ProjectItem {
        expr: TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: ColumnId(7),
                qualifier: Some("a".into()),
                column: "k".into(),
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        },
        output_name: "k".into(),
        output_column_id: ColumnId(7),
    };

    let scalar_item =
        intern_project_item(&mut a, &item, crate::optimizer::test_optimizer_control()).unwrap();
    let general = materialize(
        &a,
        scalar_item.expr,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let ExprKind::ColumnRef {
        qualifier, column, ..
    } = general.kind
    else {
        panic!("expected materialized ColumnRef");
    };
    assert_eq!(qualifier.as_deref(), Some("a"));
    assert_eq!(column, "k");
}

#[test]
fn project_output_real_alias_replaces_existing_source_display_for_same_id() {
    let mut a = ScalarArena::new();
    let item = ProjectItem {
        expr: TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: ColumnId(7),
                qualifier: Some("a".into()),
                column: "v".into(),
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        },
        output_name: "av".into(),
        output_column_id: ColumnId(7),
    };

    let scalar_item =
        intern_project_item(&mut a, &item, crate::optimizer::test_optimizer_control()).unwrap();
    let general = materialize(
        &a,
        scalar_item.expr,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let ExprKind::ColumnRef {
        qualifier, column, ..
    } = general.kind
    else {
        panic!("expected materialized ColumnRef");
    };
    assert_eq!(qualifier, None);
    assert_eq!(column, "av");
}

#[test]
fn project_output_source_display_name_does_not_replace_existing_source_display_for_same_id() {
    let mut a = ScalarArena::new();
    let item = ProjectItem {
        expr: TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: ColumnId(7),
                qualifier: Some("a".into()),
                column: "k".into(),
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        },
        output_name: "a.k".into(),
        output_column_id: ColumnId(7),
    };

    let scalar_item =
        intern_project_item(&mut a, &item, crate::optimizer::test_optimizer_control()).unwrap();
    let general = materialize(
        &a,
        scalar_item.expr,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let ExprKind::ColumnRef {
        qualifier, column, ..
    } = general.kind
    else {
        panic!("expected materialized ColumnRef");
    };
    assert_eq!(qualifier.as_deref(), Some("a"));
    assert_eq!(column, "k");

    let projected =
        materialize_project_item(&a, &scalar_item, crate::optimizer::test_optimizer_control())
            .unwrap();
    assert_eq!(projected.output_name, "a.k");
}

#[test]
fn intern_distinguishes_nullable_metadata() {
    let mut a = ScalarArena::new();
    let not_nullable = a.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Int(1))),
        FunctionValueType::new(DataType::Int64, false),
    );
    let nullable = a.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Int(1))),
        FunctionValueType::new(DataType::Int64, true),
    );

    assert_ne!(
        not_nullable, nullable,
        "same node and type with different nullability must not share one ScalarId"
    );
    assert!(!a.nullable(not_nullable));
    assert!(a.nullable(nullable));
}

#[test]
fn full_result_domain_distinguishes_same_carrier_and_round_trips() {
    use novarocks_scalar_types::ValueLogicalType;

    let mut arena = ScalarArena::new();
    let mut ids = Vec::new();
    for logical in [
        ValueLogicalType::Physical,
        ValueLogicalType::LargeInt,
        ValueLogicalType::Uuid,
    ] {
        let value_type =
            FunctionValueType::try_with_logical_type(DataType::FixedSizeBinary(16), true, logical)
                .unwrap();
        let mut source = col(700, value_type.data_type().clone());
        source.value_type = value_type.clone();
        let id = intern_typed(
            &mut arena,
            &source,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        assert_eq!(arena.value_type(id), &value_type);
        assert_eq!(
            materialize(&arena, id, crate::optimizer::test_optimizer_control())
                .unwrap()
                .value_type,
            value_type
        );
        assert_eq!(
            intern_typed(
                &mut arena,
                &source,
                crate::optimizer::test_optimizer_control()
            )
            .unwrap(),
            id
        );
        assert!(!ids.contains(&id));
        ids.push(id);
    }
}

#[test]
fn nested_connector_field_identity_is_retained_in_key_and_bridge() {
    use arrow::datatypes::Field;
    use std::sync::Arc;

    #[allow(deprecated)]
    let nested = |dictionary_id, ordered, nullable, annotation: &str| {
        FunctionValueType::new(
            DataType::Struct(
                vec![Arc::new(
                    Field::new_dict(
                        "connector_dictionary",
                        DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                        nullable,
                        dictionary_id,
                        ordered,
                    )
                    .with_metadata(
                        std::collections::HashMap::<String, String>::from([(
                            "provider.field-id".into(),
                            annotation.into(),
                        )]),
                    ),
                )]
                .into(),
            ),
            false,
        )
    };
    let mut arena = ScalarArena::new();
    let mut ids = Vec::new();
    let original = nested(7, false, true, "1");
    for same_value in [
        nested(8, false, true, "1"),
        nested(7, true, true, "1"),
        nested(7, false, true, "2"),
    ] {
        assert_eq!(original, same_value);
    }
    for value_type in [
        original,
        nested(7, false, false, "1"),
        FunctionValueType::new(
            DataType::Struct(
                vec![Arc::new(Field::new("different_name", DataType::Utf8, true))].into(),
            ),
            false,
        ),
    ] {
        let mut source = col(701, value_type.data_type().clone());
        source.value_type = value_type.clone();
        let id = intern_typed(
            &mut arena,
            &source,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        assert_eq!(
            materialize(&arena, id, crate::optimizer::test_optimizer_control())
                .unwrap()
                .value_type,
            value_type
        );
        assert_eq!(
            intern_typed(
                &mut arena,
                &source,
                crate::optimizer::test_optimizer_control()
            )
            .unwrap(),
            id
        );
        assert!(!ids.contains(&id));
        ids.push(id);
    }
}

#[test]
fn function_arguments_borrow_complete_value_and_lambda_domains() {
    use novarocks_functions::FunctionArgument;
    use novarocks_scalar_types::ValueLogicalType;

    let parameter = FunctionValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        false,
        ValueLogicalType::Uuid,
    )
    .unwrap();
    let result = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let mut arena = ScalarArena::new();
    let body = arena.intern(ScalarNode::ColumnRef(ColumnId(702)), result.clone());
    let lambda = arena.intern(
        ScalarNode::LambdaFunction {
            params: vec![LambdaParam {
                name: "uuid".into(),
                slot_id: 17,
                value_type: parameter.clone(),
            }],
            body,
        },
        result.clone(),
    );
    let FunctionArgument::Value {
        value_type,
        constant,
    } = function_argument(
        &arena,
        body,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap()
    else {
        panic!("ordinary argument must remain a value");
    };
    assert_eq!(value_type, result);
    assert!(constant.is_none());
    let FunctionArgument::Lambda {
        parameter_types,
        result_type,
    } = function_argument(
        &arena,
        lambda,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap()
    else {
        panic!("lambda argument must retain its signature");
    };
    assert_eq!(parameter_types.as_ref(), &[parameter]);
    assert_eq!(result_type, result);
    let materialized =
        materialize(&arena, lambda, crate::optimizer::test_optimizer_control()).unwrap();
    let ExprKind::LambdaFunction { params, body } = materialized.kind else {
        panic!("materialized lambda must retain its shape");
    };
    assert_eq!(params[0].value_type, parameter_types[0]);
    assert_eq!(body.value_type, result_type);
}

#[test]
fn materialize_round_trips_core_variants() {
    let mut a = ScalarArena::new();
    let original = eq(col(1, DataType::Int64), lit_int(5));
    let id = intern_typed(
        &mut a,
        &original,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let back = materialize(&a, id, crate::optimizer::test_optimizer_control()).unwrap();
    assert_eq!(
        format!("{:?}", back),
        format!("{:?}", original),
        "intern_typed then materialize must reproduce the expression"
    );
}

#[test]
fn all_variants_round_trip_and_dedup() {
    let mut a = ScalarArena::new();
    let lambda_param = LambdaParam {
        name: "x".to_string(),
        slot_id: 10,
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    };
    let lambda_param_ref = typed(
        ExprKind::LambdaParamRef {
            name: "x".to_string(),
            slot_id: 10,
        },
        DataType::Int64,
        false,
    );
    let lambda_function = typed(
        ExprKind::LambdaFunction {
            params: vec![lambda_param],
            body: novarocks_sql_parser::ast::AstBox::new(
                crate::common::binary_operator::test_operator(
                    BinOp::Add,
                    lambda_param_ref.clone(),
                    lit_int(1),
                    novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
                ),
            ),
        },
        DataType::Int64,
        false,
    );
    let lambda = typed(
        ExprKind::Lambda {
            params: vec!["y".to_string()],
            body: novarocks_sql_parser::ast::AstBox::new(
                crate::common::binary_operator::test_predicate(
                    novarocks_scalar_types::OperatorFunction::BooleanNot,
                    vec![typed(
                        ExprKind::LambdaParamRef {
                            name: "y".to_string(),
                            slot_id: 11,
                        },
                        DataType::Boolean,
                        false,
                    )],
                ),
            ),
        },
        DataType::Int64,
        false,
    );

    let function_args = vec![
        typed(
            ExprKind::Cast {
                cast_mode: None,
                expr: novarocks_sql_parser::ast::AstBox::new(col(1, DataType::Int64)),
                target: DataType::Utf8,
                decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            },
            DataType::Utf8,
            true,
        ),
        typed(
            ExprKind::IsNull {
                expr: novarocks_sql_parser::ast::AstBox::new(col(2, DataType::Utf8)),
                negated: true,
            },
            DataType::Boolean,
            false,
        ),
        crate::common::binary_operator::test_predicate(
            novarocks_scalar_types::OperatorFunction::BooleanNot,
            vec![crate::common::binary_operator::test_predicate(
                novarocks_scalar_types::OperatorFunction::InList,
                vec![col(3, DataType::Int64), lit_int(7), lit_int(8)],
            )],
        ),
        typed(
            ExprKind::Case {
                ieee_float_equality: false,
                operand: Some(novarocks_sql_parser::ast::AstBox::new(col(
                    4,
                    DataType::Int64,
                ))),
                when_then: (vec![
                    (lit_int(1), lit_string("one")),
                    (lit_int(2), lit_string("two")),
                ])
                .into(),
                else_expr: Some(novarocks_sql_parser::ast::AstBox::new(lit_string("other"))),
            },
            DataType::Utf8,
            true,
        ),
        typed(
            ExprKind::AggregateCall {
                occurrence: crate::analysis::AggregateOccurrence::new(),
                filter: None,
                name: "sum".to_string(),
                args: (vec![col(5, DataType::Int64)]).into(),
                distinct: true,
                order_by: (vec![sort(col(6, DataType::Int64), false, true)]).into(),
                resolved: crate::functions::test_resolved_aggregate(
                    "sum",
                    &[DataType::Int64],
                    true,
                ),
            },
            DataType::Int64,
            true,
        ),
        typed(
            ExprKind::Nested(novarocks_sql_parser::ast::AstBox::new(
                crate::common::binary_operator::test_predicate(
                    novarocks_scalar_types::OperatorFunction::BooleanNot,
                    vec![lit_bool(false)],
                ),
            )),
            DataType::Boolean,
            false,
        ),
        crate::common::binary_operator::test_inclusive_range(
            col(7, DataType::Int64),
            lit_int(3),
            lit_int(9),
        ),
        crate::common::binary_operator::test_predicate(
            novarocks_scalar_types::OperatorFunction::BooleanNot,
            vec![crate::common::binary_operator::test_predicate(
                novarocks_scalar_types::OperatorFunction::Like,
                vec![col(8, DataType::Utf8), lit_string("ab%")],
            )],
        ),
        crate::common::binary_operator::test_predicate(
            novarocks_scalar_types::OperatorFunction::BooleanNot,
            vec![crate::common::binary_operator::test_predicate(
                novarocks_scalar_types::OperatorFunction::Identical,
                vec![lit_bool(true), lit_bool(true)],
            )],
        ),
        lambda_function,
        lambda,
        lambda_param_ref,
        typed(
            ExprKind::WindowCall {
                key_sources: Default::default(),
                name: "first_value".to_string(),
                args: (vec![col(9, DataType::Int64)]).into(),
                distinct: false,
                binding: crate::analysis::test_window_binding(
                    "first_value",
                    &[col(9, DataType::Int64)],
                    DataType::Int64,
                    true,
                ),
                function_order_by: (vec![]).into(),
                aggregate_binding: None,
                partition_by: (vec![col(10, DataType::Utf8)]).into(),
                order_by: (vec![sort(col(11, DataType::Int64), true, false)]).into(),
                window_frame: Some(
                    WindowFrame {
                        source: None,
                        frame_type: WindowFrameType::Rows,
                        exclusion: novarocks_scalar_types::WindowFrameExclusion::NoOthers,
                        start: WindowBound::Preceding(
                            novarocks_scalar_types::WindowFrameOffset::Count(
                                novarocks_sql_parser::ast::AstBox::new(lit_int(1)),
                            ),
                        ),
                        end: WindowBound::CurrentRow,
                    }
                    .into(),
                ),
                ignore_nulls: true,
            },
            DataType::Int64,
            true,
        ),
    ];
    let e = typed(
        ExprKind::FunctionCall {
            binding: crate::analysis::test_function_binding(
                "combo",
                &function_args,
                DataType::Utf8,
                true,
                crate::functions::FunctionVolatility::Immutable,
            ),
            name: "combo".to_string(),
            args: (function_args).into(),
            distinct: true,
            volatility: crate::functions::FunctionVolatility::Immutable,
        },
        DataType::Utf8,
        true,
    );
    let id1 = intern_typed(&mut a, &e, crate::optimizer::test_optimizer_control()).unwrap();
    let back = materialize(&a, id1, crate::optimizer::test_optimizer_control()).unwrap();
    assert_eq!(
        format!("{back:?}"),
        format!("{e:?}"),
        "complex expr must round-trip"
    );
    let id2 = intern_typed(&mut a, &e, crate::optimizer::test_optimizer_control()).unwrap();
    assert_eq!(id1, id2, "complex expr must dedup to one id");
}

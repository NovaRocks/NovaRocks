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

//! Render names directly from typed analyzer nodes and their stored literals.

use arrow::datatypes::DataType;

use super::{
    agg_call_display_name_from_parts as observed_aggregate,
    typed_expr_display_name as observed_display,
};

fn typed_expr_display_name(expr: &TypedExpr) -> String {
    observed_display(expr, &crate::compiler::SqlCompileControl::unbounded()).unwrap()
}
fn agg_call_display_name_from_parts(
    name: &str,
    args: &[TypedExpr],
    distinct: bool,
    order_by: &[crate::analysis::SortItem],
) -> String {
    observed_aggregate(
        name,
        args,
        distinct,
        order_by,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
}
use crate::analysis::{BinOp, ExprKind, LiteralValue, TypedExpr};

fn col(name: &str) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: crate::column_id::ColumnId::UNSET,
            qualifier: None,
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    }
}

fn string_lit(value: &str) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::String(value.to_string())),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, false),
    }
}

fn int_lit(value: i64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(value)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

fn float_lit(value: f64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Float(value)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Float64, false),
    }
}

#[test]
fn typed_expr_display_name_uses_negation_identity_and_keeps_operand_boundaries() {
    let negate = |operand: TypedExpr| {
        let operator = novarocks_scalar_types::OperatorFunction::Negation;
        let ty = operand.value_type.clone();
        let arguments = [novarocks_functions::FunctionArgument::Value {
            value_type: ty.clone(),
            constant: None,
        }];
        let resolved = test_metadata![Numeric]
            .resolve_bound_trusted_by_id(
                &operator.function_id(),
                novarocks_functions::FunctionKind::Scalar,
                novarocks_functions::FunctionBindingRequest {
                    arguments: &arguments,
                    logical_argument_count: arguments.len(),
                    expected_result_type: None,
                },
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
        TypedExpr {
            kind: ExprKind::FunctionCall {
                name: "fixture_display_name".into(),
                args: vec![operand].into(),
                distinct: false,
                volatility: resolved.semantics.volatility,
                binding: crate::binding::SqlFunctionBinding::from_test(
                    resolved,
                    novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
                ),
            },
            value_type: ty,
        }
    };
    let addition = crate::common::binary_operator::test_operator(
        BinOp::Add,
        col("a"),
        col("b"),
        novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
    );
    for (operand, expected) in [
        (col("x"), "-x"),
        (addition, "-(a + b)"),
        (negate(col("x")), "-(-x)"),
        (int_lit(1), "-(1)"),
        (int_lit(-1), "-(-1)"),
    ] {
        assert_eq!(typed_expr_display_name(&negate(operand)), expected);
    }
}

#[test]
fn typed_expr_display_name_formats_struct_subfield_like_starrocks() {
    let args = vec![col("c13"), string_lit("a")];
    let expr = TypedExpr {
        kind: ExprKind::FunctionCall {
            binding: crate::analysis::test_function_binding(
                "__struct_subfield",
                &args,
                DataType::Int64,
                true,
                crate::functions::FunctionVolatility::Immutable,
            ),
            volatility: sql_catalog![Collection].volatility("__struct_subfield"),
            name: "__struct_subfield".to_string(),
            args: (args).into(),
            distinct: false,
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    };
    assert_eq!(typed_expr_display_name(&expr), "c13.a");
}

#[test]
fn typed_expr_display_name_formats_collection_access_like_starrocks() {
    let args = vec![col("c11"), int_lit(0)];
    let expr = TypedExpr {
        kind: ExprKind::FunctionCall {
            binding: crate::analysis::test_function_binding(
                "__array_element_at",
                &args,
                DataType::Int64,
                true,
                crate::functions::FunctionVolatility::Immutable,
            ),
            volatility: sql_catalog![Collection].volatility("__array_element_at"),
            name: "__array_element_at".to_string(),
            args: (args).into(),
            distinct: false,
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    };
    assert_eq!(typed_expr_display_name(&expr), "c11[0]");
}

#[test]
fn typed_expr_display_name_formats_is_not_null_with_inner_parens() {
    let expr = TypedExpr {
        kind: ExprKind::IsNull {
            expr: novarocks_sql_parser::ast::AstBox::new(
                crate::common::binary_operator::test_operator(
                    BinOp::Add,
                    col("v4"),
                    col("v4"),
                    novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
                ),
            ),
            negated: true,
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    };
    assert_eq!(typed_expr_display_name(&expr), "(v4 + v4) IS NOT NULL");
}

#[test]
fn agg_call_display_name_preserves_struct_field_paths() {
    let args = vec![col("c13"), string_lit("a")];
    let arg = TypedExpr {
        kind: ExprKind::FunctionCall {
            binding: crate::analysis::test_function_binding(
                "__struct_subfield",
                &args,
                DataType::Int64,
                true,
                crate::functions::FunctionVolatility::Immutable,
            ),
            volatility: sql_catalog![Collection].volatility("__struct_subfield"),
            name: "__struct_subfield".to_string(),
            args: (args).into(),
            distinct: false,
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    };
    assert_eq!(
        agg_call_display_name_from_parts(
            "percentile_approx_weighted",
            &[arg, col("c1"), float_lit(0.5)],
            false,
            &[],
        ),
        "percentile_approx_weighted(c13.a, c1, 0.5)"
    );
}

mod constant;

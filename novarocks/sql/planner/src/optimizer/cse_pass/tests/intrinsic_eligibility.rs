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
use novarocks_functions::{
    FunctionArgument, FunctionBindingRequest, FunctionKind, FunctionResultType, FunctionValueType,
};

#[test]
fn selected_own_error_excludes_cse_hoisting_while_caught_parse_is_eligible() {
    let mut arena = ScalarArena::with_test_catalog(sql_catalog![Json, System]);
    let catalog = test_metadata![Json, System];
    for (name, input_type, expected) in [
        ("assert_true", DataType::Boolean, false),
        ("json_parse", DataType::Utf8, false),
        ("__json_try_read_text", DataType::Utf8, true),
    ] {
        let child = arena.intern(
            ScalarNode::ColumnRef(ColumnId(1)),
            novarocks_scalar_types::FunctionValueType::new(input_type.clone(), true),
        );
        let arguments = [FunctionArgument::Value {
            value_type: FunctionValueType::new(input_type, true),
            constant: None,
        }];
        let binding = catalog
            .resolve_bound_trusted(
                name,
                FunctionKind::Scalar,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &arguments,
                    logical_argument_count: 1,
                },
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
        catalog
            .validate_bound(
                &binding,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &arguments,
                    logical_argument_count: 1,
                },
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
        let FunctionResultType::Scalar(output) = binding.selected.result_type.clone() else {
            unreachable!()
        };
        let volatility = binding.semantics.volatility;
        let call = arena.intern(
            ScalarNode::FunctionCall {
                name: name.into(),
                args: vec![child],
                distinct: false,
                binding: crate::binding::SqlFunctionBinding::from_plan(
                    crate::binding::PlanBindingAuthority::Optimizer(
                        crate::optimizer::BindingAuthority(()),
                    ),
                    binding,
                    novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
                ),
                volatility,
            },
            output,
        );
        assert_eq!(eligible(&arena, call), expected, "{name}");
        if name == "assert_true" {
            let condition = arena.intern(
                ScalarNode::Literal(crate::optimizer::scalar::HashableLiteral(
                    crate::analysis::LiteralValue::Bool(false),
                )),
                novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
            );
            let branch = arena.intern(
                ScalarNode::Case {
                    ieee_float_equality: false,
                    operand: None,
                    when_then: vec![(condition, call)],
                    else_expr: Some(child),
                },
                novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),
            );
            assert!(!eligible(&arena, branch));
        }
    }
}
#[test]
fn selected_decimal_arithmetic_cannot_be_hoisted_as_an_error_free_expression() {
    use crate::analysis::BinOp;

    let mut arena = ScalarArena::new();
    for (carrier, total) in [
        (DataType::Decimal128(38, 0), false),
        (DataType::Float64, true),
    ] {
        let child = arena.intern(
            ScalarNode::ColumnRef(ColumnId(1)),
            novarocks_scalar_types::FunctionValueType::new(carrier.clone(), true),
        );
        for op in [BinOp::Mul, BinOp::Add] {
            let expr = arena.test_intern_operator(
                op,
                child,
                child,
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            );
            assert_eq!(eligible(&arena, expr), total, "{carrier:?}/{op:?}");
        }
    }
}

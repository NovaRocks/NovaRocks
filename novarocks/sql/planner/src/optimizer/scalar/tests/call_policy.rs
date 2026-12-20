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
use novarocks_scalar_types::DecimalOverflowPolicy::{OutputNull, ReportError};

#[test]
fn real_scalar_rebinding_preserves_requested_policy_and_prevents_cross_policy_cse() {
    let mut arena = ScalarArena::new();
    let value_type = FunctionValueType::new(DataType::Int64, false);
    let argument = arena.intern(ScalarNode::ColumnRef(ColumnId(911)), value_type);
    let catalog = sql_catalog![Numeric];
    let control = crate::optimizer::test_optimizer_control();
    let binding =
        resolve_function_binding(catalog, &arena, "abs", &[argument], ReportError, control)
            .unwrap();
    let rebound = resolve_function_binding(
        catalog,
        &arena,
        "abs",
        &[argument],
        binding.decimal_overflow_policy(),
        control,
    )
    .unwrap();
    assert_eq!(binding, rebound);
    let null_binding =
        resolve_function_binding(catalog, &arena, "abs", &[argument], OutputNull, control).unwrap();
    assert_eq!(binding.resolved(), null_binding.resolved());
    assert_ne!(binding, null_binding);
    let result_type = match &binding.selected.result_type {
        novarocks_functions::FunctionResultType::Scalar(result) => result.clone(),
        _ => panic!("abs must have its real scalar result"),
    };
    let node = |binding: crate::binding::SqlFunctionBinding| ScalarNode::FunctionCall {
        name: "abs".into(),
        args: vec![argument],
        distinct: false,
        volatility: binding.semantics.volatility,
        binding,
    };
    let report = arena.intern(node(binding), result_type.clone());
    let repeated = arena.intern(node(rebound), result_type.clone());
    let output_null = arena.intern(node(null_binding), result_type);
    assert_eq!(report, repeated);
    assert_ne!(report, output_null);
}

#[test]
fn real_aggregate_rebinding_keeps_original_call_policy_with_equal_selection() {
    let mut arena = ScalarArena::new();
    let argument = arena.intern(
        ScalarNode::ColumnRef(ColumnId(912)),
        FunctionValueType::new(DataType::Int32, false),
    );
    let catalog = sql_catalog![Aggregate];
    let control = crate::optimizer::test_optimizer_control();
    let original = resolve_aggregate_binding(
        catalog,
        &arena,
        "sum",
        &[argument],
        &[],
        false,
        ReportError,
        control,
    )
    .unwrap();
    let rebound = resolve_aggregate_binding(
        catalog,
        &arena,
        "sum",
        &[argument],
        &[],
        true,
        original.decimal_overflow_policy(),
        control,
    )
    .unwrap();
    assert_eq!(original, rebound);
    let other = resolve_aggregate_binding(
        catalog,
        &arena,
        "sum",
        &[argument],
        &[],
        true,
        OutputNull,
        control,
    )
    .unwrap();
    assert_eq!(original.resolved(), other.resolved());
    assert_ne!(original, other);
}

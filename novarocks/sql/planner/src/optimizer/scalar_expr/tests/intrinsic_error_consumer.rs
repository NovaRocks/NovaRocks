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
use crate::column_id::ColumnId;
use crate::optimizer::scalar::{HashableLiteral, SortKey};
use novarocks_functions::{
    FunctionArgument, FunctionBindingRequest, FunctionKind, FunctionResultType, FunctionValueType,
};

fn actual_call(arena: &mut ScalarArena, name: &str, args: Vec<ScalarId>) -> ScalarId {
    let arguments = args
        .iter()
        .map(|id| FunctionArgument::Value {
            value_type: arena.value_type(*id).clone(),
            constant: None,
        })
        .collect::<Vec<_>>();
    let catalog = test_metadata![Json, System];
    let binding = catalog
        .resolve_bound_trusted(
            name,
            FunctionKind::Scalar,
            FunctionBindingRequest {
                expected_result_type: None,
                arguments: &arguments,
                logical_argument_count: args.len(),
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
                logical_argument_count: args.len(),
            },
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    let FunctionResultType::Scalar(output) = binding.selected.result_type.clone() else {
        panic!("scalar result")
    };
    let volatility = binding.semantics.volatility;
    arena.intern(
        ScalarNode::FunctionCall {
            name: name.into(),
            args,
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
    )
}

#[test]
fn signed_add_proves_widened_operand_without_disabling_checked_integer_add() {
    use novarocks_scalar_types::{
        DecimalOverflowPolicy, FunctionArgumentType, OperatorFunction, TrinoCastMode,
    };

    let mut arena = ScalarArena::new();
    let integer = arena.intern(
        ScalarNode::ColumnRef(ColumnId(1)),
        FunctionValueType::new(DataType::Int32, true),
    );
    let bigint_type = FunctionValueType::new(DataType::Int64, true);
    let [implicit, explicit, assignment] = [
        TrinoCastMode::Implicit,
        TrinoCastMode::Explicit,
        TrinoCastMode::StoreAssignment,
    ]
    .map(|cast_mode| {
        arena.intern(
            ScalarNode::Cast {
                child: integer,
                target: DataType::Int64,
                decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
                cast_mode: Some(cast_mode),
            },
            bigint_type.clone(),
        )
    });
    let bigint = arena.intern(ScalarNode::ColumnRef(ColumnId(2)), bigint_type.clone());
    let one = arena.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Int(1))),
        FunctionValueType::new(DataType::Int64, false),
    );
    let arguments = [implicit, one].map(|id| FunctionArgument::Value {
        value_type: arena.value_type(id).clone(),
        constant: None,
    });
    let request = FunctionBindingRequest {
        expected_result_type: None,
        arguments: &arguments,
        logical_argument_count: arguments.len(),
    };
    let control = crate::compiler::SqlCompileControl::unbounded();
    let catalog = test_metadata![Numeric];
    let operator = OperatorFunction::Add;
    let selected = catalog
        .resolve_bound_trusted_by_id(
            &operator.function_id(),
            FunctionKind::Scalar,
            request,
            &control,
        )
        .unwrap();
    catalog
        .validate_bound(&selected, request, &control)
        .unwrap();
    let FunctionResultType::Scalar(result) = &selected.selected.result_type else {
        panic!("scalar result")
    };
    assert_eq!(result, &bigint_type);
    assert_eq!(
        selected.selected.argument_types.as_slice(),
        &[
            FunctionArgumentType::Value(arena.value_type(implicit).clone()),
            FunctionArgumentType::Value(arena.value_type(one).clone()),
        ]
    );
    let result = result.clone();
    let volatility = selected.semantics.volatility;
    let binding = crate::binding::SqlFunctionBinding::from_plan(
        crate::optimizer::BINDING_AUTHORITY,
        selected,
        DecimalOverflowPolicy::OutputNull,
    );
    assert_eq!(
        binding.semantics.intrinsic_row_error,
        novarocks_scalar_types::FunctionIntrinsicRowError::MayRaise
    );
    for (left, expected) in [
        (implicit, false),
        (explicit, false),
        (assignment, true),
        (bigint, true),
    ] {
        let expression = arena.intern(
            ScalarNode::FunctionCall {
                name: operator.catalog_name().into(),
                args: vec![left, one],
                distinct: false,
                binding: binding.clone(),
                volatility,
            },
            result.clone(),
        );
        assert_eq!(arena.effects(expression).may_raise_data(), expected);
    }
}

#[test]
fn interval_addition_cannot_borrow_an_integer_zero_or_widening_proof() {
    use novarocks_scalar_types::{
        CompilePhase, DecimalOverflowPolicy, IntervalField::*, IntervalQualifier, OperatorFunction,
        TemporalMicros, TemporalPrecision, TemporalType, TemporalValue, ValueKind, ValueLayout,
        ValueTypeRef, ValueTypeStorageLifetime,
    };
    let control = crate::compiler::SqlCompileControl::unbounded();
    for (start, end, precision, zero, carrier) in [
        (
            Year,
            Month,
            TemporalPrecision::WHOLE_SECONDS,
            TemporalValue::IntervalYearMonth(0),
            DataType::Int32,
        ),
        (
            Day,
            Second,
            TemporalPrecision::MICROSECONDS,
            TemporalValue::IntervalDayTime(TemporalMicros::from_picos(0).unwrap()),
            DataType::Int64,
        ),
    ] {
        let declared =
            TemporalType::Interval(IntervalQualifier::new(start, end, 9, precision).unwrap());
        let ty = FunctionValueType::try_from_value(
            ValueTypeRef::try_new(
                ValueKind::Temporal(declared),
                false,
                ValueTypeStorageLifetime::pure(),
            )
            .unwrap(),
            ValueLayout::try_new(&declared.carrier(), ValueTypeStorageLifetime::pure()).unwrap(),
        )
        .unwrap();
        assert_eq!(ty.data_type(), &carrier);
        let value = novarocks_functions::ConstantValue::from_temporal(
            std::sync::Arc::new(ty.try_to_field("interval").unwrap()),
            ty.clone(),
            zero,
            crate::constant::test_constant_policy(),
            CompilePhase::Validate,
            &control,
        )
        .unwrap();
        let mut arena = ScalarArena::with_test_catalog(sql_catalog![Temporal]);
        let column = arena.intern(ScalarNode::ColumnRef(ColumnId(1)), ty.clone());
        let constant = arena.intern(ScalarNode::Constant(value), ty.clone());
        assert_eq!(signed_integer_literal(&arena, constant), None);
        assert_eq!(signed_integer_bounds(&arena, column), None);
        assert!(!lossless_signed_widening(
            &ty,
            &FunctionValueType::new(DataType::Int64, false)
        ));
        assert!(!nonnull_signed_literal_widening(
            &FunctionValueType::new(DataType::Int16, false),
            &ty
        ));
        let add = arena.test_intern_operator(
            crate::common::BinOp::Add,
            column,
            constant,
            DecimalOverflowPolicy::OutputNull,
        );
        let ScalarNode::FunctionCall { binding, args, .. } = arena.node(add) else {
            panic!("expected interval addition")
        };
        assert_eq!(binding.function_id, OperatorFunction::Add.function_id());
        assert!(
            prove_signed_integer_operator_total(&arena, arena.value_type(add), binding, args)
                .is_none()
        );
        assert!(arena.effects(add).may_raise_data());
        assert!(!arena.effects(add).can_share());
    }
}

#[test]
fn signed_remainder_proves_nonzero_widened_divisor() {
    use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionArgumentType, OperatorFunction};

    let mut arena = ScalarArena::new();
    let result_type = FunctionValueType::new(DataType::Int64, true);
    let dividend = arena.intern(ScalarNode::ColumnRef(ColumnId(1)), result_type.clone());
    let divisor_type = FunctionValueType::new(DataType::Int64, false);
    let arguments = [&result_type, &divisor_type].map(|value_type| FunctionArgument::Value {
        value_type: value_type.clone(),
        constant: None,
    });
    let request = FunctionBindingRequest {
        expected_result_type: None,
        arguments: &arguments,
        logical_argument_count: arguments.len(),
    };
    let control = crate::compiler::SqlCompileControl::unbounded();
    let catalog = test_metadata![Numeric];
    let operator = OperatorFunction::Modulo;
    let selected = catalog
        .resolve_bound_trusted_by_id(
            &operator.function_id(),
            FunctionKind::Scalar,
            request,
            &control,
        )
        .unwrap();
    catalog
        .validate_bound(&selected, request, &control)
        .unwrap();
    assert_eq!(
        selected.selected.result_type,
        FunctionResultType::Scalar(result_type.clone())
    );
    assert_eq!(
        selected.selected.argument_types.as_slice(),
        &[
            FunctionArgumentType::Value(result_type.clone()),
            FunctionArgumentType::Value(divisor_type.clone()),
        ]
    );
    let volatility = selected.semantics.volatility;
    let binding = crate::binding::SqlFunctionBinding::from_plan(
        crate::optimizer::BINDING_AUTHORITY,
        selected,
        DecimalOverflowPolicy::OutputNull,
    );
    assert_eq!(
        binding.semantics.intrinsic_row_error,
        novarocks_scalar_types::FunctionIntrinsicRowError::MayRaise
    );
    for (literal, expected) in [(1000, false), (0, true), (-1, true)] {
        let original = arena.intern(
            ScalarNode::Literal(HashableLiteral(LiteralValue::Int(literal))),
            FunctionValueType::new(DataType::Int32, false),
        );
        let divisor = arena.intern(
            ScalarNode::Cast {
                child: original,
                target: DataType::Int64,
                cast_mode: Some(novarocks_scalar_types::TrinoCastMode::Implicit),
                decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
            },
            divisor_type.clone(),
        );
        let expression = arena.intern(
            ScalarNode::FunctionCall {
                name: operator.catalog_name().into(),
                args: vec![dividend, divisor],
                distinct: false,
                binding: binding.clone(),
                volatility,
            },
            result_type.clone(),
        );
        assert_eq!(arena.effects(expression).may_raise_data(), expected);
    }
}

#[test]
fn selected_intrinsic_fact_controls_effect_without_display_name_dispatch() {
    let mut arena = ScalarArena::with_test_catalog(sql_catalog![Json, System]);
    let text = arena.intern(
        ScalarNode::ColumnRef(ColumnId(1)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, true),
    );
    let boolean = arena.intern(
        ScalarNode::ColumnRef(ColumnId(2)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),
    );
    let total = actual_call(&mut arena, "__json_try_read_text", vec![text]);
    let raises = actual_call(&mut arena, "assert_true", vec![boolean]);
    assert!(!arena.effects(total).may_raise_data());
    assert!(arena.effects(raises).may_raise_data());
    assert!(
        !arena
            .effects(raises)
            .expression
            .value_stability
            .is_volatile()
    );
    let mut renamed = arena.node(raises).clone();
    let ScalarNode::FunctionCall { name, .. } = &mut renamed else {
        unreachable!()
    };
    *name = "__json_try_read_text".into();
    let renamed = arena.intern(renamed, arena.value_type(raises).clone());
    assert!(arena.effects(renamed).may_raise_data());
}

#[test]
fn scalar_invocation_data_requires_the_installed_abi_and_ignores_display_name() {
    let mut arena = ScalarArena::with_test_catalog(sql_catalog![Json]);
    let text = arena.intern(
        ScalarNode::ColumnRef(ColumnId(1)),
        FunctionValueType::new(DataType::Utf8, true),
    );
    let total = actual_call(&mut arena, "__json_try_read_text", vec![text]);
    assert!(!arena.effects(total).may_raise_data());
    let mut node = arena.node(total).clone();
    let ScalarNode::FunctionCall { binding, name, .. } = &mut node else {
        unreachable!()
    };
    let mut facts = binding.resolved().clone();
    facts.declared_scalar_invocation_data = true;
    facts.admitted_execution_abi = None;
    assert_eq!(
        facts.semantics.intrinsic_row_error,
        novarocks_scalar_types::FunctionIntrinsicRowError::NoRowError
    );
    *binding = crate::binding::SqlFunctionBinding::from_plan(
        crate::optimizer::BINDING_AUTHORITY,
        facts,
        binding.decimal_overflow_policy(),
    );
    *name = "arbitrary_display_name".into();
    let positive = arena.intern(node, arena.value_type(total).clone());
    assert_ne!(positive, total);
    assert!(!arena.effects(positive).expression.may_raise_invocation_data);
    assert_eq!(arena.effects(positive), arena.effects(total));
    assert!(
        !arena
            .effects(positive)
            .expression
            .value_stability
            .is_volatile()
    );
}

#[test]
fn independent_catching_fact_and_short_circuit_children_are_preserved() {
    let mut arena = ScalarArena::new();
    let boolean = arena.intern(
        ScalarNode::ColumnRef(ColumnId(2)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),
    );
    let raises = actual_call(&mut arena, "assert_true", vec![boolean]);
    // A structurally valid custom ReturnsNull declaration may still expose its own
    // Result error. Catalog kind/fact validation is covered in binding tests.
    let mut catching = arena.node(raises).clone();
    let ScalarNode::FunctionCall { binding, .. } = &mut catching else {
        unreachable!()
    };
    let mut exact = binding.as_ref().clone();
    exact.semantics.failure_behavior = novarocks_functions::FunctionFailureBehavior::ReturnsNull;
    *binding = crate::binding::SqlFunctionBinding::from_plan(
        crate::optimizer::BINDING_AUTHORITY,
        exact,
        binding.decimal_overflow_policy(),
    );
    let catching = arena.intern(
        catching,
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),
    );
    assert!(arena.effects(catching).may_raise_data());
    let condition = arena.intern(
        ScalarNode::Literal(HashableLiteral(crate::analysis::LiteralValue::Bool(false))),
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    );
    let branch = arena.intern(
        ScalarNode::Case {
            ieee_float_equality: false,
            operand: None,
            when_then: vec![(condition, catching)],
            else_expr: Some(boolean),
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),
    );
    assert!(arena.effects(branch).may_raise_data());
    let wrapper = arena.intern(
        ScalarNode::IsNull {
            child: branch,
            negated: false,
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    );
    assert!(arena.effects(wrapper).may_raise_data());
}

#[test]
fn non_row_boundaries_retain_aggregate_and_window_ordering_child_effects() {
    let mut arena = ScalarArena::with_test_catalog(sql_catalog![Json, System, Aggregate]);
    let text = arena.intern(
        ScalarNode::ColumnRef(ColumnId(1)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, true),
    );
    let boolean = arena.intern(
        ScalarNode::ColumnRef(ColumnId(2)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),
    );
    let total = actual_call(&mut arena, "__json_try_read_text", vec![text]);
    let raises = actual_call(&mut arena, "assert_true", vec![boolean]);
    let order = |expr| SortKey {
        expr,
        asc: true,
        nulls_first: true,
        display: None,
    };
    let aggregate =
        crate::functions::test_resolved_aggregate("array_agg", &[DataType::Boolean], false);
    assert_eq!(
        aggregate.semantics.intrinsic_row_error,
        novarocks_scalar_types::FunctionIntrinsicRowError::NotRowEvaluated
    );
    let agg = arena.intern(
        ScalarNode::AggregateCall {
            occurrence: None,
            filter: None,
            name: "array_agg".into(),
            args: vec![boolean],
            distinct: false,
            order_by: vec![order(raises)],
            resolved: aggregate.clone(),
        },
        novarocks_scalar_types::FunctionValueType::new(
            DataType::List(std::sync::Arc::new(arrow::datatypes::Field::new(
                "item",
                DataType::Boolean,
                true,
            ))),
            true,
        ),
    );
    assert!(arena.effects(agg).may_raise_data());
    let binding = aggregate;
    for (function_order, partition, over_order, expected) in [
        (total, text, total, false),
        (raises, text, total, true),
        (total, raises, total, true),
        (total, text, raises, true),
    ] {
        let window = arena.intern(
            ScalarNode::WindowCall {
                name: "array_agg".into(),
                args: vec![boolean],
                distinct: false,
                binding: binding.clone(),
                function_order_by: vec![order(function_order)],
                aggregate_binding: Some(binding.clone()),
                partition_by: vec![partition],
                order_by: vec![order(over_order)],
                window_frame: None,
                ignore_nulls: false,
            },
            novarocks_scalar_types::FunctionValueType::new(
                DataType::List(std::sync::Arc::new(arrow::datatypes::Field::new(
                    "item",
                    DataType::Boolean,
                    true,
                ))),
                true,
            ),
        );
        assert_eq!(arena.effects(window).may_raise_data(), expected);
    }
}

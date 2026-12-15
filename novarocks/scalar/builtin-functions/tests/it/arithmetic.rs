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

use novarocks_builtin_functions::builtin_engine_function_catalog;
use novarocks_functions::FunctionKind;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, OperatorFunction, PureCompileControl,
};

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

#[test]
fn binary_operator_resolution_uses_hidden_identity_and_exact_operand_types() {
    use arrow_schema::DataType;
    use novarocks_functions::{
        FunctionArgument, FunctionArgumentType, FunctionBindingError, FunctionBindingRequest,
        FunctionIntrinsicRowError, FunctionResultType, FunctionValueType, FunctionVisibility,
    };

    let metadata = builtin_engine_function_catalog();
    let operator = OperatorFunction::Divide;
    let arguments = [
        FunctionArgument::Value {
            value_type: FunctionValueType::new(DataType::Int16, false),
            constant: None,
        },
        FunctionArgument::Value {
            value_type: FunctionValueType::new(DataType::Decimal128(3, 2), true),
            constant: None,
        },
    ];
    let request = FunctionBindingRequest {
        arguments: &arguments,
        logical_argument_count: 2,
        expected_result_type: None,
    };
    let id = operator.function_id();
    let definition = metadata.definition_by_id(&id).unwrap();
    assert_eq!(definition.visibility(), FunctionVisibility::Hidden);
    assert!(matches!(
        metadata.resolve_bound_user(
            operator.catalog_name(),
            FunctionKind::Scalar,
            request,
            &Control
        ),
        Err(FunctionBindingError::HiddenFunction | FunctionBindingError::UnknownFunction)
    ));
    let selected = metadata
        .resolve_bound_trusted_by_id(&id, FunctionKind::Scalar, request, &Control)
        .unwrap();
    let [
        FunctionArgumentType::Value(left),
        FunctionArgumentType::Value(right),
    ] = &selected.selected.argument_types[..]
    else {
        panic!("binary operator must freeze two value arguments");
    };
    assert_eq!(
        left,
        &FunctionValueType::new(DataType::Decimal128(5, 0), false)
    );
    assert_eq!(
        right,
        &FunctionValueType::new(DataType::Decimal128(3, 2), true)
    );
    assert_eq!(
        selected.selected.result_type,
        FunctionResultType::Scalar(FunctionValueType::new(DataType::Decimal128(13, 6), true)),
    );
    let effects = definition
        .binding_declaration()
        .unwrap()
        .effect_declaration(&selected.selected.overload)
        .unwrap();
    assert_eq!(effects.own_row_error, FunctionIntrinsicRowError::MayRaise);
}

#[test]
fn installed_binary_operators_reject_wide_inputs_and_retired_frozen_overloads() {
    use arrow_schema::DataType;
    use novarocks_functions::{
        FunctionArgument, FunctionBindingError, FunctionBindingRequest, FunctionOverloadId,
        FunctionResultType, FunctionValueType,
    };
    use novarocks_scalar_types::ValueLogicalType;
    let catalog = novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue();
    let fixed = |domain| {
        FunctionValueType::try_with_logical_type(DataType::FixedSizeBinary(16), false, domain)
            .unwrap()
    };
    let wide = fixed(ValueLogicalType::LargeInt);
    let bigint = FunctionValueType::new(DataType::Int64, false);
    let pair = |a: &FunctionValueType, b: &FunctionValueType| {
        [a, b].map(|ty| FunctionArgument::Value {
            value_type: ty.clone(),
            constant: None,
        })
    };
    for operator in [
        OperatorFunction::Add,
        OperatorFunction::Subtract,
        OperatorFunction::Multiply,
        OperatorFunction::Divide,
        OperatorFunction::Modulo,
    ] {
        let id = operator.function_id();
        let positive = pair(&bigint, &bigint);
        let request = FunctionBindingRequest {
            arguments: &positive,
            logical_argument_count: 2,
            expected_result_type: None,
        };
        let mut bound = catalog
            .metadata()
            .resolve_bound_trusted_by_id(&id, FunctionKind::Scalar, request, &Control)
            .unwrap();
        assert_eq!(
            bound.selected.result_type,
            FunctionResultType::Scalar(bigint.clone())
        );
        catalog
            .metadata()
            .validate_bound(&bound, request, &Control)
            .unwrap();
        let retired = FunctionOverloadId::try_new(format!(
            "builtin.scalar/{}/internal-wide-v1",
            operator.catalog_name()
        ))
        .unwrap();
        bound.selected.overload = retired.clone();
        assert_eq!(
            catalog.metadata().validate_bound(&bound, request, &Control),
            Err(FunctionBindingError::UnknownOverload(retired))
        );
        for operand in [
            wide.clone(),
            fixed(ValueLogicalType::Uuid),
            fixed(ValueLogicalType::Physical),
        ] {
            for other in [
                bigint.clone(),
                wide.clone(),
                FunctionValueType::new(DataType::Decimal128(12, 2), false),
            ] {
                for args in [pair(&operand, &other), pair(&other, &operand)] {
                    assert_eq!(
                        catalog
                            .metadata()
                            .resolve_bound_trusted_by_id(
                                &id,
                                FunctionKind::Scalar,
                                FunctionBindingRequest {
                                    arguments: &args,
                                    ..request
                                },
                                &Control
                            )
                            .unwrap_err(),
                        FunctionBindingError::NoMatchingOverload
                    );
                }
            }
        }
    }
}

#[test]
fn subtraction_distinguishes_left_and_right_unknown_from_typed_nulls() {
    use arrow_schema::DataType;
    use novarocks_functions::{
        FunctionArgument, FunctionArgumentType, FunctionBindingError, FunctionResultType,
        FunctionValueType,
        authoring::render_value_type,
        testkit::{CallBinding, CallCase, CompileRecorder},
    };
    use novarocks_scalar_types::{
        IntervalField::{Day, Month, Second, Year},
        IntervalQualifier, TemporalPrecision as P, TemporalType as T, ValueKind, ValueLayout,
        ValueTypeRef, ValueTypeStorageLifetime,
    };

    let catalog = novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue();
    let op = OperatorFunction::Subtract;
    let control = CompileRecorder::new(None);
    let temporal = |ty: T, nullable| {
        let storage = ValueTypeStorageLifetime::pure();
        let value =
            ValueTypeRef::try_new(ValueKind::Temporal(ty), nullable, storage.clone()).unwrap();
        let layout = ValueLayout::try_new(&ty.carrier(), storage).unwrap();
        FunctionValueType::try_from_value(value, layout).unwrap()
    };
    let args = |values: [FunctionValueType; 2]| {
        values.map(|value_type| FunctionArgument::Value {
            value_type,
            constant: None,
        })
    };
    let selected = |inputs, formals: [FunctionValueType; 2], output| {
        let args_in = args(inputs);
        let call = CallCase::scalar(
            op.catalog_name(),
            &catalog,
            CallBinding::Operator(op),
            &args_in,
        );
        let bound = call.bind(&control).unwrap();
        assert_eq!(bound.function_id, op.function_id());
        assert_eq!(
            bound.selected.argument_types.as_ref(),
            &formals.clone().map(FunctionArgumentType::Value)
        );
        assert_eq!(
            bound.selected.result_type,
            FunctionResultType::Scalar(output)
        );
        let converted = args(formals);
        let exact = CallCase::scalar(
            op.catalog_name(),
            &catalog,
            CallBinding::Exact {
                function: &bound.function_id,
                overload: &bound.selected.overload,
            },
            &converted,
        );
        let replay = exact.bind(&control).unwrap();
        assert_eq!(replay.selected, bound.selected);
        let fresh = exact.prepare_fresh(&replay, &control).unwrap();
        let frozen = exact
            .prepare_frozen(&replay, fresh.call_contract().effects(), &control)
            .unwrap();
        assert_eq!(fresh.call_contract(), frozen.call_contract());
    };
    let null = FunctionValueType::new(DataType::Null, true);
    let difference = temporal(
        T::Interval(IntervalQualifier::new(Day, Second, 9, P::MICROSECONDS).unwrap()),
        true,
    );
    let day_interval = temporal(
        T::Interval(IntervalQualifier::new(Day, Second, 2, P::MICROSECONDS).unwrap()),
        true,
    );
    for family in [
        T::Time as fn(P) -> T,
        T::TimeWithTimeZone,
        T::Timestamp,
        T::TimestampWithTimeZone,
    ] {
        for p in [P::WHOLE_SECONDS, P::DEFAULT, P::MICROSECONDS] {
            let known = temporal(family(p), false);
            let typed = temporal(family(p), true);
            let direct = args([known.clone(), null.clone()]);
            let call = CallCase::scalar(
                op.catalog_name(),
                &catalog,
                CallBinding::Operator(op),
                &direct,
            );
            let FunctionBindingError::AmbiguousOverload {
                arguments,
                candidates,
            } = call.bind(&control).unwrap_err()
            else {
                panic!("a difference and a shift must compete for a trailing UNKNOWN");
            };
            let name = render_value_type(&known);
            assert_eq!(&*arguments, &[name.clone(), "unknown".to_owned()]);
            assert!(
                candidates.contains(&format!("({name}, {name}) -> interval day(9) to second(6)"))
            );
            let shifted = temporal(family(P::MICROSECONDS), true);
            assert!(candidates.contains(&format!(
                "({name}, interval day(9) to second(6)) -> {}",
                render_value_type(&shifted)
            )));
            let common = p.max(P::DEFAULT);
            selected(
                [null.clone(), known.clone()],
                [
                    temporal(family(common), true),
                    temporal(family(common), false),
                ],
                difference.clone(),
            );
            let pair = [known.clone(), typed];
            selected(pair.clone(), pair, difference.clone());
            let shift = [known, day_interval.clone()];
            selected(shift.clone(), shift, shifted);
        }
    }
    let date = FunctionValueType::new(DataType::Date32, false);
    let year_month = temporal(
        T::Interval(IntervalQualifier::new(Year, Month, 9, P::WHOLE_SECONDS).unwrap()),
        true,
    );
    selected(
        [date.clone(), null],
        [date, year_month],
        FunctionValueType::new(DataType::Date32, true),
    );
}

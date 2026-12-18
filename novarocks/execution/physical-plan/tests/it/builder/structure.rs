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

use arrow_schema::DataType;
use novarocks_expression_types::BoundFunction;
use novarocks_physical_plan::testkit::structure::{
    Control, builder_with_unit, dop, finish, function_builder, function_unit, source_function,
};
use novarocks_physical_plan::testkit::unit_fixture::DefinitionFixture;
use novarocks_physical_plan::*;

#[test]
fn structure_stage_consumes_sealed_effects_without_legacy_intrinsic_authority() {
    let mut function = source_function();
    function
        .legacy_metadata
        .as_mut()
        .unwrap()
        .intrinsic_row_error = FunctionIntrinsicRowError::NotRowEvaluated;
    let make = || builder_with_unit(function_unit(function.clone()).unwrap());
    finish(make(), 0, PlanLimits::FROZEN, &Control::default()).unwrap();
    make()
        .finish_fixture_definition(
            NodeId::new(0),
            FragmentSink::Noop,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    for kind_or_signature in 0..2 {
        let mut wrong = function.clone();
        if kind_or_signature == 0 {
            wrong.kind = FunctionKind::Table;
        } else {
            wrong.argument_types =
                novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::from([
                    FunctionArgumentType::Value(ValueType::new(DataType::Int64, false)),
                ]));
        }
        assert!(function_unit(wrong).is_err());
    }
}

#[test]
fn structure_stage_honors_explicit_count_limits_without_defaulting_zero() {
    let exact = PlanLimits {
        fragment_nodes: 1,
        fragment_values: 1,
        fragment_expressions: 1,
        ..PlanLimits::FROZEN
    };
    finish(function_builder(), 0, exact, &Control::default()).unwrap();
    for limits in [
        PlanLimits {
            fragment_nodes: 0,
            ..exact
        },
        PlanLimits {
            fragment_values: 0,
            ..exact
        },
        PlanLimits {
            fragment_expressions: 0,
            ..exact
        },
    ] {
        assert!(matches!(
            finish(function_builder(), 0, limits, &Control::default()),
            Err(FragmentStructureError::Structure(_))
        ));
    }
}

#[test]
fn structure_signature_correspondence_ignores_only_legacy_effects_and_keeps_full_types() {
    let original = &source_function();
    let mut legacy_changed = original.clone();
    legacy_changed.legacy_metadata.as_mut().unwrap().volatility = FunctionVolatility::Volatile;
    legacy_changed
        .legacy_metadata
        .as_mut()
        .unwrap()
        .argument_evaluation = FunctionArgumentEvaluation::ShortCircuit;
    legacy_changed
        .legacy_metadata
        .as_mut()
        .unwrap()
        .failure_behavior = FunctionFailureBehavior::ReturnsNull;
    legacy_changed
        .legacy_metadata
        .as_mut()
        .unwrap()
        .intrinsic_row_error = FunctionIntrinsicRowError::NotRowEvaluated;
    legacy_changed
        .legacy_metadata
        .as_mut()
        .unwrap()
        .semantic_parameters = Box::from([novarocks_scalar_types::SemanticParameterRef {
        id: novarocks_scalar_types::SemanticParameterId::new(u32::MAX),
        expected_key: novarocks_scalar_types::SemanticParameterKey::TimeZone,
    }]);
    assert!(original.signature_matches(&legacy_changed));
    assert_ne!(original, &legacy_changed);
    for dimension in 0..6 {
        let mut changed = legacy_changed.clone();
        match dimension {
            0 => changed.function_id = FunctionId::try_new("fixture/structure/other").unwrap(),
            1 => {
                changed.overload =
                    FunctionOverloadId::try_new("fixture/structure/other-overload").unwrap()
            }
            2 => changed.kind = FunctionKind::Window,
            3 => {
                changed.argument_types =
                    novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::from([
                        FunctionArgumentType::Value(ValueType::new(DataType::Int64, false)),
                    ]))
            }
            4 => {
                changed.result_type =
                    ValueType::new(DataType::Boolean, changed.result_type.nullable())
            }
            5 => changed.result_type = changed.result_type.with_nullable(true).unwrap(),
            _ => unreachable!(),
        }
        assert!(
            !original.signature_matches(&changed),
            "signature dimension {dimension}"
        );
    }
    let mut nominal = original.clone();
    nominal.result_type = ValueType::new(DataType::LargeBinary, true);
    let mut json = nominal.clone();
    json.result_type = ValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        novarocks_scalar_types::ValueLogicalType::Json,
    )
    .unwrap();
    assert!(!nominal.signature_matches(&json));

    #[allow(deprecated)]
    let dictionary_field = arrow_schema::Field::new_dict(
        "dictionary",
        DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
        true,
        0,
        false,
    );
    let mut nested = original.clone();
    nested.argument_types = novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::from([
        FunctionArgumentType::Value(ValueType::new(
            DataType::Struct(vec![std::sync::Arc::new(dictionary_field.clone())].into()),
            false,
        )),
    ]));
    for change in 0..3 {
        #[allow(deprecated)]
        let field = match change {
            0 => arrow_schema::Field::new_dict(
                "dictionary",
                dictionary_field.data_type().clone(),
                true,
                i64::MAX,
                false,
            ),
            1 => arrow_schema::Field::new_dict(
                "dictionary",
                dictionary_field.data_type().clone(),
                true,
                0,
                true,
            ),
            2 => dictionary_field.clone().with_metadata(
                std::collections::HashMap::<String, String>::from([(
                    "source".to_owned(),
                    "different".to_owned(),
                )]),
            ),
            _ => unreachable!(),
        };
        let mut changed = nested.clone();
        changed.argument_types =
            novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::from([
                FunctionArgumentType::Value(ValueType::new(
                    DataType::Struct(vec![std::sync::Arc::new(field)].into()),
                    false,
                )),
            ]));
        assert!(
            nested.signature_matches(&changed),
            "runtime encoding/connector metadata do not change semantic signature {change}"
        );
    }
}

#[test]
fn exact_signature_keeps_full_types_and_sealed_calls_supply_effect_authority() {
    let source = source_function();
    let exact = BoundFunction::from_exact_signature(
        source.function_id.clone(),
        source.overload.clone(),
        source.kind,
        source.argument_types.clone(),
        source.result_type.clone(),
    );
    assert!(exact.legacy_metadata.is_none());
    let make = || builder_with_unit(function_unit(exact.clone()).unwrap());
    finish(make(), 0, PlanLimits::FROZEN, &Control::default()).unwrap();
    make()
        .finish_fixture_definition(
            NodeId::new(0),
            FragmentSink::Noop,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    for fault in [1, 2] {
        let mut wrong = exact.clone();
        if fault == 1 {
            wrong.kind = FunctionKind::Window;
        } else {
            wrong.result_type = ValueType::new(
                DataType::List(std::sync::Arc::new(arrow_schema::Field::new(
                    "element",
                    DataType::Int64,
                    false,
                ))),
                false,
            );
        }
        assert!(function_unit(wrong).is_err());
    }
}

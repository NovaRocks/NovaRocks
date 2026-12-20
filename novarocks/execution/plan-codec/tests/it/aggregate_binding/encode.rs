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

use arrow::datatypes::{DataType, Field};
use novarocks_physical_plan::{AggregateBinding, AggregatePhase};
use novarocks_plan_codec::{
    physical_aggregate_binding_v2::{
        AggregateBindingInput, encode_aggregate_bindings,
        testkit::encode::{Control, SOURCE, aggregate, function, limits, values},
    },
    physical_binding_v2::{
        ArgumentTypeIds, BindingCodecError, BindingSource, FunctionBindingInput, ResultTypeIds,
        encode_function_bindings,
        testkit::{CAUSES, type_limits},
    },
    physical_type_v2::encode_type_table_sources,
};
use novarocks_scalar_types::{
    AggregateStateArgumentContract, AggregateStateFormatId, FunctionArgumentType, FunctionKind,
    FunctionOverloadId, FunctionValueType, FunctionVolatility, ValueLogicalType,
};
use std::{collections::HashMap, sync::Arc};

#[test]
fn aggregate_signature_checks_complete_phase_format_function_and_nested_type() {
    let ty = FunctionValueType::new(
        DataType::Struct(
            vec![Arc::new(
                Field::new("original", DataType::Int64, false)
                    .with_metadata(HashMap::from([("source.identity".into(), "kept".into())])),
            )]
            .into(),
        ),
        false,
    );
    let function = function(&ty);
    let left = aggregate(&function, &ty, AggregatePhase::Partial);
    // Compare the actual emitted definition namespaces. The old standalone
    // aggregate comparer belonged to the retired scalar Window bank; current
    // bindings are associated by their actual source, and their full data must
    // still survive the sole type/function/aggregate codec authors.
    let project = |binding: &AggregateBinding| {
        let FunctionArgumentType::Value(argument) = &binding.function.argument_types[0] else {
            panic!("fixed value argument");
        };
        let roots = [
            (0, argument.clone()),
            (1, binding.function.result_type.clone()),
            (
                2,
                binding
                    .merge_state
                    .as_ref()
                    .unwrap()
                    .intermediate_type
                    .clone(),
            ),
        ];
        let control = Control::default();
        let types = encode_type_table_sources(&roots, &[], type_limits(), &control).unwrap();
        let args = [ArgumentTypeIds::Value(0)];
        let inputs = [FunctionBindingInput {
            id: 0,
            source: BindingSource::Scalar(&binding.function),
            arguments: &args,
            result: ResultTypeIds::Scalar(1),
        }];
        let functions =
            encode_function_bindings(&types, &inputs, SOURCE, limits(), &control).unwrap();
        let inputs = [AggregateBindingInput {
            id: 0,
            source: binding,
            function_binding_id: 0,
            intermediate_value_type_id: Some(2),
        }];
        let aggregate =
            encode_aggregate_bindings(&types, &functions, &inputs, SOURCE, limits(), &control)?;
        Ok::<_, BindingCodecError>((
            types.as_wire().clone(),
            functions.as_wire().to_vec(),
            aggregate.as_wire().to_vec(),
        ))
    };
    let expected = project(&left).unwrap();
    let compare = |right: &AggregateBinding| project(right).is_ok_and(|actual| actual == expected);
    let mut right = left.clone();
    // Legacy occurrence projections are deliberately outside the definition signature.
    right.function.legacy_metadata.as_mut().unwrap().volatility = FunctionVolatility::Volatile;
    assert!(compare(&right));
    right.phase = AggregatePhase::Final;
    assert!(!compare(&right));
    right = left.clone();
    right.merge_state.as_mut().unwrap().state_argument_contract =
        AggregateStateArgumentContract::ValueRootNullabilityIndependent;
    assert!(!compare(&right));
    right = left.clone();
    right.logical_argument_count = 0;
    assert!(project(&right).is_err());
    right = left.clone();
    right.merge_state.as_mut().unwrap().state_format =
        AggregateStateFormatId::try_new("test/other-v1").unwrap();
    assert!(!compare(&right));
    right = left.clone();
    right.function.overload = FunctionOverloadId::try_new("test/other-overload").unwrap();
    assert!(!compare(&right));
    right = left.clone();
    right.merge_state.as_mut().unwrap().intermediate_type = right
        .merge_state
        .as_ref()
        .unwrap()
        .intermediate_type
        .with_nullable(true)
        .unwrap();
    assert!(!compare(&right));
    right = left.clone();
    right.merge_state.as_mut().unwrap().intermediate_type = FunctionValueType::new(
        DataType::Struct(vec![Arc::new(Field::new("changed", DataType::Int64, false))].into()),
        right
            .merge_state
            .as_ref()
            .unwrap()
            .intermediate_type
            .nullable(),
    );
    assert!(!compare(&right));
    right = left.clone();
    right.function.result_type = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        false,
        ValueLogicalType::Json,
    )
    .unwrap();
    assert!(!compare(&right));
}

#[test]
fn aggregate_refuses_foreign_type_emission_missing_ids_and_wrong_source_facts() {
    let values = values();
    let types =
        encode_type_table_sources(&values, &[], type_limits(), &Control::default()).unwrap();
    let foreign =
        encode_type_table_sources(&values, &[], type_limits(), &Control::default()).unwrap();
    let function = function(&values[0].1);
    let args = [ArgumentTypeIds::Value(0)];
    let functions_input = [FunctionBindingInput {
        id: 0,
        source: BindingSource::Scalar(&function),
        arguments: &args,
        result: ResultTypeIds::Scalar(0),
    }];
    let functions = encode_function_bindings(
        &types,
        &functions_input,
        SOURCE,
        limits(),
        &Control::default(),
    )
    .unwrap();
    let source = aggregate(&function, &values[1].1, AggregatePhase::Single);
    let base = AggregateBindingInput {
        id: 0,
        source: &source,
        function_binding_id: 0,
        intermediate_value_type_id: Some(u32::MAX),
    };
    assert!(
        encode_aggregate_bindings(
            &foreign,
            &functions,
            &[base],
            SOURCE,
            limits(),
            &Control::default()
        )
        .is_err()
    );
    for input in [
        AggregateBindingInput {
            function_binding_id: 8,
            ..base
        },
        AggregateBindingInput {
            intermediate_value_type_id: Some(8),
            ..base
        },
        AggregateBindingInput {
            intermediate_value_type_id: Some(0),
            ..base
        },
    ] {
        assert!(
            encode_aggregate_bindings(
                &types,
                &functions,
                &[input],
                SOURCE,
                limits(),
                &Control::default()
            )
            .is_err()
        );
    }
    assert!(
        encode_aggregate_bindings(
            &types,
            &functions,
            &[base, base],
            SOURCE,
            limits(),
            &Control::default()
        )
        .is_err()
    );
    let mut wrong = source.clone();
    wrong.function.kind = FunctionKind::Scalar;
    assert!(
        encode_aggregate_bindings(
            &types,
            &functions,
            &[AggregateBindingInput {
                source: &wrong,
                ..base
            }],
            SOURCE,
            limits(),
            &Control::default()
        )
        .is_err()
    );
    let mut wrong = source.clone();
    wrong.function.result_type = wrong.function.result_type.with_nullable(false).unwrap();
    assert!(
        encode_aggregate_bindings(
            &types,
            &functions,
            &[AggregateBindingInput {
                source: &wrong,
                ..base
            }],
            SOURCE,
            limits(),
            &Control::default()
        )
        .is_err()
    );
}

#[test]
fn aggregate_original_control_prefixes_cover_quantum_success_and_ordinary_tails() {
    let values = values();
    let types =
        encode_type_table_sources(&values, &[], type_limits(), &Control::default()).unwrap();
    let function = function(&values[0].1);
    let args = [ArgumentTypeIds::Value(0)];
    let function_inputs = [FunctionBindingInput {
        id: 0,
        source: BindingSource::Scalar(&function),
        arguments: &args,
        result: ResultTypeIds::Scalar(0),
    }];
    let functions = encode_function_bindings(
        &types,
        &function_inputs,
        SOURCE,
        limits(),
        &Control::default(),
    )
    .unwrap();
    let source = aggregate(&function, &values[1].1, AggregatePhase::Single);
    let inputs = (0..320)
        .map(|id| AggregateBindingInput {
            id,
            source: &source,
            function_binding_id: 0,
            intermediate_value_type_id: Some(u32::MAX),
        })
        .collect::<Vec<_>>();
    let ordinary = [AggregateBindingInput {
        function_binding_id: 8,
        ..inputs[0]
    }];
    let mut independent_source = source.clone();
    independent_source
        .merge_state
        .as_mut()
        .unwrap()
        .state_argument_contract = AggregateStateArgumentContract::ValueRootNullabilityIndependent;
    let independent = [AggregateBindingInput {
        source: &independent_source,
        ..inputs[0]
    }];
    for group in [&inputs[..1], &independent[..], &ordinary[..], &[][..]] {
        let success = Control::default();
        let result =
            encode_aggregate_bindings(&types, &functions, group, SOURCE, limits(), &success);
        if std::ptr::eq(group.as_ptr(), ordinary.as_ptr()) {
            assert!(matches!(result, Err(BindingCodecError::InvalidShape(_))));
        } else {
            assert!(result.is_ok());
        }
        let trace = success.trace.lock().unwrap().clone();
        for cause in CAUSES {
            for at in 0..trace.len() {
                let control = Control {
                    stop: Some((at, cause.clone())),
                    ..Control::default()
                };
                assert!(
                    matches!(encode_aggregate_bindings(&types, &functions, group, SOURCE, limits(), &control),
                    Err(BindingCodecError::Control(actual)) if actual == cause)
                );
                assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
            }
        }
    }
    // A real large namespace reaches the work quantum. Exhaustive prefixes
    // above use the small success/error paths; here each quantum is refused.
    let success = Control::default();
    encode_aggregate_bindings(&types, &functions, &inputs, SOURCE, limits(), &success).unwrap();
    let trace = success.trace.lock().unwrap().clone();
    assert!(trace.contains(&256));
    for (at, units) in trace.iter().enumerate().filter(|(_, units)| **units == 256) {
        assert_eq!(*units, 256);
        for cause in CAUSES {
            let control = Control {
                stop: Some((at, cause.clone())),
                ..Control::default()
            };
            assert!(
                matches!(encode_aggregate_bindings(&types, &functions, &inputs, SOURCE, limits(), &control),
                Err(BindingCodecError::Control(actual)) if actual == cause)
            );
            assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
        }
    }
}

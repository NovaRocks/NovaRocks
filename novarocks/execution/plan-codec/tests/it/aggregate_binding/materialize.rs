// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use crate::binding::fixtures::prefixes;
use arrow::datatypes::{DataType, Field};
use novarocks_physical_plan::AggregatePhase;
use novarocks_plan_codec::{
    physical_aggregate_binding_v2::{
        materialize_aggregate_bindings, prepare_aggregate_bindings_materialization,
        testkit::materialize::{SOURCE, four_phases, limits, raw_aggregate, with_receivers},
    },
    physical_binding_v2::{
        BindingCodecError as Error,
        testkit::{CAUSES, materialize::Control},
    },
    physical_type_v2::{TypeProjectionLimits, decode_type_table, encode_type_table},
};
use novarocks_proto::{physical_control_v2::Empty, physical_package_v2 as wire};
use novarocks_scalar_types::{
    AggregateStateArgumentContract, CompileControlError, FunctionArgumentType, FunctionKind,
    FunctionValueType, ValueLogicalType,
};
use std::{collections::HashMap, sync::Arc};

#[test]
fn aggregate_materialization_all_four_phases_preserve_sparse_order_and_seven_fields() {
    let control = Control::default();
    let raw = four_phases();
    with_receivers(&control, &raw, false, |headers, functions| {
        control.arm(None);
        let prepared =
            prepare_aggregate_bindings_materialization(headers, functions, SOURCE, limits())
                .unwrap();
        let facts = *prepared.facts();
        let output = materialize_aggregate_bindings(prepared).unwrap();
        assert_eq!(
            output
                .definitions()
                .iter()
                .map(|(id, _)| *id)
                .collect::<Vec<_>>(),
            [u32::MAX, 0, 9, 7]
        );
        assert_eq!(
            output.facts().type_reference_count,
            facts.type_reference_count
        );
        let expected = [
            AggregatePhase::Final,
            AggregatePhase::Partial,
            AggregatePhase::Single,
            AggregatePhase::Intermediate,
        ];
        for (at, (_, binding)) in output.definitions().iter().enumerate() {
            assert_eq!(binding.phase, expected[at]);
            assert_eq!(binding.logical_argument_count, 2);
            assert_eq!(
                binding.merge_state.as_ref().unwrap().state_format.as_str(),
                "test/aggregate/state-v1"
            );
            assert_eq!(
                binding
                    .merge_state
                    .as_ref()
                    .unwrap()
                    .state_argument_contract,
                if at == 1 {
                    AggregateStateArgumentContract::ValueRootNullabilityIndependent
                } else {
                    AggregateStateArgumentContract::ExactSignature
                }
            );
            assert_eq!(
                binding
                    .merge_state
                    .as_ref()
                    .unwrap()
                    .intermediate_type
                    .data_type(),
                &DataType::Utf8
            );
            assert!(
                binding
                    .merge_state
                    .as_ref()
                    .unwrap()
                    .intermediate_type
                    .nullable()
            );
            assert_eq!(binding.function.kind, FunctionKind::Aggregate);
            assert_eq!(binding.function.function_id.as_str(), "test/aggregate");
            assert_eq!(
                binding.function.overload.as_str(),
                "test/aggregate/overload"
            );
            assert_eq!(
                binding.function.result_type,
                FunctionValueType::new(DataType::Int64, false)
            );
            assert!(binding.function.legacy_metadata.is_none());
            assert!(
                matches!(&binding.function.argument_types[0],FunctionArgumentType::Value(t) if t.data_type() == &DataType::Utf8 && t.nullable())
            );
        }
        let owned = output.into_definitions();
        assert_eq!(owned.len(), 4);
        assert!(!std::ptr::eq(&owned[0].1.function, &owned[1].1.function));
    });
    let control = Control::default();
    with_receivers(&control, &[], false, |headers, functions| {
        let output = materialize_aggregate_bindings(
            prepare_aggregate_bindings_materialization(headers, functions, SOURCE, limits())
                .unwrap(),
        )
        .unwrap();
        assert!(output.definitions().is_empty());
        assert_eq!(output.facts().definition_count, 0);
        assert_eq!(output.facts().type_reference_count, 0);
        assert_eq!(output.facts().allocation_requests_upper_bound, 0);
        assert_eq!(output.facts().request_bytes_upper_bound, 0);
    });
}

#[test]
fn aggregate_materialization_original_control_success_and_ordinary_all_prefixes() {
    let raw = [raw_aggregate(
        0,
        wire::aggregate_phase::Kind::Single(Empty {}),
    )];
    for ordinary in [false, true] {
        prefixes(
            |control, stop| {
                with_receivers(control, &raw, false, |headers, functions| {
                    control.arm(stop);
                    let source = if ordinary { 0 } else { SOURCE };
                    let output = materialize_aggregate_bindings(
                        prepare_aggregate_bindings_materialization(
                            headers,
                            functions,
                            source,
                            limits(),
                        )?,
                    )?;
                    assert!(output.definitions()[0].1.function.legacy_metadata.is_none());
                    Ok(())
                })
            },
            !ordinary,
        );
    }
    // A known numeric refusal precedes any later checkpoint. This is not an
    // ordinary source-floor failure and receives no replacement footer cause.
    for cause in CAUSES {
        let control = Control::default();
        with_receivers(&control, &raw, false, |headers, functions| {
            control.arm(Some((1, cause)));
            let mut l = limits();
            l.max_definitions = 0;
            assert!(matches!(
                prepare_aggregate_bindings_materialization(headers, functions, SOURCE, l),
                Err(Error::Control(CompileControlError::ResourceExhausted))
            ));
            assert_eq!(control.trace(), [0]);
        });
    }
}

#[test]
fn aggregate_materialization_wide_actual_320_arguments_and_consumed_emit_prefixes() {
    let raw = [wire::AggregateBindingDefinition {
        logical_argument_count: 320,
        ..raw_aggregate(u32::MAX, wire::aggregate_phase::Kind::Final(Empty {}))
    }];
    let baseline = Control::default();
    let prepare_trace = with_receivers(&baseline, &raw, true, |headers, functions| {
        baseline.arm(None);
        let prepared =
            prepare_aggregate_bindings_materialization(headers, functions, SOURCE, limits())
                .unwrap();
        assert_eq!(prepared.facts().type_reference_count, 322);
        baseline.trace()
    });
    assert!(prepare_trace.contains(&256));
    for at in (0..prepare_trace.len())
        .filter(|at| *at == 0 || *at + 1 == prepare_trace.len() || prepare_trace[*at] == 256)
    {
        for cause in CAUSES {
            let control = Control::default();
            with_receivers(&control, &raw, true, |headers, functions| {
                control.arm(Some((at, cause.clone())));
                assert!(
                    matches!(prepare_aggregate_bindings_materialization(headers,functions,SOURCE,limits()),Err(Error::Control(actual)) if actual==cause)
                );
                assert_eq!(control.trace(), prepare_trace[..=at]);
            });
        }
    }
    let baseline = Control::default();
    let emit_trace = with_receivers(&baseline, &raw, true, |headers, functions| {
        let prepared =
            prepare_aggregate_bindings_materialization(headers, functions, SOURCE, limits())
                .unwrap();
        baseline.arm(None);
        let output = materialize_aggregate_bindings(prepared).unwrap();
        assert_eq!(output.definitions()[0].1.function.argument_types.len(), 320);
        for argument in &output.definitions()[0].1.function.argument_types {
            assert_eq!(
                argument,
                &FunctionArgumentType::Value(FunctionValueType::new(DataType::Int64, false))
            );
        }
        assert!(output.definitions()[0].1.function.legacy_metadata.is_none());
        baseline.trace()
    });
    // Clone/reserve calls legitimately flush frequently. Sample actual entry,
    // interior and tail without asserting an opaque emit quantum of 256.
    for at in [0, emit_trace.len() / 2, emit_trace.len() - 1] {
        for cause in CAUSES {
            let control = Control::default();
            with_receivers(&control, &raw, true, |headers, functions| {
                let prepared = prepare_aggregate_bindings_materialization(
                    headers,
                    functions,
                    SOURCE,
                    limits(),
                )
                .unwrap();
                control.arm(Some((at, cause.clone())));
                assert!(
                    matches!(materialize_aggregate_bindings(prepared),Err(Error::Control(actual)) if actual==cause)
                );
                assert_eq!(control.trace(), emit_trace[..=at]);
            });
        }
    }
}

#[test]
fn logical_aggregate_types_keep_actual_source_encoding_and_attrs_separate() {
    use novarocks_scalar_types::{
        ValueKind, ValueLayout, ValueTypeError, ValueTypeRef, ValueTypeStorageLifetime,
        value_layout_matches_carrier_observed,
    };
    let carrier = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
    let source = Arc::new(
        Field::new("source-column", carrier.clone(), true).with_metadata(HashMap::from([
            ("nr_logical_type".to_owned(), "json".to_owned()),
            ("provider.opaque".to_owned(), "original".to_owned()),
        ])),
    );
    let pure = ValueTypeStorageLifetime::pure();
    // This explicit String author does not interpret either opaque source key.
    let logical = FunctionValueType::try_from_value(
        ValueTypeRef::try_new(ValueKind::String, true, pure.clone()).unwrap(),
        ValueLayout::try_new(source.data_type(), pure).unwrap(),
    )
    .unwrap();
    let limits = TypeProjectionLimits {
        max_definitions: 32,
        max_expanded_nodes: 128,
        max_string_bytes: 4096,
    };
    let control = Control::default();
    let wire = encode_type_table(&[(7, logical.clone())], limits, &control).unwrap();
    let decoded = decode_type_table(&wire, limits, &control).unwrap();
    let actual = decoded.value_type(7).unwrap();
    assert_eq!(actual, &logical);
    assert_eq!(actual.data_type(), &DataType::Utf8);
    assert_eq!(actual.logical_type(), ValueLogicalType::Physical);
    assert_eq!(source.data_type(), &carrier);
    assert_eq!(source.metadata()["nr_logical_type"], "json");
    assert_eq!(source.metadata()["provider.opaque"], "original");
    let matches = |carrier: &DataType| {
        value_layout_matches_carrier_observed(actual.typed_binding().layout(), carrier, |_| {
            Ok::<(), ValueTypeError>(())
        })
        .unwrap()
    };
    assert!(matches(source.data_type()));
    assert!(!matches(&DataType::Dictionary(
        Box::new(DataType::Int8),
        Box::new(DataType::LargeUtf8)
    )));
    // Logical String agrees, but offset width is a real physical binding fact.
    assert!(actual.same_semantics(&FunctionValueType::new(DataType::LargeUtf8, true)));
    assert_ne!(actual, &FunctionValueType::new(DataType::LargeUtf8, true));
}

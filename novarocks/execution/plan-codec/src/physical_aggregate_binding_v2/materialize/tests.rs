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

use super::*;
use crate::physical_aggregate_binding_v2::testkit::materialize::{
    AGGREGATE_SOURCE, FUNCTION_SOURCE, SOURCE, exact, limits, raw_aggregate, raw_function, under,
    with_receivers,
};
use crate::physical_binding_v2::{
    materialize_function_bindings, prepare_function_binding_headers,
    prepare_function_bindings_materialization, testkit::materialize::Control,
};
use arrow::datatypes::DataType;
use novarocks_proto::{physical_control_v2::Empty, physical_package_v2 as wire};
use novarocks_scalar_types::{FunctionArgumentType, ValueLogicalType};
use std::{alloc::Layout, sync::Arc};

#[test]
fn aggregate_materialization_full_lambda_nominal_metadata_and_dictionary_owned_copy() {
    let control = Control::default();
    let raw = [raw_aggregate(
        0,
        wire::aggregate_phase::Kind::Single(Empty {}),
    )];
    with_receivers(&control, &raw, false, |headers, functions| {
        let output = materialize_aggregate_bindings(
            prepare_aggregate_bindings_materialization(headers, functions, SOURCE, limits())
                .unwrap(),
        )
        .unwrap();
        assert!(std::ptr::eq(output.headers(), headers));
        assert!(std::ptr::eq(output.functions(), functions));
        let binding = &output.definitions()[0].1;
        let FunctionArgumentType::Lambda {
            parameter_types,
            result_type,
        } = &binding.function.argument_types[1]
        else {
            panic!("Lambda")
        };
        assert_eq!(
            parameter_types[0],
            FunctionValueType::new(DataType::Int64, false)
        );
        assert_eq!(result_type.logical_type(), ValueLogicalType::LargeInt);
        assert_eq!(result_type.data_type(), &DataType::FixedSizeBinary(16));
        assert!(!result_type.nullable());
        let DataType::Struct(fields) = &parameter_types[1].data_type() else {
            panic!("Struct")
        };
        let DataType::Struct(original) = &headers
            .functions()
            .type_table()
            .value_type(u32::MAX)
            .unwrap()
            .data_type()
        else {
            panic!("original Struct")
        };
        assert!(Arc::ptr_eq(&fields[0], &original[0]));
        assert_eq!(fields[0].name(), "authored-name");
        assert!(fields[0].is_nullable());
        assert!(fields[0].metadata().as_arc().is_none());
        let original = headers.functions().type_table().value_type(8).unwrap();
        assert_eq!(
            binding.merge_state.as_ref().unwrap().intermediate_type,
            *original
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
                .value_type()
                .shares_storage(original.value_type())
        );
        assert!(std::ptr::eq(
            binding
                .merge_state
                .as_ref()
                .unwrap()
                .intermediate_type
                .data_type(),
            original.data_type()
        ));
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        assert!(std::ptr::eq(
            output.definition_observed(0, &mut work).unwrap().unwrap(),
            binding
        ));
        assert!(
            output
                .definition_observed(u32::MAX, &mut work)
                .unwrap()
                .is_none()
        );
        work.finish().unwrap();
        let foreign = Control::default();
        let mut work = CompileCheckpoints::try_new(&foreign, CompilePhase::Decode).unwrap();
        assert!(matches!(
            output.definition_observed(0, &mut work),
            Err(Error::InvalidShape(
                "materialized aggregate lookup has a different original control"
            ))
        ));
        work.finish().unwrap();
    });
}

#[test]
fn aggregate_materialization_requests_have_independent_layout_and_retained_oracles() {
    let control = Control::default();
    let raw = [raw_aggregate(
        0,
        wire::aggregate_phase::Kind::Single(Empty {}),
    )];
    with_receivers(&control, &raw, false, |headers, functions| {
        let prepared =
            prepare_aggregate_bindings_materialization(headers, functions, SOURCE, limits())
                .unwrap();
        let facts = *prepared.facts();
        let retained = Layout::array::<(u32, AggregateBinding)>(1).unwrap().size()
            + "test/aggregate/state-v1".len();
        // Only the outer Vec/Box and newly decoded state text/identity owner
        // are constructed. The exact function/type signature is shared.
        let requested = 2 * Layout::array::<(u32, AggregateBinding)>(1).unwrap().size()
            + "test/aggregate/state-v1".len()
            + novarocks_scalar_types::AggregateStateFormatId::storage_allocation_layout()
                .unwrap()
                .size();
        assert_eq!(facts.definition_count, 1);
        assert_eq!(facts.type_reference_count, 6);
        assert_eq!(facts.allocation_requests_upper_bound, 4);
        assert_eq!(facts.request_bytes_upper_bound, requested);
        assert_eq!(
            facts.coexisting_source_and_request_bytes_upper_bound,
            SOURCE + requested
        );
        // This explicit pure test author observes the real construction body;
        // it neither grants BE memory nor synthesizes source provenance.
        let mut layouts = Vec::new();
        let mut request = |layout| {
            layouts.push(layout);
            Ok::<(), std::convert::Infallible>(())
        };
        let mut opaque = |_| -> Result<(), std::convert::Infallible> {
            panic!("this author uses only actual known layouts")
        };
        let mut creation = novarocks_scalar_types::ValueSchemaCreation::new(
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            &mut request,
            &mut opaque,
        );
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        let output =
            materialize_aggregate_bindings_with_creator_in(prepared, &mut creation, &mut work)
                .unwrap();
        work.finish().unwrap();
        drop(creation);
        assert_eq!(
            layouts,
            [
                Layout::array::<(u32, AggregateBinding)>(1).unwrap(),
                Layout::array::<u8>("test/aggregate/state-v1".len()).unwrap(),
                novarocks_scalar_types::AggregateStateFormatId::storage_allocation_layout()
                    .unwrap(),
            ]
        );
        // Vec-to-Box shrink may request the same outer layout once more. The
        // original four-request upper covers it, without billing shared types.
        assert_eq!(
            requested,
            layouts.iter().map(Layout::size).sum::<usize>()
                + Layout::array::<(u32, AggregateBinding)>(1).unwrap().size()
        );
        let original_function = match &functions.definitions()[0].1 {
            crate::physical_binding_v2::MaterializedFunctionBinding::Scalar(value) => value,
            _ => panic!("aggregate scalar signature"),
        };
        assert!(std::ptr::eq(
            output.definitions()[0].1.function.argument_types.as_ptr(),
            original_function.argument_types.as_ptr()
        ));
        assert_eq!(
            output.retained_output_floor().unwrap(),
            size_of::<MaterializedAggregateBindings<'_, '_, '_>>() + retained
        );
        assert_eq!(
            output.retained_invoice_floor().unwrap(),
            SOURCE + size_of::<MaterializedAggregateBindings<'_, '_, '_>>() + retained
        );
        assert!(requested > retained);
    });
}

#[test]
fn aggregate_materialization_six_axes_source_floor_and_foreign_equal_namespace_refuse() {
    let control = Control::default();
    let raw = [raw_aggregate(
        0,
        wire::aggregate_phase::Kind::Single(Empty {}),
    )];
    with_receivers(&control, &raw, false, |headers, functions| {
        let baseline =
            prepare_aggregate_bindings_materialization(headers, functions, SOURCE, limits())
                .unwrap();
        let facts = *baseline.facts();
        materialize_aggregate_bindings(baseline).unwrap();
        materialize_aggregate_bindings(
            prepare_aggregate_bindings_materialization(headers, functions, SOURCE, exact(facts))
                .unwrap(),
        )
        .unwrap();
        for axis in 0..6 {
            assert!(
                matches!(
                    prepare_aggregate_bindings_materialization(
                        headers,
                        functions,
                        SOURCE,
                        under(exact(facts), axis)
                    ),
                    Err(Error::Control(CompileControlError::ResourceExhausted))
                ),
                "axis {axis}"
            );
        }
        let known =
            headers.retained_invoice_floor().unwrap() + functions.retained_output_floor().unwrap();
        assert!(
            prepare_aggregate_bindings_materialization(headers, functions, known, limits()).is_ok()
        );
        assert!(matches!(
            prepare_aggregate_bindings_materialization(headers, functions, known - 1, limits()),
            Err(Error::InvalidShape(_))
        ));
        let definitions = [raw_function(false)];
        let foreign = prepare_function_binding_headers(
            &definitions,
            headers.functions().type_table(),
            FUNCTION_SOURCE,
            limits(),
            &control,
        )
        .unwrap();
        let foreign = materialize_function_bindings(
            prepare_function_bindings_materialization(&foreign, AGGREGATE_SOURCE, limits())
                .unwrap(),
        )
        .unwrap();
        assert!(matches!(
            prepare_aggregate_bindings_materialization(headers, &foreign, SOURCE, limits()),
            Err(Error::InvalidShape(
                "aggregate materialization has a different original function namespace"
            ))
        ));
    });
}

mod owner;

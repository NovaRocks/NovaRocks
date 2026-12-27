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

use super::testkit::encode::{Control, SOURCE, aggregate, function, limits, values};
use super::*;
use crate::{
    physical_binding_v2::{
        ArgumentTypeIds, BindingSource, FunctionBindingInput, ResultTypeIds,
        encode_function_bindings, testkit::type_limits,
    },
    physical_type_v2::encode_type_table_sources,
};

#[test]
fn aggregate_emission_preserves_all_phases_sparse_ids_and_original_source_loans() {
    let values = values();
    let types =
        encode_type_table_sources(&values, &[], type_limits(), &Control::default()).unwrap();
    let function = function(&values[0].1);
    let args = [ArgumentTypeIds::Value(0)];
    let functions_input = [FunctionBindingInput {
        id: u32::MAX,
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
    let phases = [
        AggregatePhase::Single,
        AggregatePhase::Partial,
        AggregatePhase::Intermediate,
        AggregatePhase::Final,
    ];
    let mut sources = phases.map(|phase| aggregate(&function, &values[1].1, phase));
    for source in sources.iter_mut().skip(1).step_by(2) {
        source.merge_state.as_mut().unwrap().state_argument_contract =
            AggregateStateArgumentContract::ValueRootNullabilityIndependent;
    }
    let inputs = [0, 1, 2, u32::MAX]
        .into_iter()
        .zip(&sources)
        .map(|(id, source)| AggregateBindingInput {
            id,
            source,
            function_binding_id: u32::MAX,
            intermediate_value_type_id: Some(u32::MAX),
        })
        .collect::<Vec<_>>();
    let encoded = encode_aggregate_bindings(
        &types,
        &functions,
        &inputs,
        SOURCE,
        limits(),
        &Control::default(),
    )
    .unwrap();
    let kinds = [
        wire::aggregate_phase::Kind::Single(physical_control_v2::Empty {}),
        wire::aggregate_phase::Kind::Partial(physical_control_v2::Empty {}),
        wire::aggregate_phase::Kind::Intermediate(physical_control_v2::Empty {}),
        wire::aggregate_phase::Kind::Final(physical_control_v2::Empty {}),
    ];
    for (ordinal, ((definition, input), kind)) in
        encoded.as_wire().iter().zip(&inputs).zip(kinds).enumerate()
    {
        assert_eq!(
            *definition,
            wire::AggregateBindingDefinition {
                state_capability: wire::AggregateStateCapability::Mergeable as i32,
                state_interpretation: None,
                id: input.id,
                function_binding_id: Some(u32::MAX),
                phase: Some(wire::AggregatePhase { kind: Some(kind) }),
                logical_argument_count: 1,
                intermediate_value_type_id: Some(u32::MAX),
                state_format: "test/state-identity-v1".into(),
                state_argument_contract: if ordinal % 2 == 0 { 1 } else { 2 },
            }
        );
    }
    assert_eq!(encoded.source_counts(), 4);
    assert!(std::ptr::eq(encoded.type_sources(), &types));
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    assert!(std::ptr::eq(
        encoded
            .binding_observed(u32::MAX, &mut work)
            .unwrap()
            .unwrap(),
        &sources[3]
    ));
    assert!(encoded.binding_observed(8, &mut work).unwrap().is_none());
    work.finish().unwrap();
    assert_eq!(encoded.into_wire().len(), 4);
}

#[test]
fn aggregate_exact_resource_envelopes_and_checked_arithmetic_refuse_underbounds() {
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
    let inputs = [AggregateBindingInput {
        id: 0,
        source: &source,
        function_binding_id: 0,
        intermediate_value_type_id: Some(u32::MAX),
    }];
    let facts = *encode_aggregate_bindings(
        &types,
        &functions,
        &inputs,
        SOURCE,
        limits(),
        &Control::default(),
    )
    .unwrap()
    .facts();
    let exact = BindingProjectionLimits {
        max_definitions: facts.definition_count,
        max_type_references: facts.type_reference_count,
        max_request_bytes: facts.request_bytes_upper_bound,
        max_allocation_requests: facts.allocation_requests_upper_bound,
        max_coexisting_source_and_request_bytes: facts
            .coexisting_source_and_request_bytes_upper_bound,
        max_work: facts.cumulative_work_upper_bound,
    };
    assert!(
        encode_aggregate_bindings(
            &types,
            &functions,
            &inputs,
            SOURCE,
            exact,
            &Control::default()
        )
        .is_ok()
    );
    for cap in [
        BindingProjectionLimits {
            max_definitions: 0,
            ..exact
        },
        BindingProjectionLimits {
            max_type_references: 0,
            ..exact
        },
        BindingProjectionLimits {
            max_request_bytes: exact.max_request_bytes - 1,
            ..exact
        },
        BindingProjectionLimits {
            max_allocation_requests: exact.max_allocation_requests - 1,
            ..exact
        },
        BindingProjectionLimits {
            max_coexisting_source_and_request_bytes: exact.max_coexisting_source_and_request_bytes
                - 1,
            ..exact
        },
        BindingProjectionLimits {
            max_work: exact.max_work - 1,
            ..exact
        },
    ] {
        assert!(
            encode_aggregate_bindings(
                &types,
                &functions,
                &inputs,
                SOURCE,
                cap,
                &Control::default()
            )
            .is_err()
        );
    }
    assert!(
        encode_aggregate_bindings(
            &types,
            &functions,
            &inputs,
            0,
            limits(),
            &Control::default()
        )
        .is_err()
    );
    assert!(add(usize::MAX, 1).is_err());
    assert!(bytes::<[u8; 2]>(usize::MAX).is_err());
    assert!(bytes::<wire::AggregateBindingDefinition>(usize::MAX).is_err());
}

#[test]
fn aggregate_source_identity_uses_original_pointer_and_first_sparse_alias() {
    let values = values();
    let control = Control::default();
    let types = encode_type_table_sources(&values, &[], type_limits(), &control).unwrap();
    let function = function(&values[0].1);
    let args = [ArgumentTypeIds::Value(0)];
    let function_inputs = [FunctionBindingInput {
        id: 0,
        source: BindingSource::Scalar(&function),
        arguments: &args,
        result: ResultTypeIds::Scalar(0),
    }];
    let functions =
        encode_function_bindings(&types, &function_inputs, SOURCE, limits(), &control).unwrap();
    let source = aggregate(&function, &values[1].1, AggregatePhase::Single);
    let inputs = [0, u32::MAX].map(|id| AggregateBindingInput {
        id,
        source: &source,
        function_binding_id: 0,
        intermediate_value_type_id: Some(u32::MAX),
    });
    let encoded =
        encode_aggregate_bindings(&types, &functions, &inputs, SOURCE, limits(), &control).unwrap();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    assert_eq!(encoded.source_id_observed(&source, &mut work).unwrap(), 0);
    let foreign = source.clone();
    assert!(matches!(
        encoded.source_id_observed(&foreign, &mut work),
        Err(BindingCodecError::InvalidShape(
            "aggregate signature is not an original emitted source"
        ))
    ));
    work.finish().unwrap();
}

mod state_interpretation;

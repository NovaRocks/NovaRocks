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

use crate::physical_aggregate_binding_v2::{
    self as aggregate, PreparedAggregateBindingHeaders, materialize_aggregate_bindings,
    prepare_aggregate_binding_headers, prepare_aggregate_bindings_materialization,
};
use crate::physical_binding_v2::{
    ArgumentTypeIds, BindingCodecError as Error, BindingProjectionFacts, BindingProjectionLimits,
    BindingSource, EncodedFunctionBindings, FunctionBindingInput, MaterializedFunctionBindings,
    ResultTypeIds, encode_function_bindings, materialize_function_bindings,
    prepare_function_binding_headers, prepare_function_bindings_materialization,
    testkit::{
        materialize::{Control, value},
        type_limits,
    },
};
use crate::physical_type_v2::{
    DecodedTypeTable, EncodedTypeTable, decode_type_table, encode_type_table,
    encode_type_table_sources,
};
use arrow::datatypes::{DataType, Field};
use novarocks_proto::{physical_control_v2::Empty, physical_package_v2 as wire};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, FunctionValueType, ValueLogicalType,
};
use std::{collections::HashMap, sync::Arc};

pub const FUNCTION_SOURCE: usize = 128 * 1024;
pub const AGGREGATE_SOURCE: usize = 256 * 1024;
pub const SOURCE: usize = 1024 * 1024;

pub fn limits() -> BindingProjectionLimits {
    BindingProjectionLimits {
        max_definitions: 1024,
        max_type_references: 8192,
        max_request_bytes: 8 * 1024 * 1024,
        max_allocation_requests: 8192,
        max_coexisting_source_and_request_bytes: 16 * 1024 * 1024,
        max_work: 1024 * 1024 * 1024,
    }
}

pub fn types(control: &Control) -> DecodedTypeTable {
    let field = Arc::new(
        Field::new("authored-name", DataType::Int32, true)
            .with_metadata(HashMap::from([("original".into(), "metadata".into())])),
    );
    let originals = [
        (0, FunctionValueType::new(DataType::Int64, false)),
        (
            u32::MAX,
            FunctionValueType::new(DataType::Struct(vec![field.clone()].into()), true),
        ),
        (
            8,
            FunctionValueType::new(
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                true,
            ),
        ),
        (
            9,
            FunctionValueType::try_with_logical_type(
                DataType::FixedSizeBinary(16),
                false,
                ValueLogicalType::LargeInt,
            )
            .unwrap(),
        ),
    ];
    assert_eq!(field.metadata()["original"], "metadata");
    let limits = type_limits();
    let raw = encode_type_table(&originals, limits, control).unwrap();
    decode_type_table(&raw, limits, control).unwrap()
}

pub fn raw_function(wide: bool) -> wire::FunctionBindingDefinition {
    // A complete static signature fixture, not a claim that an installed
    // aggregate accepts Lambda. Receiving signatures remain owner-neutral.
    wire::FunctionBindingDefinition {
        id: u32::MAX,
        function_id: "test/aggregate".into(),
        overload_id: "test/aggregate/overload".into(),
        kind: wire::FunctionKind::Aggregate as i32,
        arguments: if wide {
            vec![value(0); 320]
        } else {
            vec![
                value(8),
                wire::FunctionArgumentType {
                    kind: Some(wire::function_argument_type::Kind::Lambda(
                        wire::LambdaArgumentType {
                            parameter_value_type_ids: vec![0, u32::MAX],
                            result_value_type_id: Some(9),
                        },
                    )),
                },
            ]
        },
        result: Some(wire::function_binding_definition::Result::ScalarValueTypeId(0)),
    }
}

pub fn raw_aggregate(
    id: u32,
    phase: wire::aggregate_phase::Kind,
) -> wire::AggregateBindingDefinition {
    wire::AggregateBindingDefinition {
        state_capability: wire::AggregateStateCapability::Mergeable as i32,
        state_interpretation: None,
        id,
        function_binding_id: Some(u32::MAX),
        phase: Some(wire::AggregatePhase { kind: Some(phase) }),
        logical_argument_count: 2,
        intermediate_value_type_id: Some(8),
        state_format: "test/aggregate/state-v1".into(),
        state_argument_contract:
            novarocks_proto::common::AggregateStateArgumentContract::ExactSignature as i32,
    }
}

pub fn four_phases() -> Vec<wire::AggregateBindingDefinition> {
    let mut independent = raw_aggregate(0, wire::aggregate_phase::Kind::Partial(Empty {}));
    independent.state_argument_contract =
        novarocks_proto::common::AggregateStateArgumentContract::ValueRootNullabilityIndependent
            as i32;
    vec![
        raw_aggregate(u32::MAX, wire::aggregate_phase::Kind::Final(Empty {})),
        independent,
        raw_aggregate(9, wire::aggregate_phase::Kind::Single(Empty {})),
        raw_aggregate(7, wire::aggregate_phase::Kind::Intermediate(Empty {})),
    ]
}

pub fn with_receivers<T>(
    control: &Control,
    raw: &[wire::AggregateBindingDefinition],
    wide: bool,
    call: impl FnOnce(
        &PreparedAggregateBindingHeaders<'_, '_>,
        &MaterializedFunctionBindings<'_, '_>,
    ) -> T,
) -> T {
    let types = types(control);
    let definitions = [raw_function(wide)];
    let functions =
        prepare_function_binding_headers(&definitions, &types, FUNCTION_SOURCE, limits(), control)
            .unwrap();
    let owned = materialize_function_bindings(
        prepare_function_bindings_materialization(&functions, AGGREGATE_SOURCE, limits()).unwrap(),
    )
    .unwrap();
    let headers =
        prepare_aggregate_binding_headers(raw, &functions, AGGREGATE_SOURCE, limits()).unwrap();
    call(&headers, &owned)
}

pub fn exact(f: BindingProjectionFacts) -> BindingProjectionLimits {
    BindingProjectionLimits {
        max_definitions: f.definition_count,
        max_type_references: f.type_reference_count,
        max_request_bytes: f.request_bytes_upper_bound,
        max_allocation_requests: f.allocation_requests_upper_bound,
        max_coexisting_source_and_request_bytes: f.coexisting_source_and_request_bytes_upper_bound,
        max_work: f.cumulative_work_upper_bound,
    }
}

pub fn under(mut l: BindingProjectionLimits, axis: usize) -> BindingProjectionLimits {
    match axis {
        0 => l.max_definitions -= 1,
        1 => l.max_type_references -= 1,
        2 => l.max_request_bytes -= 1,
        3 => l.max_allocation_requests -= 1,
        4 => l.max_coexisting_source_and_request_bytes -= 1,
        5 => l.max_work -= 1,
        _ => unreachable!(),
    }
    l
}

pub fn materialize_in<'a, 'b, 'c>(
    headers: &'a PreparedAggregateBindingHeaders<'b, 'c>,
    functions: &'a MaterializedFunctionBindings<'b, 'c>,
    caps: BindingProjectionLimits,
    admit: &mut impl FnMut(&BindingProjectionFacts) -> Result<(), CompileControlError>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<aggregate::MaterializedAggregateBindings<'a, 'b, 'c>, Error> {
    let prepared = aggregate::prepare_aggregate_bindings_materialization_in(
        headers, functions, SOURCE, caps, admit, work,
    )?;
    aggregate::materialize_aggregate_bindings_in(prepared, admit, work)
}

pub fn with_sender<T>(
    control: &Control,
    call: impl FnOnce(
        &EncodedTypeTable<'_>,
        &EncodedFunctionBindings<'_, '_>,
        &[aggregate::AggregateBindingInput<'_>],
    ) -> T,
) -> T {
    let raw = four_phases();
    with_receivers(control, &raw, false, |headers, functions| {
        let originals = materialize_aggregate_bindings(
            prepare_aggregate_bindings_materialization(headers, functions, SOURCE, limits())
                .unwrap(),
        )
        .unwrap();
        // These are genuine owned receiving signatures. This fixture proves
        // representation and source loans, not phase closure or an installed owner.
        let values = [0, 8, 9, u32::MAX].map(|id| {
            (
                id,
                headers
                    .functions()
                    .type_table()
                    .value_type(id)
                    .unwrap()
                    .clone(),
            )
        });
        let types = encode_type_table_sources(&values, &[], type_limits(), control).unwrap();
        let params = [0, u32::MAX];
        let args = [
            ArgumentTypeIds::Value(8),
            ArgumentTypeIds::Lambda {
                parameters: &params,
                result: 9,
            },
        ];
        let function_inputs = [FunctionBindingInput {
            id: u32::MAX,
            source: BindingSource::Scalar(&originals.definitions()[0].1.function),
            arguments: &args,
            result: ResultTypeIds::Scalar(0),
        }];
        let functions =
            encode_function_bindings(&types, &function_inputs, SOURCE, limits(), control).unwrap();
        let inputs = [1, 3, 2, 0].map(|at| aggregate::AggregateBindingInput {
            id: originals.definitions()[at].0,
            source: &originals.definitions()[at].1,
            function_binding_id: u32::MAX,
            intermediate_value_type_id: Some(8),
        });
        call(&types, &functions, &inputs)
    })
}

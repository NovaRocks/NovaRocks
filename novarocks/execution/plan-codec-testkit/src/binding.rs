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

use crate::Control;
use arrow::datatypes::{DataType, Field};
use novarocks_expression_types::BoundFunction;
use novarocks_physical_plan::BoundTableFunction;
use novarocks_plan_codec::host_projection_v2::{AdmissionRefusal, ProjectionFailure};
use novarocks_plan_codec::physical_binding_v2::{
    ArgumentTypeIds, BindingCodecError, BindingProjectionFacts, BindingProjectionLimits,
    BindingSource, FunctionBindingInput, ResultTypeIds, encode_function_bindings_in,
    encode_function_bindings_with_host_in,
};
use novarocks_plan_codec::physical_type_v2::{TypeProjectionLimits, encode_type_table_sources};
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, FunctionArgumentType, FunctionId, FunctionKind,
    FunctionOverloadId, FunctionValueType,
};
use std::sync::Arc;

fn limits() -> BindingProjectionLimits {
    BindingProjectionLimits {
        max_definitions: 64,
        max_type_references: 128,
        max_request_bytes: usize::MAX,
        max_allocation_requests: usize::MAX,
        max_coexisting_source_and_request_bytes: usize::MAX,
        max_work: usize::MAX,
    }
}
fn scalar(
    kind: FunctionKind,
    args: Vec<FunctionArgumentType>,
    result: FunctionValueType,
) -> BoundFunction {
    BoundFunction::from_exact_signature(
        FunctionId::try_new("fixture/exact").unwrap(),
        FunctionOverloadId::try_new("fixture/selected").unwrap(),
        kind,
        novarocks_scalar_types::FunctionArgumentTypes::from_pure_boxed(args.into_boxed_slice()),
        result,
    )
}

/// Original source constructors and original type sender; no name resolution or source inference.
pub fn workflow<H>(
    control: &Control,
    original: bool,
    bad_order: bool,
    admit: &mut impl FnMut(&BindingProjectionFacts) -> Result<(), AdmissionRefusal<H>>,
) -> Result<String, ProjectionFailure<BindingCodecError, H>> {
    let v = [
        (0, FunctionValueType::new(DataType::Int64, false)),
        (
            7,
            FunctionValueType::new(
                DataType::Struct(
                    vec![Arc::new(
                        Field::new("child", DataType::Utf8, true).with_metadata(
                            std::collections::HashMap::<String, String>::from([(
                                "original".into(),
                                "metadata".into(),
                            )]),
                        ),
                    )]
                    .into(),
                ),
                true,
            ),
        ),
        (
            u32::MAX,
            FunctionValueType::new(
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                true,
            ),
        ),
    ];
    let type_control = Control::new(None);
    let types = encode_type_table_sources(
        &v,
        &[],
        TypeProjectionLimits {
            max_definitions: 64,
            max_expanded_nodes: 128,
            max_string_bytes: 4096,
        },
        &type_control,
    )
    .unwrap();
    let scalar_binding = scalar(
        FunctionKind::Scalar,
        vec![FunctionArgumentType::Value(v[2].1.clone())],
        v[1].1.clone(),
    );
    let aggregate = scalar(
        FunctionKind::Aggregate,
        vec![FunctionArgumentType::Lambda {
            parameter_types: novarocks_scalar_types::FunctionParameterTypes::from_pure_boxed(
                Box::from([v[0].1.clone(), v[2].1.clone()]),
            ),
            result_type: v[1].1.clone(),
        }],
        v[0].1.clone(),
    );
    let window = scalar(FunctionKind::Window, vec![], v[0].1.clone());
    let table = BoundTableFunction::from_exact_signature(
        FunctionId::try_new("fixture/table").unwrap(),
        FunctionOverloadId::try_new("fixture/table-selected").unwrap(),
        novarocks_scalar_types::FunctionArgumentTypes::from_pure_boxed(Box::from([
            FunctionArgumentType::Value(v[0].1.clone()),
        ])),
        novarocks_scalar_types::FunctionParameterTypes::from_pure_boxed(Box::from([
            v[0].1.clone(),
            v[1].1.clone(),
        ])),
    );
    let scalar_args = [ArgumentTypeIds::Value(u32::MAX)];
    let lambda_params = [0, u32::MAX];
    let lambda_args = [ArgumentTypeIds::Lambda {
        parameters: &lambda_params,
        result: 7,
    }];
    let table_args = [ArgumentTypeIds::Value(0)];
    let relation = [0, 7];
    let inputs = [
        FunctionBindingInput {
            id: 0,
            source: BindingSource::Scalar(&scalar_binding),
            arguments: &scalar_args,
            result: ResultTypeIds::Scalar(7),
        },
        FunctionBindingInput {
            id: if bad_order { 0 } else { 9 },
            source: BindingSource::Scalar(&aggregate),
            arguments: &lambda_args,
            result: ResultTypeIds::Scalar(0),
        },
        FunctionBindingInput {
            id: 27,
            source: BindingSource::Scalar(&window),
            arguments: &[],
            result: ResultTypeIds::Scalar(0),
        },
        FunctionBindingInput {
            id: u32::MAX,
            source: BindingSource::Table(&table),
            arguments: &table_args,
            result: ResultTypeIds::Relation(&relation),
        },
    ];
    // Explicit finite fixture invoice, including aliasing backing; not a memory claim.
    let source = 512 * 1024;
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let encoded = if original {
        encode_function_bindings_in(
            &types,
            &inputs,
            source,
            limits(),
            &mut |_| Ok(()),
            &mut work,
        )
        .map_err(ProjectionFailure::Codec)?
    } else {
        encode_function_bindings_with_host_in(&types, &inputs, source, limits(), admit, &mut work)?
    };
    assert!(std::ptr::eq(
        encoded
            .scalar_binding_in(0, &mut |_| Ok(()), &mut work)?
            .unwrap(),
        &scalar_binding
    ));
    assert!(std::ptr::eq(
        encoded
            .table_binding_observed(u32::MAX, &mut work)?
            .unwrap(),
        &table
    ));
    work.finish()?;
    // Debug includes every protobuf field; this test has no independent serializer.
    Ok(format!("{:?}", encoded.as_wire()))
}

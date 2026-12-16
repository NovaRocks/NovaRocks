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

//! The original ordinary approx_distinct overload supplies the program.
//! The hidden input witness independently fixes the payload and accuracy.
use super::registration::MaintenanceScalar;
use arrow_schema::{DataType, Field};
use novarocks_functions::{
    authoring::{
        CompileCheckpoints, FunctionDependencies, FunctionDependency, ValueRelation, batch,
    },
    *,
};
use novarocks_scalar_types::PureCompileControl;
use std::sync::Arc;
mod evaluation;
use evaluation::{Finish, RequireBinary, Transition};

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use MvSketchKernel::*;
    macro_rules! register {
        ($variant:ident, $signature:literal, $body:expr) => {{
            MaintenanceScalar {
                name: $variant.name(),
                profile: "mv-trino-sketch-finish-v2",
                implementation: "selected-v2",
                signature: ValueRelation::Maintenance {
                    canonical: $signature,
                    result: |types, work| result_type($variant, types, work),
                    check_witness: Some(|request, work| {
                        work.step()?;
                        let args = $variant.ordinary_arguments(request)?;
                        approx_distinct_fixed_precision(args.len(), args.get(1))
                            .map_err(|_| no_match())?
                            .ok_or_else(no_match)?;
                        Ok(())
                    }),
                },
                dependency: Some(FunctionDependency {
                    function: FunctionId::try_new("builtin.aggregate/approx_distinct/v1")
                        .expect("static approx_distinct identity"),
                    kind: FunctionKind::Aggregate,
                    overload: None,
                    arguments: |request| {
                        $variant
                            .ordinary_arguments(request)
                            .map_err(binding_failure)
                    },
                }),
                // A mismatched durable precision or payload is an invariant.
                invocation_data: false,
                body: batch(|contract, request, deps, control| {
                    let program = program($variant, contract, request, deps, control)?;
                    let accuracy = accuracy_bits($variant, request)?;
                    Ok(($body)(program, accuracy))
                }),
            }
            .register(builder)?;
        }};
    }
    register!(
        TrinoAppendApply,
        "(binary?,hll_delta,i64?,i64,i64?[,f64])->binary",
        |program, accuracy| Transition {
            program,
            accuracy,
            signed: false
        }
    );
    register!(
        TrinoSignedApply,
        "(binary?,hll_delta,i64?,i64,i64,i64?[,f64])->hll_delta",
        |program, accuracy| Transition {
            program,
            accuracy,
            signed: true
        }
    );
    register!(
        TrinoRequireBinary,
        "(binary?,i64?[,f64])->binary",
        |program, accuracy| RequireBinary { program, accuracy }
    );
    register!(
        TrinoFinish,
        "(binary,T?[,f64])->i64",
        |program, accuracy| Finish { program, accuracy }
    );
    Ok(())
}

fn result_type(
    variant: MvSketchKernel,
    types: &[FunctionValueType],
    work: &mut CompileCheckpoints<'_>,
) -> Result<FunctionValueType, FunctionBindingError> {
    // Reuse the layout projection at static admission. Only original requests
    // have a constant witness and run the separate precision check above.
    let mut arguments = Vec::with_capacity(types.len());
    for ty in types {
        work.step()?;
        arguments.push(FunctionArgument::Value {
            value_type: ty.clone(),
            constant: None,
        });
    }
    let args = variant.ordinary_arguments(FunctionBindingRequest {
        arguments: &arguments,
        logical_argument_count: arguments.len(),
        expected_result_type: None,
    })?;
    let [FunctionArgument::Value { value_type, .. }, rest @ ..] = args else {
        return Err(no_match());
    };
    if !rest.is_empty()
        && !matches!(rest, [FunctionArgument::Value{value_type,..}] if physical(value_type,&DataType::Float64,false))
    {
        return Err(no_match());
    }
    if !AggregateSketchProgram::admits_input(value_type, work)? {
        return Err(no_match());
    }
    Ok(match variant {
        MvSketchKernel::TrinoSignedApply => signed_delta_type(),
        MvSketchKernel::TrinoFinish => FunctionValueType::new(DataType::Int64, false),
        MvSketchKernel::TrinoAppendApply | MvSketchKernel::TrinoRequireBinary => {
            FunctionValueType::new(DataType::BinaryView, false)
        }
        _ => return Err(no_match()),
    })
}

fn program(
    variant: MvSketchKernel,
    contract: &ScalarCallContract,
    request: FunctionBindingRequest<'_>,
    deps: &FunctionDependencies<'_>,
    control: &dyn PureCompileControl,
) -> Result<AggregateSketchProgram, KernelFailure> {
    let dependency = deps.get(0)?;
    if dependency.installation.implementation.abi != PureKernelAbi::AggregateV1 {
        return Err(invalid(
            "ordinary approx_distinct has a foreign installed ABI",
        ));
    }
    let maintenance = AggregateMaintenanceContract::for_binding(
        &dependency.binding,
        false,
        contract.decimal_overflow_policy(),
        variant
            .selected_accuracy(request)
            .map_err(binding_failure)?,
    )
    .map_err(|_| invalid("ordinary approx_distinct has no exact selected sketch contract"))?;
    if maintenance.admission() != AggregateMaintenanceAdmission::Supported
        || !physical(maintenance.result(), &DataType::Int64, false)
    {
        return Err(invalid(
            "ordinary approx_distinct cannot finish the persistent sketch",
        ));
    }
    maintenance.sketch_program(control)
}

fn physical(value: &FunctionValueType, data_type: &DataType, nullable: bool) -> bool {
    value.data_type() == data_type
        && value.logical_type() == ValueLogicalType::Physical
        && value.nullable() == nullable
}

fn signed_delta_type() -> FunctionValueType {
    FunctionValueType::new(
        DataType::Struct(
            [
                Arc::new(Field::new("_sketch", DataType::BinaryView, false)),
                Arc::new(Field::new("_needs_repair", DataType::Boolean, false)),
            ]
            .into(),
        ),
        false,
    )
}

fn no_match() -> FunctionBindingError {
    FunctionBindingError::NoMatchingOverload
}

fn binding_failure(error: FunctionBindingError) -> KernelFailure {
    match error {
        FunctionBindingError::Control(error) => compile_failure(error),
        _ => invalid("MV sketch does not bind the exact installed aggregate"),
    }
}

fn accuracy_bits(
    variant: MvSketchKernel,
    request: FunctionBindingRequest<'_>,
) -> Result<Option<u64>, KernelFailure> {
    match variant
        .selected_accuracy(request)
        .map_err(binding_failure)?
    {
        None => Ok(None),
        Some(FunctionArgument::Value {
            constant: Some(constant),
            ..
        }) => constant
            .try_f64_bits()
            .map_err(|_| invalid("MV sketch accuracy has a foreign constant carrier"))?
            .map(Some)
            .ok_or_else(|| invalid("MV sketch accuracy is unexpectedly NULL")),
        _ => Err(invalid(
            "MV sketch accuracy is not the selected fixed constant",
        )),
    }
}

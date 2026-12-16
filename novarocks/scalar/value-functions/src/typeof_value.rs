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

use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError, FunctionVisibility, KernelFailure, PureImplementationId,
    ScalarCallContract,
    authoring::{
        CompileCheckpoints, FunctionNullBehavior, PureCompileControl, ScalarImplementation,
        ScalarOverload, ScalarResultType, Signature, TypeSpec,
        row::{
            RowFailure, RowFunction, RowKernelFactory, RowResult, RowWork, Text, TextPreflight,
            TextWriter, Value, ValueRef,
        },
        write_type_name,
    },
};
use novarocks_scalar_types::CompilePhase;

pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    super::register(
        builder,
        "typeof",
        FunctionVisibility::Public,
        vec![ScalarOverload {
            dependencies: Vec::new(),
            may_raise_invocation_data: false,
            signature: Signature::new(vec![TypeSpec::AnyType], TypeSpec::Utf8),
            effects: super::effects(
                FunctionNullBehavior::CalledOnNull,
                FunctionIntrinsicRowError::NoRowError,
            ),
            implementation_id: PureImplementationId::try_new("builtin.scalar/typeof/selected-v1")?,
            support_version: "scalar-rows-profile-v1",
            result_type: Some(|_, _, _| Ok(ScalarResultType::Declared { nullable: false })),
            static_row_error: None,
            refine_effects: None,
            implementation: ScalarImplementation::Row(RowKernelFactory::new(TypeOf)),
        }],
    )
}

struct TypeOf;

impl RowFunction for TypeOf {
    type Inputs = ValueRef;
    type Output = Text;
    type State = String;
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Batch;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<String, KernelFailure> {
        let ty = contract
            .value_argument_types()
            .next()
            .ok_or_else(|| super::invalid("typeof requires a typed argument"))?;
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(KernelFailure::CompileControl)?;
        let mut name = String::new();
        write_type_name(ty.value_type(), &mut name, || work.step())
            .map_err(KernelFailure::CompileControl)?;
        work.finish().map_err(KernelFailure::CompileControl)?;
        Ok(name)
    }

    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        name: &String,
        _: Value<'batch, 'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        Ok(RowResult::Value(name.len()))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        name: &String,
        _: Value<'batch, 'row, 'control>,
        writer: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        writer.append(name)?;
        Ok(RowResult::Value(()))
    }
}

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

use std::cmp::Ordering;

use arrow_schema::DataType;
use novarocks_functions::{
    EngineFunctionCatalogBuilder, ExtremaOrder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError, FunctionVisibility, KernelFailure, PureImplementationId,
    ScalarCallContract,
    aggregate_scalar::ExtremaDirection,
    authoring::{
        CompileCheckpoints, FunctionNullBehavior, PureCompileControl, ScalarImplementation,
        ScalarOverload, ScalarResultType, Signature, TypeSpec,
        row::{
            RowFailure, RowFunction, RowKernelFactory, RowResult, RowWork, ValueRef, ValueWriter,
            Variadic, VariadicValues,
        },
    },
};
use novarocks_scalar_types::CompilePhase;

pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    for (name, direction) in [
        ("greatest", ExtremaDirection::Maximum),
        ("least", ExtremaDirection::Minimum),
    ] {
        super::register(
            builder,
            name,
            FunctionVisibility::Public,
            vec![ScalarOverload {
                dependencies: Vec::new(),
                may_raise_invocation_data: false,
                signature: Signature::variadic(vec![TypeSpec::Extrema("T")], TypeSpec::Any("T")),
                effects: super::effects(
                    FunctionNullBehavior::CalledOnNull,
                    FunctionIntrinsicRowError::NoRowError,
                ),
                implementation_id: PureImplementationId::try_new(format!(
                    "builtin.scalar/{name}/selected-v2"
                ))?,
                support_version: "scalar-extrema-profile-v1",
                result_type: Some(|arguments, _, work| {
                    for argument in arguments {
                        work.step()?;
                        if argument.nullable() || argument.data_type() == &DataType::Null {
                            return Ok(ScalarResultType::Declared { nullable: true });
                        }
                    }
                    Ok(ScalarResultType::Declared { nullable: false })
                }),
                static_row_error: None,
                refine_effects: None,
                implementation: ScalarImplementation::Row(RowKernelFactory::new(Extrema(
                    direction,
                ))),
            }],
        )?;
    }
    Ok(())
}

struct Extrema(ExtremaDirection);

impl RowFunction for Extrema {
    type Inputs = Variadic<ValueRef>;
    type Output = ValueRef;
    type State = ExtremaOrder;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<ExtremaOrder, KernelFailure> {
        let result = contract.result_type();
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(KernelFailure::CompileControl)?;
        let order = ExtremaOrder::prepare(result.value_type(), result.data_type(), || work.step())
            .map_err(KernelFailure::CompileControl)?;
        work.finish().map_err(KernelFailure::CompileControl)?;
        order.ok_or_else(|| super::invalid("extrema has no ordering for the frozen value domain"))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        order: &ExtremaOrder,
        values: VariadicValues<'batch, 'row, 'control>,
        writer: &mut ValueWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let preferred = match self.0 {
            ExtremaDirection::Maximum => Ordering::Greater,
            ExtremaDirection::Minimum => Ordering::Less,
        };
        let mut values = values.iter();
        let mut winner = values
            .next()
            .ok_or_else(|| super::invalid("extrema requires a value"))??;
        if winner.is_null() {
            return Ok(RowResult::Null);
        }
        for candidate in values {
            let candidate = candidate?;
            if candidate.is_null() {
                return Ok(RowResult::Null);
            }
            if candidate.compare_for_extrema(&winner, order, self.0)? == preferred {
                winner = candidate;
            }
        }
        writer.select(winner)?;
        Ok(RowResult::Value(()))
    }
}

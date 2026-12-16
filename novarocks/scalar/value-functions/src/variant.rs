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
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError, FunctionVisibility, KernelFailure, PureImplementationId,
    ScalarCallContract,
    authoring::{
        FunctionNullBehavior, PureCompileControl, ScalarImplementation, ScalarOverload,
        ScalarResultType, Signature, TypeSpec,
        row::{
            BigInt, Boolean, BorrowedText, RowFailure, RowFunction, RowKernelFactory, RowResult,
            RowWork, Variant, VariantWriter, kernel_reason,
        },
    },
    variant_value::{self, AccessError, Key},
};
use novarocks_scalar_types::OperatorFunction;

pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    super::register(
        builder,
        "variant_is_null",
        FunctionVisibility::Public,
        vec![ScalarOverload {
            dependencies: Vec::new(),
            may_raise_invocation_data: false,
            signature: Signature::new(vec![TypeSpec::Variant], TypeSpec::Boolean),
            effects: super::effects(
                FunctionNullBehavior::Strict,
                FunctionIntrinsicRowError::NoRowError,
            ),
            implementation_id: PureImplementationId::try_new(
                "builtin.scalar/variant_is_null/selected-v1",
            )?,
            support_version: "scalar-rows-profile-v1",
            result_type: Some(|arguments, _, _| {
                Ok(ScalarResultType::Declared {
                    nullable: arguments[0].nullable(),
                })
            }),
            static_row_error: None,
            refine_effects: None,
            implementation: ScalarImplementation::Row(RowKernelFactory::new(IsNull)),
        }],
    )?;
    let name = OperatorFunction::VariantSubscript.catalog_name();
    let implementation =
        PureImplementationId::try_new(format!("builtin.scalar/{name}/selected-v1"))?;
    let subscript = |key, result_type, body| ScalarOverload {
        dependencies: Vec::new(),
        may_raise_invocation_data: false,
        signature: Signature::new(vec![TypeSpec::Variant, key], TypeSpec::Variant),
        effects: super::effects(
            FunctionNullBehavior::Strict,
            FunctionIntrinsicRowError::MayRaise,
        ),
        implementation_id: implementation.clone(),
        support_version: "scalar-rows-profile-v1",
        result_type: Some(result_type),
        static_row_error: None,
        refine_effects: None,
        implementation: ScalarImplementation::Row(body),
    };
    super::register(
        builder,
        name,
        FunctionVisibility::Hidden,
        vec![
            subscript(
                TypeSpec::Utf8,
                |_, _, _| Ok(ScalarResultType::Declared { nullable: true }),
                RowKernelFactory::new(Field),
            ),
            subscript(
                TypeSpec::Int64,
                |arguments, _, _| {
                    Ok(ScalarResultType::Declared {
                        nullable: arguments[0].nullable() || arguments[1].nullable(),
                    })
                },
                RowKernelFactory::new(Index),
            ),
        ],
    )
}

struct IsNull;

impl RowFunction for IsNull {
    type Inputs = Variant;
    type Output = Boolean;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<&'batch [u8]>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<bool>, RowFailure> {
        match value {
            Some(bytes) => Ok(RowResult::Value(variant_value::is_null(bytes)?)),
            None => Ok(RowResult::Null),
        }
    }
}

struct Index;
struct Field;

impl RowFunction for Index {
    type Inputs = (Variant, BigInt);
    type Output = Variant;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (value, index): (Option<&'batch [u8]>, Option<i64>),
        writer: &mut VariantWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        subscript(value, index.map(Key::Index), writer, work)
    }
}

impl RowFunction for Field {
    type Inputs = (Variant, BorrowedText);
    type Output = Variant;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (value, field): (Option<&'batch [u8]>, Option<&'batch str>),
        writer: &mut VariantWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        subscript(value, field.map(Key::Field), writer, work)
    }
}

fn subscript(
    value: Option<&[u8]>,
    key: Option<Key<'_>>,
    writer: &mut VariantWriter<'_, '_>,
    work: &RowWork<'_>,
) -> Result<RowResult<()>, RowFailure> {
    let (Some(value), Some(key)) = (value, key) else {
        return Ok(RowResult::Null);
    };
    let child = variant_value::subscript(value, key, |bytes| work.charge(bytes.div_ceil(1024)))
        .map_err(|cause| match cause {
            AccessError::Outer(error) => RowFailure::Call(error),
            AccessError::Subscript(error) => work.diagnostic(
                DataFailureReason::Domain(kernel_reason::INVALID_FUNCTION_ARGUMENT),
                format_args!("{error}"),
            ),
        })?;
    let Some(child) = child else {
        return Ok(RowResult::Null);
    };
    for segment in child.segments() {
        writer.append(segment)?;
    }
    Ok(RowResult::Value(()))
}

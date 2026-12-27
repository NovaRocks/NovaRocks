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

//! Scalar functions on public digest values.

use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionBindingRequest,
    FunctionBundleContributor, FunctionCatalogError, FunctionFailureBehavior,
    FunctionIntrinsicRowError, FunctionValueType, FunctionVisibility, FunctionVolatility,
    KernelFailure, PureImplementationId, RowDataError, ScalarCallContract,
    authoring::{
        ArgumentControl, FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior,
        ObservableEffects, PureCompileControl, ScalarFunctionFacts, ScalarImplementation,
        ScalarOverload, ScalarPartialDefinition, ScalarResultType, Signature, TypeSpec,
        row::{
            BigInt, HyperLogLog, HyperLogLogWriter, RowFailure, RowFunction, RowKernelFactory,
            RowResult, RowWork, kernel_reason,
        },
    },
    public_hll::{EMPTY_DEFAULT, HllReadError, PublicHll},
};

macro_rules! digest_reader {
    () => {
        type State = ();
        const REQUIRES_SCRATCH_HOST: bool = true;

        fn prepare(
            &self,
            _: &ScalarCallContract,
            _: FunctionBindingRequest<'_>,
            _: &dyn PureCompileControl,
        ) -> Result<(), KernelFailure> {
            Ok(())
        }
    };
}

mod qdigest;
mod setdigest;
mod tdigest;

pub struct DigestFunctions;

impl FunctionBundleContributor for DigestFunctions {
    fn contribute(
        &self,
        builder: &mut EngineFunctionCatalogBuilder,
    ) -> Result<(), FunctionCatalogError> {
        register(
            builder,
            "empty_approx_set",
            Signature::new(vec![], TypeSpec::HyperLogLog),
            FunctionIntrinsicRowError::NoRowError,
            EmptyApproxSet,
        )?;
        register(
            builder,
            "cardinality",
            Signature::new(vec![TypeSpec::HyperLogLog], TypeSpec::Int64),
            FunctionIntrinsicRowError::MayRaise,
            Cardinality,
        )?;
        qdigest::register(builder)?;
        tdigest::register(builder)?;
        setdigest::register(builder)
    }
}

fn register(
    builder: &mut EngineFunctionCatalogBuilder,
    name: &'static str,
    signature: Signature,
    own_row_error: FunctionIntrinsicRowError,
    body: impl RowFunction,
) -> Result<(), FunctionCatalogError> {
    builder.register_partial_scalar(
        "digest-functions",
        ScalarPartialDefinition {
            facts: ScalarFunctionFacts {
                name,
                visibility: FunctionVisibility::Public,
                description: "",
            },
            overloads: vec![overload(
                name,
                "hyperloglog",
                signature,
                own_row_error,
                body,
            )?],
        },
    )
}

fn overload(
    name: &'static str,
    family: &'static str,
    signature: Signature,
    own_row_error: FunctionIntrinsicRowError,
    body: impl RowFunction,
) -> Result<ScalarOverload, FunctionCatalogError> {
    Ok(ScalarOverload {
        signature,
        effects: FunctionEffectDeclaration {
            value_stability: FunctionVolatility::Immutable,
            own_row_error,
            failure_behavior: FunctionFailureBehavior::Propagate,
            null_behavior: FunctionNullBehavior::Strict,
            argument_control: ArgumentControl::OrderedNull,
            instance_state: FunctionInstanceState::None,
            observable_effects: ObservableEffects::NONE,
            environment_dependencies: Box::new([]),
        },
        implementation_id: PureImplementationId::try_new(format!(
            "builtin.scalar/{name}/{family}-selected-v1"
        ))?,
        result_type: Some(|arguments, _, _| {
            Ok(ScalarResultType::Declared {
                nullable: arguments.iter().any(FunctionValueType::nullable),
            })
        }),
        static_row_error: None,
        preimage: None,
        refine_effects: None,
        dependencies: vec![],
        may_raise_invocation_data: false,
        implementation: ScalarImplementation::Row(RowKernelFactory::new(body)),
    })
}

struct EmptyApproxSet;

impl RowFunction for EmptyApproxSet {
    type Inputs = ();
    type Output = HyperLogLog;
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
        _: (),
        writer: &mut HyperLogLogWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        writer.append(&EMPTY_DEFAULT)?;
        Ok(RowResult::Value(()))
    }
}

struct Cardinality;

impl RowFunction for Cardinality {
    type Inputs = HyperLogLog;
    type Output = BigInt;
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
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<i64>, RowFailure> {
        let Some(bytes) = value else {
            return Ok(RowResult::Null);
        };
        match PublicHll::cardinality_bytes(bytes, |units| work.charge(units)) {
            Ok(count) => Ok(RowResult::Value(count)),
            Err(HllReadError::Invalid(message)) => {
                Err(RowFailure::Data(RowDataError::with_static_reason(
                    0,
                    DataFailureReason::Domain(kernel_reason::INVALID_HYPER_LOG_LOG),
                    message,
                )))
            }
            Err(HllReadError::Call(error)) => Err(RowFailure::Call(error)),
        }
    }
}

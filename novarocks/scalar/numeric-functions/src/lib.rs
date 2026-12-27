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

//! Builtin numeric scalar authors.

use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionBundleContributor,
    FunctionCatalogError, FunctionFailureBehavior, FunctionIntrinsicRowError, FunctionValueType,
    FunctionVisibility, FunctionVolatility, KernelFailure, PureImplementationId,
    ScalarCallContract,
    authoring::{
        ArgumentControl, FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior,
        ObservableEffects, PureCompileControl, ScalarFunctionFacts, ScalarImplementation,
        ScalarOverload, ScalarPartialDefinition, ScalarResultType, Signature, TypeSpec,
        row::{Double, RowFailure, RowFunction, RowKernelFactory, RowResult, RowWork},
    },
};

pub struct NumericFunctions;

impl FunctionBundleContributor for NumericFunctions {
    fn contribute(
        &self,
        builder: &mut EngineFunctionCatalogBuilder,
    ) -> Result<(), FunctionCatalogError> {
        for name in ["cosh", "sinh", "tanh"] {
            builder.register(novarocks_functions::authoring::unavailable_scalar(
                name,
                Signature::new(vec![TypeSpec::Float64], TypeSpec::Float64),
                FunctionEffectDeclaration {
                    value_stability: FunctionVolatility::Immutable,
                    own_row_error: FunctionIntrinsicRowError::NoRowError,
                    failure_behavior: FunctionFailureBehavior::Propagate,
                    null_behavior: FunctionNullBehavior::Strict,
                    argument_control: ArgumentControl::OrderedNull,
                    instance_state: FunctionInstanceState::None,
                    observable_effects: ObservableEffects::NONE,
                    environment_dependencies: Box::new([]),
                },
            )?)?;
            builder
                .register_name_diagnostic(name, novarocks_functions::NameDiagnostic::Unavailable)?;
        }
        for (name, body) in [
            ("atan2", BinaryMath::Atan2),
            ("power", BinaryMath::Power),
            ("pow", BinaryMath::Power),
        ] {
            let profile = Profile::new(name)?;
            profile.register(
                builder,
                FunctionVisibility::Public,
                vec![profile.overload(
                    vec![TypeSpec::Float64; 2],
                    TypeSpec::Float64,
                    FunctionIntrinsicRowError::NoRowError,
                    RowKernelFactory::new(body),
                )],
            )?;
        }
        contribute_ordinary(builder)?;
        arithmetic::contribute(builder)
    }
}

enum BinaryMath {
    Atan2,
    Power,
}

impl RowFunction for BinaryMath {
    type Inputs = (Double, Double);
    type Output = Double;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (left, right): (Option<f64>, Option<f64>),
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<f64>, RowFailure> {
        let Some((left, right)) = left.zip(right) else {
            return Ok(RowResult::Null);
        };
        let result = match self {
            Self::Atan2 => left.atan2(right),
            Self::Power if right.is_nan() || (left.abs() == 1.0 && right.is_infinite()) => f64::NAN,
            Self::Power => left.powf(right),
        };
        Ok(RowResult::Value(result))
    }
}

mod arithmetic;
mod bitwise;
mod classification;
mod distributions;
mod math;
mod numeric_text;
mod primitive;
mod random;
mod rounding;
mod vector_distance;

fn contribute_ordinary(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    vector_distance::contribute(builder)?;
    math::contribute(builder)?;
    classification::contribute(builder)?;
    distributions::contribute(builder)?;
    numeric_text::contribute(builder)?;
    bitwise::contribute(builder)?;
    rounding::contribute(builder)?;
    random::contribute(builder)
}

struct Profile {
    name: &'static str,
    implementation_id: PureImplementationId,
}

impl Profile {
    fn new(name: &'static str) -> Result<Self, FunctionCatalogError> {
        Self::version(name, 1)
    }

    fn version(name: &'static str, version: u8) -> Result<Self, FunctionCatalogError> {
        Ok(Self {
            name,
            implementation_id: PureImplementationId::try_new(format!(
                "builtin.scalar/{name}/selected-v{version}"
            ))?,
        })
    }

    fn overload(
        &self,
        arguments: Vec<TypeSpec>,
        result: TypeSpec,
        own_row_error: FunctionIntrinsicRowError,
        body: RowKernelFactory,
    ) -> ScalarOverload {
        ScalarOverload {
            dependencies: Vec::new(),
            may_raise_invocation_data: false,
            signature: Signature::new(arguments, result),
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
            implementation_id: self.implementation_id.clone(),
            result_type: Some(|arguments, _, _| {
                Ok(ScalarResultType::Declared {
                    nullable: arguments.iter().any(FunctionValueType::nullable),
                })
            }),
            static_row_error: None,
            preimage: None,
            refine_effects: None,
            implementation: ScalarImplementation::Row(body),
        }
    }

    fn register(
        &self,
        builder: &mut EngineFunctionCatalogBuilder,
        visibility: FunctionVisibility,
        overloads: Vec<ScalarOverload>,
    ) -> Result<(), FunctionCatalogError> {
        builder.register_partial_scalar(
            "numeric-functions",
            ScalarPartialDefinition {
                facts: ScalarFunctionFacts {
                    name: self.name,
                    visibility,
                    description: "",
                },
                overloads,
            },
        )
    }
}

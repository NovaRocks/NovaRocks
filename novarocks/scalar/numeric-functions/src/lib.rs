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
    FunctionCatalogError, FunctionFailureBehavior, FunctionIntrinsicRowError, FunctionSemantics,
    FunctionValueType, FunctionVisibility, FunctionVolatility, KernelFailure, PureImplementationId,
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
        for (name, body) in [
            ("atan2", BinaryMath::Atan2),
            ("power", BinaryMath::Power),
            ("pow", BinaryMath::Power),
        ] {
            let effects = FunctionEffectDeclaration {
                value_stability: FunctionVolatility::Immutable,
                own_row_error: FunctionIntrinsicRowError::NoRowError,
                failure_behavior: FunctionFailureBehavior::Propagate,
                null_behavior: FunctionNullBehavior::Strict,
                argument_control: ArgumentControl::OrderedNull,
                instance_state: FunctionInstanceState::None,
                observable_effects: ObservableEffects::NONE,
                environment_dependencies: Box::new([]),
            };
            let facts = ScalarFunctionFacts {
                name,
                visibility: FunctionVisibility::Public,
                description: "",
                semantics: FunctionSemantics::from_effects(&effects),
            };
            let overload = ScalarOverload {
                signature: Signature::new(vec![TypeSpec::Float64; 2], TypeSpec::Float64),
                effects,
                implementation_id: PureImplementationId::try_new(format!(
                    "builtin.scalar/{name}/selected-v1"
                ))?,
                support_version: "numeric-binary-profile-v1",
                result_type: Some(|arguments, _, _| {
                    Ok(ScalarResultType::Declared {
                        nullable: arguments.iter().any(FunctionValueType::nullable),
                    })
                }),
                refine_effects: None,
                implementation: ScalarImplementation::Row(RowKernelFactory::new(body)),
            };
            builder.register_partial_scalar(
                "numeric-functions",
                ScalarPartialDefinition {
                    facts,
                    overloads: vec![overload],
                },
            )?;
        }
        Ok(())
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

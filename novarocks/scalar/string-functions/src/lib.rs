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

mod regexp;
use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionBundleContributor,
    FunctionCatalogError, FunctionFailureBehavior,
    FunctionIntrinsicRowError::{self, MayRaise, NoRowError},
    FunctionVisibility::{self, Hidden, Public},
    FunctionVolatility, PureImplementationId, RowDataError,
    authoring::{
        ArgumentControl, CharacterKind, CharacterWidth, FunctionEffectDeclaration,
        FunctionInstanceState, FunctionNullBehavior, ObservableEffects, ScalarFunctionFacts,
        ScalarImplementation, ScalarOverload, ScalarPartialDefinition, ScalarResultType, Signature,
        TypeSpec,
        row::{
            RowFailure, RowFunction, RowKernelFactory, kernel_reason::INVALID_FUNCTION_ARGUMENT,
        },
    },
};

mod binary;
mod concat;
mod predicate;
mod reverse;
mod slices;
mod split;
mod split_to_map;
mod text;
mod trim;
mod unicode;
mod url;

pub struct StringFunctions;

impl FunctionBundleContributor for StringFunctions {
    fn contribute(
        &self,
        builder: &mut EngineFunctionCatalogBuilder,
    ) -> Result<(), FunctionCatalogError> {
        regexp::register(builder)?;
        let signature =
            Signature::variadic(vec![TypeSpec::Utf8, TypeSpec::AnyType], TypeSpec::Utf8);
        let id =
            novarocks_functions::authoring::scalar_overload_id("format", &signature.canonical())
                .expect("valid format signature");
        builder.register_name_diagnostic(
            "format",
            novarocks_functions::NameDiagnostic::UnavailableSignature(id),
        )?;
        builder.register_partial_scalar("string-functions", reverse::definition()?)?;
        builder.register_partial_scalar("string-functions", split::definition()?)?;
        split_to_map::register(builder)?;
        text::register(builder)?;
        slices::register(builder)?;
        predicate::register(builder)?;
        binary::register(builder)?;
        concat::register(builder)?;
        url::register(builder)
    }
}

fn varchar(symbol: &'static str) -> TypeSpec {
    TypeSpec::Character(CharacterKind::Varchar, CharacterWidth::Argument(symbol))
}

fn fixed() -> TypeSpec {
    TypeSpec::Character(CharacterKind::Char, CharacterWidth::Argument("x"))
}

struct Profile {
    name: &'static str,
    implementation_id: PureImplementationId,
}

impl Profile {
    fn new(name: &'static str) -> Result<Self, FunctionCatalogError> {
        Ok(Self {
            name,
            implementation_id: PureImplementationId::try_new(format!(
                "builtin.scalar/{name}/selected-v1"
            ))?,
        })
    }

    fn row(
        &self,
        args: Vec<TypeSpec>,
        result: TypeSpec,
        own_row_error: FunctionIntrinsicRowError,
        body: impl RowFunction,
    ) -> ScalarOverload {
        ScalarOverload {
            dependencies: Vec::new(),
            may_raise_invocation_data: false,
            signature: Signature::new(args, result),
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
            result_type: Some(|_, _, _| Ok(ScalarResultType::Declared { nullable: true })),
            static_row_error: None,
            preimage: None,
            refine_effects: None,
            implementation: ScalarImplementation::Row(RowKernelFactory::new(body)),
        }
    }

    fn install(
        &self,
        builder: &mut EngineFunctionCatalogBuilder,
        visibility: FunctionVisibility,
        overloads: Vec<ScalarOverload>,
    ) -> Result<(), FunctionCatalogError> {
        builder.register_partial_scalar(
            "string-functions",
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

/// A successful call on non-NULL operands always has a value.
fn total(mut row: ScalarOverload) -> ScalarOverload {
    row.result_type = Some(|args, _, work| {
        for arg in args {
            work.step()?;
            if arg.nullable() {
                return Ok(ScalarResultType::Declared { nullable: true });
            }
        }
        Ok(ScalarResultType::Declared { nullable: false })
    });
    row
}

fn invalid_argument(message: &'static str) -> RowFailure {
    RowFailure::Data(RowDataError::with_static_reason(
        0,
        DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
        message,
    ))
}

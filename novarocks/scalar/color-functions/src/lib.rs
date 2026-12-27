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

//! Trino COLOR constructors and terminal rendering.

use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionBindingRequest,
    FunctionBundleContributor, FunctionCatalogError, FunctionFailureBehavior,
    FunctionIntrinsicRowError::{self, MayRaise, NoRowError},
    FunctionValueType, FunctionVisibility, FunctionVolatility, KernelFailure, PureImplementationId,
    RowDataError, ScalarCallContract,
    authoring::{
        ArgumentControl, CharacterKind, CharacterWidth, FunctionEffectDeclaration,
        FunctionInstanceState, FunctionNullBehavior, ObservableEffects, PureCompileControl,
        ScalarFunctionFacts, ScalarImplementation, ScalarOverload, ScalarPartialDefinition,
        ScalarResultType, Signature, TypeSpec,
        row::{
            BigInt, Boolean, BorrowedText, Color as ColorRow, Double, RowFailure, RowFunction,
            RowKernelFactory, RowResult, RowWork, Text, TextPreflight, TextWriter,
            kernel_reason::INVALID_FUNCTION_ARGUMENT,
        },
    },
};
use novarocks_scalar_types::Color;

macro_rules! stateless {
    () => {
        type State = ();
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

mod construct;
mod render;

pub struct ColorFunctions;

impl FunctionBundleContributor for ColorFunctions {
    fn contribute(
        &self,
        builder: &mut EngineFunctionCatalogBuilder,
    ) -> Result<(), FunctionCatalogError> {
        use CharacterKind::Varchar;
        use TypeSpec::{Boolean, Character, Color, Float64, Int64};
        let text = Character(Varchar, CharacterWidth::Argument("x"));
        let fixed = |n| Character(Varchar, CharacterWidth::Fixed(n));
        register(
            builder,
            "color",
            vec![
                overload(
                    "color/name",
                    vec![text.clone()],
                    Color,
                    MayRaise,
                    construct::Parse,
                )?,
                overload(
                    "color/fraction",
                    vec![Float64, Color, Color],
                    Color,
                    MayRaise,
                    construct::Fraction,
                )?,
                overload(
                    "color/range",
                    vec![Float64, Float64, Float64, Color, Color],
                    Color,
                    MayRaise,
                    construct::Range,
                )?,
            ],
        )?;
        register(
            builder,
            "rgb",
            vec![overload(
                "rgb/channels",
                vec![Int64, Int64, Int64],
                Color,
                MayRaise,
                construct::Rgb,
            )?],
        )?;
        register(
            builder,
            "render",
            vec![
                overload(
                    "render/text",
                    vec![text, Color],
                    Character(Varchar, CharacterWidth::Add("x", 15)),
                    NoRowError,
                    render::StringValue,
                )?,
                overload(
                    "render/bigint",
                    vec![Int64, Color],
                    fixed(35),
                    NoRowError,
                    render::IntegerValue,
                )?,
                overload(
                    "render/double",
                    vec![Float64, Color],
                    fixed(41),
                    NoRowError,
                    render::DoubleValue,
                )?,
                overload(
                    "render/boolean",
                    vec![Boolean],
                    fixed(16),
                    NoRowError,
                    render::BooleanValue,
                )?,
            ],
        )
    }
}

fn register(
    builder: &mut EngineFunctionCatalogBuilder,
    name: &'static str,
    overloads: Vec<ScalarOverload>,
) -> Result<(), FunctionCatalogError> {
    builder.register_partial_scalar(
        "color-functions",
        ScalarPartialDefinition {
            facts: ScalarFunctionFacts {
                name,
                visibility: FunctionVisibility::Public,
                description: "",
            },
            overloads,
        },
    )
}

fn overload(
    implementation: &'static str,
    args: Vec<TypeSpec>,
    result: TypeSpec,
    own_row_error: FunctionIntrinsicRowError,
    body: impl RowFunction,
) -> Result<ScalarOverload, FunctionCatalogError> {
    Ok(ScalarOverload {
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
        implementation_id: PureImplementationId::try_new(format!(
            "builtin.scalar/{implementation}-v1"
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

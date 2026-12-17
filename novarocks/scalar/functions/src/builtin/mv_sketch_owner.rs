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
//! Sealed carriers of the selected ordinary Trino approximate count.

use super::approx_distinct_kernel::{ApproxProfile, fixed_distinct_precision};
use super::mv_sketch_kernel::MvSketchBuild;
use crate::kernel_control::invalid;
use crate::*;
use arrow_schema::DataType;
use novarocks_scalar_types::{
    AggregateStateArgumentContract, CallEffects, CallProofScope, CompileCheckpoints, CompilePhase,
    FunctionEffectDeclaration, PureCompileControl,
};
use std::sync::Arc;

use crate::maintenance_functions::{binding_failure, no_match, physical, signed_delta_type};
pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    for variant in [
        MvSketchKernel::TrinoBuild,
        MvSketchKernel::TrinoDelta,
        MvSketchKernel::TrinoUnion,
    ] {
        let owner = Arc::new(MvSketchOwner::new(variant)?);
        let definition = FunctionDefinition::try_new_pure_aggregate(
            variant.name(),
            FunctionVisibility::Hidden,
            owner,
        )
        .map_err(registration_error)?;
        builder.register(definition)?;
    }
    Ok(())
}

fn registration_error(error: impl std::fmt::Display) -> FunctionCatalogError {
    FunctionCatalogError::InvalidStableIdentity {
        subject: "builtin MV sketch owner",
        value: error.to_string().into(),
    }
}

pub(crate) struct MvSketchOwner {
    variant: MvSketchKernel,
    declaration: FunctionBindingDeclaration,
    implementations: [PureImplementationDeclaration; 1],
    exchange: Option<AggregateStateFormatIdentity>,
    result: FunctionValueType,
}

impl MvSketchOwner {
    fn new(variant: MvSketchKernel) -> Result<Self, FunctionCatalogError> {
        let kind = variant.kind();
        let aggregate = kind == FunctionKind::Aggregate;
        let effects = super::aggregate_count_owner::effects();
        let name = variant.name();
        let exchange = aggregate
            .then(|| {
                AggregateStateFormatIdentity::try_new(format!("novarocks/mv/{name}/exchange-v2"))
                    .map_err(registration_error)
            })
            .transpose()?;
        let overload = FunctionOverloadId::try_new(variant.aggregate_overload_id())
            .map_err(registration_error)?;
        let declaration = FunctionBindingDeclaration::try_new(
            FunctionId::try_new(variant.function_id()).map_err(registration_error)?,
            kind,
            [FunctionOverloadDeclaration {
                identity: overload.clone(),
                argument_pattern: match variant {
                    MvSketchKernel::TrinoBuild => "(ordinary value[, fixed DOUBLE accuracy])",
                    MvSketchKernel::TrinoDelta => {
                        "(integral value[, fixed DOUBLE accuracy], signed BIGINT weight)"
                    }
                    _ => "(required VARBINARY sketch, type witness[, fixed DOUBLE accuracy])",
                }
                .into(),
                result_pattern: match variant {
                    MvSketchKernel::TrinoDelta => {
                        "row(_sketch VARBINARY required, _needs_repair BOOLEAN required)"
                    }

                    _ => "required VARBINARY",
                }
                .into(),
                semantics: FunctionSemantics {
                    volatility: effects.value_stability,
                    argument_evaluation: FunctionArgumentEvaluation::Eager,
                    failure_behavior: effects.failure_behavior,
                    intrinsic_row_error: effects.own_row_error,
                },
                effects: Some(effects),
                aggregate: exchange
                    .clone()
                    .map(|state_format| AggregateBindingDeclaration {
                        state_argument_contract: AggregateStateArgumentContract::ExactSignature,
                        intermediate_pattern: if variant == MvSketchKernel::TrinoDelta {
                            "exact positive Trino sketch and nonnull retraction bit"
                        } else {
                            "required VARBINARY selected Trino sketch"
                        }
                        .into(),
                        state_format,
                    }),
            }],
        )
        .and_then(|declaration| {
            declaration.with_aggregate_facts(
                [(
                    overload.clone(),
                    AggregateOverloadFacts {
                        semantics: None,
                        dependencies: vec![crate::authoring::FunctionDependency {
                            function: MvSketchKernel::ordinary_function(),
                            kind: FunctionKind::Aggregate,
                            overload: None,
                            arguments: match variant {
                                MvSketchKernel::TrinoBuild => |request| {
                                    MvSketchKernel::TrinoBuild
                                        .ordinary_arguments(request)
                                        .map_err(binding_failure)
                                },
                                MvSketchKernel::TrinoDelta => |request| {
                                    MvSketchKernel::TrinoDelta
                                        .ordinary_arguments(request)
                                        .map_err(binding_failure)
                                },
                                MvSketchKernel::TrinoUnion => |request| {
                                    MvSketchKernel::TrinoUnion
                                        .ordinary_arguments(request)
                                        .map_err(binding_failure)
                                },
                                _ => unreachable!(
                                    "sketch aggregate requires a build, delta or union witness"
                                ),
                            },
                        }],
                    },
                )],
                None,
            )
        })
        .map_err(registration_error)?;
        Ok(Self {
            variant,
            declaration,
            implementations: [PureImplementationDeclaration {
                overload,
                implementation: PureImplementationId::try_new(format!(
                    "builtin.aggregate/{name}/selected-v2"
                ))?,
                abi: PureKernelAbi::AggregateV1,
            }],
            exchange,
            result: match variant {
                MvSketchKernel::TrinoDelta => signed_delta_type(),

                _ => FunctionValueType::new(DataType::BinaryView, false),
            },
        })
    }

    fn validate_arguments(
        &self,
        request: FunctionBindingRequest<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), FunctionBindingError> {
        let args = self.variant.ordinary_arguments(request)?;
        let Some(FunctionArgument::Value { value_type, .. }) = args.first() else {
            return Err(no_match());
        };
        if args.get(1).is_some_and(|argument| {
            !matches!(argument, FunctionArgument::Value { value_type, .. }
                if physical(value_type, &DataType::Float64, false))
        }) || !ApproxProfile::admits(value_type, work)?
            || fixed_distinct_precision(args.len(), args.get(1))
                .map_err(|_| no_match())?
                .is_none()
        {
            return Err(no_match());
        }
        for argument in request.arguments {
            if !matches!(argument, FunctionArgument::Value { .. }) {
                return Err(no_match());
            }
            work.step()?;
        }
        Ok(())
    }

    fn refine(
        &self,
        input: CallEffectInput<'_>,
        validate: impl FnOnce() -> Result<(), FunctionBindingError>,
    ) -> Result<CallEffects, FunctionEffectOwnerError<FunctionBindingError>> {
        if input.kind != self.variant.kind()
            || !input.environment.is_empty()
            || (input.proof_scope != CallProofScope::Unconditional
                && input.proof_scope != input.context.proof_scope())
        {
            return Err(no_match().into());
        }
        validate().map_err(|error| match error {
            FunctionBindingError::Control(error) => FunctionEffectOwnerError::Control(error),
            source => FunctionEffectOwnerError::Owner(source),
        })?;
        let base = self.declaration(input.function_id, input.selected)?;
        Ok(CallEffects {
            value_stability: base.value_stability,
            own_row_error: base.own_row_error,
            failure_behavior: base.failure_behavior,
            null_behavior: base.null_behavior.clone(),
            argument_control: base.argument_control,
            instance_state: base.instance_state,
            observable_effects: base.observable_effects,
            environment: Box::new([]),
            proof_scope: input.proof_scope,
        })
    }

    fn accuracy_bits(
        &self,
        request: FunctionBindingRequest<'_>,
    ) -> Result<Option<u64>, KernelFailure> {
        match self
            .variant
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

    fn program(
        &self,
        input: CallEffectInput<'_>,
        checked: &CheckedCallEffectInput<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<AggregateSketchProgram, KernelFailure> {
        checked
            .require_binding_author(self, input)
            .map_err(binding_failure)?;
        let dependency = checked.aggregate_dependencies()?.get(0)?;
        if dependency.installation.implementation.abi != PureKernelAbi::AggregateV1 {
            return Err(invalid(
                "ordinary approx_distinct has a foreign installed ABI",
            ));
        }
        let maintenance = AggregateMaintenanceContract::for_binding(
            &dependency.binding,
            false,
            input.decimal_overflow_policy,
            self.variant
                .selected_accuracy(input.request)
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
}

impl crate::BorrowedBindingResolver for MvSketchOwner {}

impl FunctionBindingResolver for MvSketchOwner {
    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        self.select_at_overload_observed(&self.implementations[0].overload, request, control)
    }

    fn select_at_overload_observed(
        &self,
        overload: &FunctionOverloadId,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        if overload != &self.implementations[0].overload {
            return Err(FunctionBindingError::UnknownOverload(overload.clone()));
        }
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
        let result = (|| {
            self.validate_arguments(request, &mut work)?;
            let argument_types = request
                .arguments
                .iter()
                .map(|argument| match argument {
                    FunctionArgument::Value { value_type, .. } => {
                        FunctionArgumentType::Value(value_type.clone())
                    }
                    _ => unreachable!("validated value arguments"),
                })
                .collect::<Vec<_>>()
                .into();
            let selection = FunctionBindingSelection {
                overload: overload.clone(),
                argument_types,
                result_type: FunctionResultType::Scalar(self.result.clone()),
                aggregate: self
                    .exchange
                    .clone()
                    .map(|state_format| AggregateBindingSelection {
                        state_argument_contract: AggregateStateArgumentContract::ExactSignature,
                        intermediate_type: self.result.clone(),
                        state_format,
                    }),
            };
            self.validate_selected(&selection, request, control)?;
            Ok(selection)
        })();
        work.finish_result(result, FunctionBindingError::Control)
    }

    fn validate_selected(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
        let result = (|| {
            self.validate_arguments(request, &mut work)?;
            if selected.overload != self.implementations[0].overload
                || selected.argument_types.len() != request.arguments.len()
            {
                return Err(no_match());
            }
            let exact = |left: &FunctionValueType,
                         right: &FunctionValueType,
                         work: &mut CompileCheckpoints<'_>| {
                left.exactly_equals_observed::<FunctionBindingError>(right, || {
                    work.step().map_err(Into::into)
                })
            };
            for (argument, chosen) in request.arguments.iter().zip(&selected.argument_types) {
                let (
                    FunctionArgument::Value { value_type, .. },
                    FunctionArgumentType::Value(chosen),
                ) = (argument, chosen)
                else {
                    return Err(no_match());
                };
                if !exact(value_type, chosen, &mut work)? {
                    return Err(no_match());
                }
            }
            let FunctionResultType::Scalar(output) = &selected.result_type else {
                return Err(no_match());
            };
            if !exact(output, &self.result, &mut work)?
                || (matches!(request.expected_result_type, Some(expected) if expected != output))
            {
                return Err(no_match());
            }
            match (&self.exchange, &selected.aggregate) {
                (None, None) => Ok(()),
                (Some(expected), Some(actual))
                    if &actual.state_format == expected
                        && actual.state_argument_contract
                            == AggregateStateArgumentContract::ExactSignature
                        && exact(output, &actual.intermediate_type, &mut work)? =>
                {
                    Ok(())
                }
                _ => Err(no_match()),
            }
        })();
        work.finish_result(result, FunctionBindingError::Control)
    }
}

impl AggregateSignatureResolver for MvSketchOwner {
    fn resolve_aggregate(
        &self,
        _: &[DataType],
    ) -> Result<ResolvedAggregateSignature, FunctionResolutionError> {
        Err(FunctionResolutionError::BadSignature(
            "MV sketch requires the exact typed binding API".into(),
        ))
    }

    fn produces_null(&self) -> bool {
        false
    }
}

impl PureFunctionMetadataOwner for MvSketchOwner {
    fn binding_resolver_owner(self: Arc<Self>) -> FunctionBindingResolverOwner {
        FunctionBindingResolverOwner::borrowed(self)
    }

    fn binding_declaration(&self) -> &FunctionBindingDeclaration {
        &self.declaration
    }
    fn implementation_declarations(&self) -> &[PureImplementationDeclaration] {
        &self.implementations
    }
}

impl FunctionEffectOwner for MvSketchOwner {
    crate::register_checked_effect_refinement!();
    type Error = FunctionBindingError;

    fn declaration(
        &self,
        function: &FunctionId,
        selected: &FunctionBindingSelection,
    ) -> Result<&FunctionEffectDeclaration, Self::Error> {
        if function != self.declaration.function_id() {
            return Err(FunctionBindingError::UnknownFunction);
        }
        self.declaration.effect_declaration(&selected.overload)
    }

    fn validate_and_refine(
        &self,
        input: CallEffectInput<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<CallEffects, FunctionEffectOwnerError<Self::Error>> {
        self.refine(input, || {
            self.validate_selected(input.selected, input.request, control)
        })
    }

    fn validate_and_refine_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &CheckedCallEffectInput<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<CallEffects, CheckedOwnerFailure<FunctionEffectOwnerError<Self::Error>>> {
        self.refine(input, || {
            control.checkpoint(CompilePhase::FunctionSpecialization, 1)?;
            checked.require_binding_author(self, input)
        })
        .map_err(CheckedOwnerFailure::Original)
    }
}

impl PureAggregateImplementation for MvSketchOwner {
    crate::register_checked_pure_preparation!(aggregate, "mv-trino-sketch-build-v2");
    type Kernel = MvSketchBuild;

    fn installed_state_format(
        &self,
        overload: &FunctionOverloadId,
    ) -> Option<AggregateStateFormatIdentity> {
        (overload == &self.implementations[0].overload)
            .then(|| self.exchange.clone())
            .flatten()
    }

    fn prepare_aggregate(
        &self,
        _: CallEffectInput<'_>,
        _: Arc<AggregateCallContract>,
        _: &dyn PureCompileControl,
    ) -> Result<Arc<Self::Kernel>, KernelFailure> {
        Err(invalid(
            "MV sketch aggregate requires the sealed checked installation",
        ))
    }

    fn prepare_aggregate_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &CheckedCallEffectInput<'_>,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<Self::Kernel>, CheckedOwnerFailure<KernelFailure>> {
        let prepare = || {
            if contract.distinct()
                || !contract.order_keys().is_empty()
                || self.exchange.as_ref() != Some(contract.state_format())
            {
                return Err(invalid(
                    "MV sketch aggregate modifiers or exchange identity differ",
                ));
            }
            let program = self.program(input, checked, control)?;
            let accuracy = self.accuracy_bits(input.request)?;
            Ok(Arc::new(MvSketchBuild {
                contract,
                program,
                variant: self.variant,
                accuracy,
            }))
        };
        prepare().map_err(CheckedOwnerFailure::Original)
    }
}

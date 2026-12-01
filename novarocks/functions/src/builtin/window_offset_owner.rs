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

//! Each installed LEAD/LAG Window function shares its binding, effects and CPU preparation owner.

use std::sync::Arc;

use arrow_schema::DataType;
use novarocks_type_contract::{
    ArgumentControl, AssignmentCommonTypeError, CallEffects, CallProofScope, CompileCheckpoints,
    CompilePhase, FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior,
    FunctionValueType, ObservableEffects, PureCompileControl, ValueLogicalType,
    assignment_common_value_type,
};

use super::catalogue::BuiltinScalarResolver;
use super::window_default::supports_common_offset_type;
use super::window_offset::{OffsetOperation, PreparedOffset};
use crate::kernel_control::{compile_failure, invalid};
use crate::{
    CallEffectInput, FunctionArgument, FunctionArgumentType, FunctionBindingDeclaration,
    FunctionBindingError, FunctionBindingRequest, FunctionBindingResolver,
    FunctionBindingSelection, FunctionCatalogError, FunctionDefinition, FunctionEffectOwner,
    FunctionEffectOwnerError, FunctionFailureBehavior, FunctionId, FunctionIntrinsicRowError,
    FunctionKind, FunctionResultType, FunctionVisibility, FunctionVolatility, KernelFailure,
    PreparedWindowKernel, PureFunctionMetadataOwner, PureImplementationDeclaration,
    PureImplementationId, PureKernelAbi, PureWindowImplementation, WindowCallContract,
    WindowCallOptions,
};

/// Only the two actual installed LEAD/LAG Window declarations have an owner.
pub(super) fn operation(name: &str) -> Option<OffsetOperation> {
    match name {
        "lead" => Some(OffsetOperation::Lead),
        "lag" => Some(OffsetOperation::Lag),
        _ => None,
    }
}

/// Initial selection for the original offset overload. Exact rebind consumes
/// the converted argument declarations and never reselects a window by name.
pub(crate) fn binding_arguments(
    function: &FunctionId,
    arguments: &[FunctionArgument],
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<Vec<FunctionArgument>>, FunctionBindingError> {
    if !matches!(
        function.as_str(),
        "builtin.window/lead/v1" | "builtin.window/lag/v1"
    ) {
        return Ok(None);
    }
    let [value, offset, rest @ ..] = arguments else {
        return Ok(None);
    };
    let FunctionArgument::Value {
        value_type: offset_type,
        ..
    } = offset
    else {
        return Err(FunctionBindingError::NoMatchingOverload);
    };
    if rest.len() > 1
        || offset_type.logical_type() != ValueLogicalType::Physical
        || !matches!(
            offset_type.data_type(),
            DataType::Null | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        )
    {
        return Err(FunctionBindingError::NoMatchingOverload);
    }
    let offset_target = FunctionValueType::new(DataType::Int64, offset_type.nullable());
    let retarget = |argument: &FunctionArgument, target: FunctionValueType| {
        if matches!(argument, FunctionArgument::Value { value_type, .. } if value_type == &target) {
            argument.clone()
        } else {
            FunctionArgument::Value {
                value_type: target,
                constant: None,
            }
        }
    };
    let mut arguments = Vec::with_capacity(2 + rest.len());
    if let [default] = rest {
        let (
            FunctionArgument::Value { value_type, .. },
            FunctionArgument::Value {
                value_type: default_type,
                ..
            },
        ) = (value, default)
        else {
            return Err(FunctionBindingError::NoMatchingOverload);
        };
        let common =
            assignment_common_value_type(value_type, default_type, work).map_err(|error| {
                match error {
                    AssignmentCommonTypeError::Control(cause) => {
                        FunctionBindingError::Control(cause)
                    }
                    _ => FunctionBindingError::NoMatchingOverload,
                }
            })?;
        let target = |original: &FunctionValueType| {
            common
                .with_nullable(original.nullable())
                .map_err(|cause| FunctionBindingError::InvalidBinding(cause.to_string().into()))
        };
        arguments.push(retarget(value, target(value_type)?));
        arguments.push(retarget(offset, offset_target));
        arguments.push(retarget(default, target(default_type)?));
    } else {
        arguments.push(value.clone());
        arguments.push(retarget(offset, offset_target));
    }
    work.step()?;
    Ok(Some(arguments))
}

/// Complete partition input is required; no scalar row-error or NULL mask applies.
pub(super) fn effects() -> FunctionEffectDeclaration {
    FunctionEffectDeclaration {
        value_stability: FunctionVolatility::Immutable,
        own_row_error: FunctionIntrinsicRowError::NotRowEvaluated,
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior: FunctionNullBehavior::CalledOnNull,
        argument_control: ArgumentControl::Window,
        instance_state: FunctionInstanceState::WindowPartition,
        observable_effects: ObservableEffects::NONE,
        environment_dependencies: Box::new([]),
    }
}

pub(super) fn definition(
    name: &str,
    declaration: FunctionBindingDeclaration,
    resolver: BuiltinScalarResolver,
) -> Result<FunctionDefinition, FunctionCatalogError> {
    let owner = Arc::new(WindowOffsetOwner::new(name, declaration, resolver)?);
    FunctionDefinition::try_new_pure_window(name, FunctionVisibility::Public, owner).map_err(
        |error| FunctionCatalogError::InvalidStableIdentity {
            subject: "builtin window_offset pure owner",
            value: error.to_string().into(),
        },
    )
}

pub(super) struct WindowOffsetOwner {
    resolver: Arc<BuiltinScalarResolver>,
    declaration: FunctionBindingDeclaration,
    implementations: Box<[PureImplementationDeclaration]>,
    operation: OffsetOperation,
}
impl WindowOffsetOwner {
    fn new(
        name: &str,
        declaration: FunctionBindingDeclaration,
        resolver: BuiltinScalarResolver,
    ) -> Result<Self, FunctionCatalogError> {
        let operation =
            operation(name).ok_or_else(|| FunctionCatalogError::InvalidStableIdentity {
                subject: "uninstalled window_offset",
                value: name.into(),
            })?;
        let function = format!("builtin.window/{name}/v1");
        let expected = effects();
        if declaration.function_id().as_str() != function
            || declaration.kind() != FunctionKind::Window
            || declaration.overloads().len() != 3
            || declaration.overloads().iter().any(|overload| {
                overload.aggregate.is_some() || overload.effects.as_ref() != Some(&expected)
            })
        {
            return Err(FunctionCatalogError::InvalidStableIdentity {
                subject: "builtin window_offset pure declaration",
                value: declaration.function_id().as_str().into(),
            });
        }
        let implementation =
            PureImplementationId::try_new(format!("builtin.window/{name}/selected-v1"))?;
        let implementations = declaration
            .overloads()
            .iter()
            .map(|overload| PureImplementationDeclaration {
                overload: overload.identity.clone(),
                implementation: implementation.clone(),
                abi: PureKernelAbi::WindowV1,
            })
            .collect();
        Ok(Self {
            resolver: Arc::new(resolver),
            declaration,
            implementations,
            operation,
        })
    }

    fn call_effects(&self, scope: CallProofScope) -> CallEffects {
        let base = effects();
        CallEffects {
            value_stability: base.value_stability,
            own_row_error: base.own_row_error,
            failure_behavior: base.failure_behavior,
            null_behavior: base.null_behavior,
            argument_control: base.argument_control,
            instance_state: base.instance_state,
            observable_effects: base.observable_effects,
            environment: Box::new([]),
            proof_scope: scope,
        }
    }
}

impl FunctionBindingResolver for WindowOffsetOwner {
    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        self.resolver.resolve(request, control)
    }

    fn select_at_overload_observed(
        &self,
        overload: &crate::FunctionOverloadId,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        self.resolver
            .select_at_overload_observed(overload, request, control)
    }

    fn validate_selected(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        self.resolver.validate_selected(selected, request, control)
    }
}

impl PureFunctionMetadataOwner for WindowOffsetOwner {
    fn binding_resolver_owner(self: Arc<Self>) -> crate::FunctionBindingResolverOwner {
        crate::FunctionBindingResolverOwner::fixed_scalar(Arc::clone(&self.resolver))
    }

    fn binding_declaration(&self) -> &FunctionBindingDeclaration {
        &self.declaration
    }

    fn implementation_declarations(&self) -> &[PureImplementationDeclaration] {
        &self.implementations
    }
    fn admit_partially_known_profile_observed(
        &self,
        selected: &FunctionBindingSelection,
        logical_argument_count: usize,
        _lifecycle: crate::PureCallLifecycle,
        is_unresolved: &dyn Fn(usize) -> bool,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        // The offset type does not affect the common value/default profile.
        if logical_argument_count == 3 && !is_unresolved(0) && !is_unresolved(2) {
            self.admit_selected_profile_observed(selected, logical_argument_count, control)?;
        }
        Ok(())
    }

    fn admit_selected_profile_observed(
        &self,
        selected: &FunctionBindingSelection,
        logical_argument_count: usize,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
        work.step()?;
        self.declaration.effect_declaration(&selected.overload)?;
        if !(1..=3).contains(&logical_argument_count)
            || selected.argument_types.len() != logical_argument_count
        {
            return Err(FunctionBindingError::InvalidBinding(
                "LEAD/LAG admission differs from its canonical value channel count".into(),
            ));
        }
        // The third channel is an independently addressed value of the common
        // type. One/two-argument calls keep their established take profile.
        let supported = if logical_argument_count == 3 {
            let (FunctionArgumentType::Value(source), FunctionResultType::Scalar(target)) =
                (&selected.argument_types[2], &selected.result_type)
            else {
                return Err(FunctionBindingError::InvalidBinding(
                    "LEAD/LAG default admission requires exact scalar value channels".into(),
                ));
            };
            supports_common_offset_type(source, target, || {
                work.step().map_err(FunctionBindingError::from)
            })?
        } else {
            true
        };
        work.finish()?;
        if supported {
            Ok(())
        } else {
            Err(FunctionBindingError::UnavailableImplementation(
                selected.overload.clone(),
            ))
        }
    }
}

impl FunctionEffectOwner for WindowOffsetOwner {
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
        self.refine_core(input, control, || {
            self.validate_selected(input.selected, input.request, control)
        })
    }
    fn validate_and_refine_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &crate::CheckedCallEffectInput<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<CallEffects, crate::CheckedOwnerFailure<FunctionEffectOwnerError<Self::Error>>>
    {
        self.refine_core(input, control, || {
            checked.require_binding_author(self.resolver.as_ref(), input)
        })
        .map_err(crate::CheckedOwnerFailure::Original)
    }
}

impl PureWindowImplementation for WindowOffsetOwner {
    crate::register_checked_pure_preparation!(window, "window-offset-profile-v1");

    fn prepare_window(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        self.prepare_core(input, contract, control, || {
            self.validate_selected(input.selected, input.request, control)
        })
    }
    fn prepare_window_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &crate::CheckedCallEffectInput<'_>,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, crate::CheckedOwnerFailure<KernelFailure>> {
        self.prepare_core(input, contract, control, || {
            checked.require_binding_author(self.resolver.as_ref(), input)
        })
        .map_err(crate::CheckedOwnerFailure::Original)
    }
}

fn canonical_call(
    input: CallEffectInput<'_>,
    options: WindowCallOptions,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<i64>, KernelFailure> {
    let count = input.request.arguments.len();
    let shape = (1..=3).contains(&count)
        && input.request.logical_argument_count == count
        && input.selected.argument_types.len() == count;
    work.step().map_err(compile_failure)?;
    if !shape {
        return Err(invalid(
            "LEAD/LAG requires one to three canonical value channels",
        ));
    }
    for (actual, selected) in input
        .request
        .arguments
        .iter()
        .zip(&input.selected.argument_types)
    {
        let (
            FunctionArgument::Value {
                value_type: actual, ..
            },
            FunctionArgumentType::Value(selected),
        ) = (actual, selected)
        else {
            return Err(invalid("LEAD/LAG requires canonical value channels"));
        };
        if !actual.exactly_equals_observed::<KernelFailure>(selected, || {
            work.step().map_err(compile_failure)
        })? {
            return Err(invalid(
                "LEAD/LAG request differs from its complete selected source type",
            ));
        }
    }
    let FunctionArgumentType::Value(source) = &input.selected.argument_types[0] else {
        return Err(invalid("LEAD/LAG requires its canonical source value"));
    };
    let FunctionResultType::Scalar(result) = &input.selected.result_type else {
        return Err(invalid("LEAD/LAG requires a scalar result"));
    };
    let exact = result.nullable()
        && result.same_value_domain_observed::<KernelFailure>(source, || {
            work.step().map_err(compile_failure)
        })?;
    work.step().map_err(compile_failure)?;
    if !exact
        || !novarocks_type_contract::arrow_data_types_exact_observed::<KernelFailure>(
            source.data_type(),
            result.data_type(),
            || work.step().map_err(compile_failure),
        )?
    {
        return Err(invalid(
            "LEAD/LAG result differs from its complete nullable source domain",
        ));
    }
    let supported = options.frame().is_none_or(|frame| {
        frame.exclusion == novarocks_type_contract::WindowFrameExclusion::NoOthers
    });
    work.step().map_err(compile_failure)?;
    if !supported {
        return Err(invalid(
            "LEAD/LAG requires the existing NO OTHERS geometry ABI",
        ));
    }
    if count == 1 {
        return Ok(Some(1));
    }
    let FunctionArgument::Value { value_type, .. } = &input.request.arguments[1] else {
        return Err(invalid(
            "LEAD/LAG offset requires a canonical value channel",
        ));
    };
    let canonical = *value_type.data_type() == arrow_schema::DataType::Int64
        && value_type.logical_type() == novarocks_type_contract::ValueLogicalType::Physical;
    work.step().map_err(compile_failure)?;
    if !canonical {
        return Err(invalid(
            "LEAD/LAG offset differs from its exact BIGINT domain",
        ));
    }
    // Reuse the original complete CV source/type and observed selected-row
    // authors. Runtime Scalar shape never promotes a dynamic input to a literal.
    let binding_failure = |error| match error {
        FunctionBindingError::Control(cause) => compile_failure(cause),
        _ => invalid("LEAD/LAG offset constant differs from its checked source"),
    };
    work.flush().map_err(compile_failure)?;
    let Some(value) = super::catalogue::constant_source(input.request.arguments.get(1), work)
        .map_err(binding_failure)?
    else {
        return Ok(None);
    };
    work.flush().map_err(compile_failure)?;
    let offset = value
        .int64_observed(CompilePhase::FunctionSpecialization, work.control())
        .map_err(FunctionBindingError::from)
        .map_err(binding_failure)?;
    work.step().map_err(compile_failure)?;
    // Invalid offsets are row-data errors. The partition kernel must observe
    // the original channel before reporting one, including for a constant.
    Ok(offset.filter(|offset| *offset >= 0))
}

impl WindowOffsetOwner {
    fn refine_core(
        &self,
        input: CallEffectInput<'_>,
        control: &dyn PureCompileControl,
        validate: impl FnOnce() -> Result<(), FunctionBindingError>,
    ) -> Result<CallEffects, FunctionEffectOwnerError<FunctionBindingError>> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(FunctionEffectOwnerError::Control)?;
        let result = (|| {
            let exact_header = input.function_id == self.declaration.function_id()
                && input.kind == FunctionKind::Window;
            work.step().map_err(FunctionEffectOwnerError::Control)?;
            if !exact_header {
                return Err(FunctionBindingError::UnknownFunction.into());
            }
            let exact_scope = input.environment.is_empty()
                && (matches!(input.proof_scope, CallProofScope::Unconditional)
                    || input.proof_scope == input.context.proof_scope());
            work.step().map_err(FunctionEffectOwnerError::Control)?;
            if !exact_scope {
                return Err(FunctionBindingError::InvalidBinding(
                    "window_offset has no environment dependencies and requires an exact proof scope"
                        .into(),
                )
                .into());
            }
            work.flush().map_err(FunctionEffectOwnerError::Control)?;
            validate().map_err(|error| match error {
                FunctionBindingError::Control(error) => FunctionEffectOwnerError::Control(error),
                other => FunctionEffectOwnerError::Owner(other),
            })?;
            Ok(self.call_effects(input.proof_scope))
        })();
        if matches!(&result, Err(FunctionEffectOwnerError::Control(_))) {
            return result;
        }
        work.finish().map_err(FunctionEffectOwnerError::Control)?;
        result
    }
    fn prepare_core(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
        validate: impl FnOnce() -> Result<(), FunctionBindingError>,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(compile_failure)?;
        let result: Result<Arc<dyn PreparedWindowKernel>, KernelFailure> = (|| {
            let exact_call = input.function_id == self.declaration.function_id()
                && input.kind == FunctionKind::Window
                && contract.call().function_id() == input.function_id
                && std::ptr::eq(contract.call().selected(), input.selected)
                && contract.call().context() == input.context
                && contract.call().decimal_overflow_policy() == input.decimal_overflow_policy
                && contract.call().effects() == &self.call_effects(input.proof_scope)
                && input.environment.is_empty();
            work.step().map_err(compile_failure)?;
            if !exact_call {
                return Err(invalid(
                    "window_offset preparation differs from its exact checked call",
                ));
            }
            work.flush().map_err(compile_failure)?;
            validate().map_err(|error| match error {
                FunctionBindingError::Control(error) => compile_failure(error),
                _ => invalid("window_offset preparation has a stale selected binding"),
            })?;
            let offset = canonical_call(input, *contract.options(), &mut work)?;
            if input.request.arguments.len() == 3 {
                let FunctionArgumentType::Value(default) = &input.selected.argument_types[2] else {
                    return Err(invalid(
                        "LEAD/LAG default requires its complete selected value domain",
                    ));
                };
                if !supports_common_offset_type(default, contract.result_type(), || {
                    work.step().map_err(compile_failure)
                })? {
                    return Err(invalid(
                        "LEAD/LAG default requires the common selected type and an indexed result",
                    ));
                }
            }
            work.flush().map_err(compile_failure)?;
            // The prepared object retains the same canonical contract. Its body is
            // a static pure implementation and needs no live resolver or authority.
            let prepared = Arc::new(PreparedOffset {
                contract,
                operation: self.operation,
                offset,
            }) as Arc<dyn PreparedWindowKernel>;
            work.flush().map_err(compile_failure)?;
            Ok(prepared)
        })();
        if result.as_ref().is_err_and(KernelFailure::is_interruption) {
            return result;
        }
        work.finish().map_err(compile_failure)?;
        result
    }
}

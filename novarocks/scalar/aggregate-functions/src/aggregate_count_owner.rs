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

//! One real immutable owner for the installed COUNT aggregate identity.
//! DISTINCT and encoded-source aggregate OVER retain separate obligations.

use super::{aggregate_count::CountKernel, registration::AggregateResolver};
use arrow_schema::DataType;
use novarocks_functions::kernel_control::{compile_failure, invalid};
use novarocks_functions::*;
use novarocks_scalar_types::{
    ArgumentControl, CallEffects, CallProofScope, CompileCheckpoints, CompilePhase,
    FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior, ObservableEffects,
    PureCompileControl, ValueLogicalType,
};
use std::sync::Arc;

const STATE_FORMAT: &str = "novarocks/count/state-v1";

pub(super) fn effects() -> FunctionEffectDeclaration {
    FunctionEffectDeclaration {
        value_stability: FunctionVolatility::Immutable,
        own_row_error: FunctionIntrinsicRowError::NotRowEvaluated,
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior: FunctionNullBehavior::CalledOnNull,
        argument_control: ArgumentControl::Aggregate,
        instance_state: FunctionInstanceState::AggregateInstance,
        observable_effects: ObservableEffects::NONE,
        environment_dependencies: Box::new([]),
    }
}
use super::registration::Aggregate;
fn signature() -> Aggregate {
    Aggregate::ranged("count", 0, 1, "()->i64 | (any)->i64")
        .display(&[("", "bigint"), ("T", "bigint")])
        .required()
        .independent_root()
        .meaning(AggregateSemantics::Count)
        .distinct("builtin.aggregate/multi_distinct_count/v1")
}

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    signature().install(
        builder,
        effects(),
        PureKernelAbi::AggregateWindowV1,
        definition,
    )?;
    Ok(())
}

pub(super) fn definition(
    name: &str,
    declaration: FunctionBindingDeclaration,
    resolver: Arc<AggregateResolver>,
) -> Result<FunctionDefinition, FunctionCatalogError> {
    let visibility = resolver.visibility();
    let owner = Arc::new(CountOwner::new(name, declaration, resolver)?);
    FunctionDefinition::try_new_pure_aggregate_window(name, visibility, owner).map_err(|error| {
        FunctionCatalogError::InvalidStableIdentity {
            subject: "builtin COUNT pure owner",
            value: error.to_string().into(),
        }
    })
}
struct CountOwner {
    resolver: Arc<AggregateResolver>,
    declaration: FunctionBindingDeclaration,
    implementations: Box<[PureImplementationDeclaration]>,
}
impl CountOwner {
    fn new(
        _name: &str,
        declaration: FunctionBindingDeclaration,
        resolver: Arc<AggregateResolver>,
    ) -> Result<Self, FunctionCatalogError> {
        let implementations = resolver.implementations.clone();
        Ok(Self {
            resolver,
            declaration,
            implementations,
        })
    }
    fn call_effects(&self, proof_scope: CallProofScope) -> CallEffects {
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
            proof_scope,
        }
    }
}

impl PureAggregateWindowImplementation for CountOwner {
    fn prepare_aggregate_for_window(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<CountKernel>, KernelFailure> {
        self.prepare_core(input, contract, control, true, || {
            self.validate_selected(input.selected, input.request, control)
        })
    }
    fn prepare_aggregate_for_window_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &novarocks_functions::CheckedCallEffectInput<'_>,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<Self::Kernel>, novarocks_functions::CheckedOwnerFailure<KernelFailure>> {
        self.prepare_core(input, contract, control, true, || {
            checked.require_binding_author(self.resolver.as_ref(), input)
        })
        .map_err(novarocks_functions::CheckedOwnerFailure::Original)
    }

    fn prepare_aggregate_window(
        &self,
        aggregate: Arc<CountKernel>,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        super::aggregate_count_window::prepare(aggregate, contract, control)
    }
}
impl FunctionBindingResolver for CountOwner {
    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        self.resolver.resolve(request, control)
    }
    fn select_at_overload_observed(
        &self,
        overload: &novarocks_functions::FunctionOverloadId,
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
impl AggregateSignatureResolver for CountOwner {
    fn validate_value_arguments(
        &self,
        types: &[FunctionValueType],
    ) -> Result<(), FunctionResolutionError> {
        self.resolver.validate_value_arguments(types)
    }
    fn resolve_aggregate(
        &self,
        types: &[DataType],
    ) -> Result<ResolvedAggregateSignature, FunctionResolutionError> {
        self.resolver.resolve_aggregate(types)
    }
    fn resolve_update_signature(
        &self,
        id: &AggregateOverloadIdentity,
        types: &[DataType],
    ) -> Result<ResolvedAggregateSignature, FunctionResolutionError> {
        self.resolver.resolve_update_signature(id, types)
    }
    fn produces_null(&self) -> bool {
        self.resolver.produces_null()
    }
    fn supports_ordered_update_channels(&self) -> bool {
        self.resolver.supports_ordered_update_channels()
    }

    fn state_argument_contract(
        &self,
        selected_overload: &novarocks_functions::AggregateOverloadIdentity,
    ) -> Result<novarocks_scalar_types::AggregateStateArgumentContract, FunctionResolutionError>
    {
        self.resolver.state_argument_contract(selected_overload)
    }
}
impl PureFunctionMetadataOwner for CountOwner {
    fn admit_selected_lifecycle_profile_observed(
        &self,
        selected: &FunctionBindingSelection,
        logical_argument_count: usize,
        lifecycle: PureCallLifecycle,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        if let PureCallLifecycle::AggregateWindow { distinct, ordered } = lifecycle
            && (ordered || (distinct && logical_argument_count != 1))
        {
            return Err(FunctionBindingError::UnavailableImplementation(
                selected.overload.clone(),
            ));
        }
        self.admit_selected_profile_observed(selected, logical_argument_count, control)
    }

    fn binding_resolver_owner(
        self: Arc<Self>,
    ) -> novarocks_functions::FunctionBindingResolverOwner {
        novarocks_functions::FunctionBindingResolverOwner::borrowed(Arc::clone(&self.resolver))
    }

    fn binding_declaration(&self) -> &FunctionBindingDeclaration {
        &self.declaration
    }
    fn implementation_declarations(&self) -> &[PureImplementationDeclaration] {
        &self.implementations
    }
}
impl FunctionEffectOwner for CountOwner {
    novarocks_functions::register_checked_effect_refinement!();

    type Error = FunctionBindingError;
    fn declaration(
        &self,
        id: &FunctionId,
        selected: &FunctionBindingSelection,
    ) -> Result<&FunctionEffectDeclaration, Self::Error> {
        if id != self.declaration.function_id() {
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
        checked: &novarocks_functions::CheckedCallEffectInput<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<
        CallEffects,
        novarocks_functions::CheckedOwnerFailure<FunctionEffectOwnerError<Self::Error>>,
    > {
        self.refine_core(input, control, || {
            checked.require_binding_author(self.resolver.as_ref(), input)
        })
        .map_err(novarocks_functions::CheckedOwnerFailure::Original)
    }
}
impl PureAggregateImplementation for CountOwner {
    novarocks_functions::register_checked_pure_preparation!(
        aggregate,
        "count-aggregate-profile-v1"
    );

    fn installed_state_format(
        &self,
        _overload: &novarocks_functions::FunctionOverloadId,
    ) -> Option<novarocks_functions::AggregateStateFormatIdentity> {
        novarocks_functions::AggregateStateFormatIdentity::try_new(STATE_FORMAT).ok()
    }

    type Kernel = CountKernel;
    fn prepare_aggregate(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<CountKernel>, KernelFailure> {
        self.prepare_core(input, contract, control, false, || {
            self.validate_selected(input.selected, input.request, control)
        })
    }
    fn prepare_aggregate_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &novarocks_functions::CheckedCallEffectInput<'_>,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<Self::Kernel>, novarocks_functions::CheckedOwnerFailure<KernelFailure>> {
        self.prepare_core(input, contract, control, false, || {
            checked.require_binding_author(self.resolver.as_ref(), input)
        })
        .map_err(novarocks_functions::CheckedOwnerFailure::Original)
    }
}

impl CountOwner {
    fn refine_core(
        &self,
        input: CallEffectInput<'_>,
        control: &dyn PureCompileControl,
        validate: impl FnOnce() -> Result<(), FunctionBindingError>,
    ) -> Result<CallEffects, FunctionEffectOwnerError<FunctionBindingError>> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(FunctionEffectOwnerError::Control)?;
        let result = (|| {
            let exact = input.function_id == self.declaration.function_id()
                && input.kind == FunctionKind::Aggregate;
            work.step().map_err(FunctionEffectOwnerError::Control)?;
            if !exact {
                return Err(FunctionBindingError::UnknownFunction.into());
            }
            let scope = input.environment.is_empty()
                && (input.proof_scope == CallProofScope::Unconditional
                    || input.proof_scope == input.context.proof_scope());
            work.step().map_err(FunctionEffectOwnerError::Control)?;
            if !scope {
                return Err(FunctionBindingError::InvalidBinding(
                    "COUNT requires its original scope and no environment".into(),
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
        work.finish_result(result, FunctionEffectOwnerError::Control)
    }
    fn prepare_core(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
        window: bool,
        validate: impl FnOnce() -> Result<(), FunctionBindingError>,
    ) -> Result<Arc<CountKernel>, KernelFailure> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(compile_failure)?;
        let result = (|| {
            let call = contract.call();
            let exact = input.function_id == self.declaration.function_id()
                && input.kind == FunctionKind::Aggregate
                && call.function_id() == input.function_id
                && std::ptr::eq(call.selected(), input.selected)
                && call.context() == input.context
                && call.decimal_overflow_policy() == input.decimal_overflow_policy
                && call.effects() == &self.call_effects(input.proof_scope)
                && call.logical_argument_count() == input.request.logical_argument_count;
            work.step().map_err(compile_failure)?;
            if !exact {
                return Err(invalid(
                    "COUNT preparation differs from its exact checked call",
                ));
            }
            let supported = (!contract.distinct()
                || (window && input.request.logical_argument_count == 1))
                && contract.order_keys().is_empty()
                && input.request.logical_argument_count <= 1
                && input.request.logical_argument_count == input.request.arguments.len();
            work.step().map_err(compile_failure)?;
            if !supported {
                return Err(invalid(if window {
                    "COUNT window requires one argument for DISTINCT and no function ORDER BY"
                } else {
                    "COUNT lifecycle does not implement DISTINCT or function ORDER BY"
                }));
            }
            work.flush().map_err(compile_failure)?;
            validate().map_err(|error| match error {
                FunctionBindingError::Control(error) => compile_failure(error),
                _ => invalid("COUNT preparation has a stale selected binding"),
            })?;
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
                    work.step().map_err(compile_failure)?;
                    return Err(invalid("COUNT requires canonical value arguments"));
                };
                if !actual.exactly_equals_observed::<KernelFailure>(selected, || {
                    work.step().map_err(compile_failure)
                })? {
                    return Err(invalid(
                        "COUNT request differs from its exact selected source",
                    ));
                }
            }
            let physical_count = |ty: &FunctionValueType| {
                ty.logical_type() == ValueLogicalType::Physical
                    && ty.data_type() == &DataType::Int64
                    && !ty.nullable()
            };
            let valid = matches!(&input.selected.result_type, FunctionResultType::Scalar(ty) if physical_count(ty))
                && physical_count(contract.intermediate_type())
                && contract.state_format().as_str() == STATE_FORMAT;
            work.step().map_err(compile_failure)?;
            if !valid {
                return Err(invalid(
                    "COUNT requires its exact non-null Int64 result and state format",
                ));
            }
            work.flush().map_err(compile_failure)?;
            let prepared = Arc::new(CountKernel { contract });
            work.flush().map_err(compile_failure)?;
            Ok(prepared)
        })();
        work.finish_result(result, compile_failure)
    }
}

#[cfg(test)]
#[path = "aggregate_count_owner_compile_tests.rs"]
mod compile_first_cause_tests;

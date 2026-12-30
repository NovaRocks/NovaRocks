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

//! One real immutable owner for the installed SUM aggregate identity.
//! The window adapter handles DISTINCT per frame. Grouped DISTINCT has
//! its own mergeable aggregate owner.

use super::aggregate_sum::{SumDomain, SumKernel};
use super::registration::AggregateResolver;
use arrow_schema::DataType;
use novarocks_functions::kernel_control::{compile_failure, invalid};
use novarocks_functions::*;
use novarocks_scalar_types::{
    ArgumentControl, CallEffects, CallProofScope, CompileCheckpoints, CompilePhase,
    FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior, ObservableEffects,
    PureCompileControl, ValueLogicalType,
};
use std::sync::Arc;

const STATE_FORMAT: &str = "novarocks/sum/state-v2";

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

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use super::registration::Aggregate;
    Aggregate::exact("sum", 1, "(any)->derived")
        .display(&[
            ("bigint", "bigint"),
            ("real", "real"),
            ("double", "double"),
            ("decimal(p,s)", "decimal(38,s)"),
        ])
        .meaning(AggregateSemantics::Sum)
        .state("state-v2")
        .distinct("builtin.aggregate/multi_distinct_sum/v1")
        .install(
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
    let owner = Arc::new(SumOwner::new(name, declaration, resolver)?);
    FunctionDefinition::try_new_pure_aggregate_window(name, visibility, owner).map_err(|error| {
        FunctionCatalogError::InvalidStableIdentity {
            subject: "builtin SUM pure owner",
            value: error.to_string().into(),
        }
    })
}

struct SumOwner {
    resolver: Arc<AggregateResolver>,
    declaration: FunctionBindingDeclaration,
    implementations: Box<[PureImplementationDeclaration]>,
}

impl SumOwner {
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

fn physical(ty: &FunctionValueType, data_type: &DataType) -> bool {
    ty.logical_type() == ValueLogicalType::Physical
        && novarocks_scalar_types::arrow_data_types_exact(ty.data_type(), data_type)
}

/// The exact domain of a selected SUM: its input carrier and the result and
/// intermediate types R-SUM-exact assigns to it. Anything else is refused.
fn domain(
    source: &FunctionValueType,
    result: &FunctionValueType,
    intermediate: &FunctionValueType,
) -> Result<SumDomain, KernelFailure> {
    if !result.nullable() || !intermediate.nullable() {
        return Err(invalid(
            "SUM result and state are nullable for a group with no value",
        ));
    }
    let (domain, expected_result, expected_intermediate) =
        match (source.logical_type(), source.data_type()) {
            (
                ValueLogicalType::Physical,
                DataType::Boolean
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64,
            ) => (
                SumDomain::Integer,
                DataType::Int64,
                DataType::Decimal128(38, 0),
            ),
            (ValueLogicalType::LargeInt, DataType::FixedSizeBinary(16)) => {
                if result.logical_type() != ValueLogicalType::LargeInt
                    || result.data_type() != &DataType::FixedSizeBinary(16)
                    || !physical(intermediate, &DataType::Decimal256(76, 0))
                {
                    return Err(invalid(
                        "SUM(LARGEINT) result or state differs from its domain",
                    ));
                }
                return Ok(SumDomain::LargeInt);
            }
            (ValueLogicalType::Physical, DataType::Decimal128(_, scale)) => (
                SumDomain::Decimal,
                DataType::Decimal128(38, *scale),
                DataType::Decimal256(76, *scale),
            ),
            (ValueLogicalType::Physical, DataType::Float32 | DataType::Float64) => (
                SumDomain::Float,
                source.data_type().clone(),
                DataType::Float64,
            ),
            (ValueLogicalType::Physical, DataType::Decimal256(..)) => {
                return Err(invalid(
                    "SUM(DECIMAL256) has no exact owner until its result type is ruled",
                ));
            }
            _ => {
                return Err(invalid(
                    "SUM pure owner does not implement this input carrier",
                ));
            }
        };
    if !physical(result, &expected_result) || !physical(intermediate, &expected_intermediate) {
        return Err(invalid("SUM result or state differs from its exact domain"));
    }
    Ok(domain)
}

impl PureAggregateWindowImplementation for SumOwner {
    fn prepare_aggregate_for_window(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<SumKernel>, KernelFailure> {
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
        aggregate: Arc<SumKernel>,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        super::aggregate_window_adapter::prepare(aggregate, contract, control)
    }
}

impl FunctionBindingResolver for SumOwner {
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

impl AggregateSignatureResolver for SumOwner {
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

impl PureFunctionMetadataOwner for SumOwner {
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

impl FunctionEffectOwner for SumOwner {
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

impl PureAggregateImplementation for SumOwner {
    novarocks_functions::register_checked_pure_preparation!(aggregate, "sum-aggregate-profile-v1");

    fn installed_state_format(
        &self,
        _overload: &novarocks_functions::FunctionOverloadId,
    ) -> Option<novarocks_functions::AggregateStateFormatIdentity> {
        novarocks_functions::AggregateStateFormatIdentity::try_new(STATE_FORMAT).ok()
    }

    type Kernel = SumKernel;
    fn prepare_aggregate(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<SumKernel>, KernelFailure> {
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

impl SumOwner {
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
                    "SUM requires its original scope and no environment".into(),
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
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
        window: bool,
        validate: impl FnOnce() -> Result<(), FunctionBindingError>,
    ) -> Result<Arc<SumKernel>, KernelFailure> {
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
                    "SUM preparation differs from its exact checked call",
                ));
            }
            let supported = (window || !contract.distinct())
                && contract.order_keys().is_empty()
                && input.request.logical_argument_count == 1
                && input.request.arguments.len() == 1;
            work.step().map_err(compile_failure)?;
            if !supported {
                return Err(invalid(
                    "SUM requires one unordered value and a window adapter for DISTINCT",
                ));
            }
            work.flush().map_err(compile_failure)?;
            validate().map_err(|error| match error {
                FunctionBindingError::Control(error) => compile_failure(error),
                _ => invalid("SUM preparation has a stale selected binding"),
            })?;
            let (
                FunctionArgument::Value {
                    value_type: actual, ..
                },
                Some(FunctionArgumentType::Value(source)),
            ) = (
                &input.request.arguments[0],
                input.selected.argument_types.first(),
            )
            else {
                return Err(invalid("SUM requires one canonical value argument"));
            };
            if !actual.exactly_equals_observed::<KernelFailure>(source, || {
                work.step().map_err(compile_failure)
            })? {
                return Err(invalid(
                    "SUM request differs from its exact selected source",
                ));
            }
            let domain = domain(source, contract.final_type(), contract.intermediate_type())?;
            let state = contract.state_format().as_str() == STATE_FORMAT;
            work.step().map_err(compile_failure)?;
            if !state {
                return Err(invalid("SUM state format differs from its owner"));
            }
            work.flush().map_err(compile_failure)?;
            let prepared = Arc::new(SumKernel { contract, domain });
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

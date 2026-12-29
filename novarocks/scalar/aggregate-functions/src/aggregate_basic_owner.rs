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

//! One real immutable owner for the installed basic aggregate aggregate identity.
//! DISTINCT and encoded-source aggregate OVER retain separate obligations.

use super::{
    aggregate_basic::{BasicKernel, BasicOperation, operation, validate_contract},
    aggregate_bitwise::BitwiseKernel,
    registration::AggregateResolver,
};
use arrow_schema::DataType;
use novarocks_functions::kernel_control::{compile_failure, invalid};
use novarocks_functions::*;
use novarocks_scalar_types::{
    ArgumentControl, CallEffects, CallProofScope, CompileCheckpoints, CompilePhase,
    FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior, ObservableEffects,
    PureCompileControl,
};
use std::sync::Arc;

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
    super::aggregate_statistics::register(builder)?;
    super::aggregate_maps::register(builder)?;
    super::aggregate_reduce::register(builder)?;
    for (name, meaning) in [
        ("bitwise_and_agg", AggregateSemantics::BitwiseAnd),
        ("bitwise_or_agg", AggregateSemantics::BitwiseOr),
        ("bitwise_xor_agg", AggregateSemantics::BitwiseXor),
    ] {
        Aggregate::exact(name, 1, "(bigint)->bigint")
            .meaning(meaning)
            .display(&[("bigint", "bigint")])
            .install(
                builder,
                effects(),
                PureKernelAbi::AggregateWindowV1,
                bitwise_definition,
            )?;
    }
    Aggregate::exact("checksum", 1, "(T)->varbinary")
        .meaning(AggregateSemantics::Checksum)
        .display(&[("T", "varbinary")])
        .description("Checksum of the given values")
        .install(
            builder,
            effects(),
            PureKernelAbi::AggregateWindowV1,
            bitwise_definition,
        )?;
    Aggregate::exact("avg", 1, "(any)->derived")
        .display(&[
            ("bigint", "double"),
            ("real", "double"),
            ("double", "double"),
            ("decimal(p,s)", "decimal(38,output_scale)"),
        ])
        .meaning(AggregateSemantics::Average)
        .distinct("builtin.aggregate/multi_distinct_avg/v1")
        .install(
            builder,
            effects(),
            PureKernelAbi::AggregateWindowV1,
            definition,
        )?;
    Aggregate::exact("count_if", 1, "(any)->derived")
        .display(&[("boolean", "bigint")])
        .required()
        .meaning(AggregateSemantics::CountIf)
        .install(
            builder,
            effects(),
            PureKernelAbi::AggregateWindowV1,
            definition,
        )?;
    for (name, meaning) in [
        ("bool_and", AggregateSemantics::And),
        ("bool_or", AggregateSemantics::Or),
    ] {
        Aggregate::exact(name, 1, "(any)->derived")
            .meaning(meaning)
            .display(&[("boolean", "boolean")])
            .install(
                builder,
                effects(),
                PureKernelAbi::AggregateWindowV1,
                definition,
            )?;
    }
    for (name, meaning) in [
        ("booland_agg", AggregateSemantics::And),
        ("boolor_agg", AggregateSemantics::Or),
    ] {
        Aggregate::exact(name, 1, "(any)->derived")
            .hidden()
            .meaning(meaning)
            .install(
                builder,
                effects(),
                PureKernelAbi::AggregateWindowV1,
                definition,
            )?;
    }
    for name in [
        "variance",
        "var_pop",
        "var_samp",
        "stddev",
        "stddev_pop",
        "stddev_samp",
    ] {
        Aggregate::exact(name, 1, "(any)->derived")
            .meaning(AggregateSemantics::StatisticalMoment)
            .display(&[("bigint", "double"), ("double", "double")])
            .install(
                builder,
                effects(),
                PureKernelAbi::AggregateWindowV1,
                definition,
            )?;
    }
    for name in ["std", "variance_pop", "variance_samp"] {
        Aggregate::exact(name, 1, "(any)->derived")
            .hidden()
            .install(
                builder,
                effects(),
                PureKernelAbi::AggregateWindowV1,
                definition,
            )?;
    }
    for name in ["corr", "covar_pop", "covar_samp"] {
        Aggregate::exact(name, 2, "(any,any)->derived")
            .meaning(AggregateSemantics::StatisticalMoment)
            .display(&[("real, real", "real"), ("double, double", "double")])
            .install(
                builder,
                effects(),
                PureKernelAbi::AggregateWindowV1,
                definition,
            )?;
    }
    Ok(())
}

pub(super) fn definition(
    name: &str,
    declaration: FunctionBindingDeclaration,
    resolver: Arc<AggregateResolver>,
) -> Result<FunctionDefinition, FunctionCatalogError> {
    build(
        name,
        declaration,
        resolver,
        operation(name).expect("validated basic operation"),
    )
}

fn bitwise_definition(
    name: &str,
    declaration: FunctionBindingDeclaration,
    resolver: Arc<AggregateResolver>,
) -> Result<FunctionDefinition, FunctionCatalogError> {
    let operation = BitwiseFold(
        resolver
            .primary_semantics()
            .expect("registered bitwise operation"),
    );
    build(name, declaration, resolver, operation)
}

/// These families validate the binding, its effect scope and its exact
/// Single contract once. Only their concrete state and frame strategy differ.
pub(super) trait Fold: Copy + Send + Sync + 'static {
    type Kernel: PreparedAggregateKernel;
    fn arity(self) -> usize;
    fn accepts_arity(self, arity: usize) -> bool {
        arity == self.arity()
    }
    fn supports_distinct(self) -> bool;
    fn supports_window_distinct(self) -> bool {
        self.supports_distinct()
    }
    fn supports_order(self) -> bool {
        false
    }
    fn prepare(
        self,
        contract: Arc<AggregateCallContract>,
        work: &mut CompileCheckpoints<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<Self::Kernel>, KernelFailure>;
    fn window(
        aggregate: Arc<Self::Kernel>,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure>;
}

impl Fold for BasicOperation {
    type Kernel = BasicKernel;
    fn arity(self) -> usize {
        self.arity()
    }
    fn supports_distinct(self) -> bool {
        false
    }
    fn supports_window_distinct(self) -> bool {
        self == Self::CountIf || self.is_moment()
    }
    fn prepare(
        self,
        contract: Arc<AggregateCallContract>,
        work: &mut CompileCheckpoints<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Arc<Self::Kernel>, KernelFailure> {
        validate_contract(self, &contract, work)?;
        work.flush().map_err(compile_failure)?;
        Ok(Arc::new(BasicKernel {
            contract,
            operation: self,
        }))
    }
    fn window(
        aggregate: Arc<Self::Kernel>,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        if aggregate.operation == BasicOperation::CountIf && aggregate.contract.distinct() {
            return super::aggregate_count_window::distinct::prepare(
                &aggregate.contract,
                contract,
                true,
                control,
            );
        }
        if aggregate.operation.is_moment() && aggregate.contract.distinct() {
            return super::aggregate_window_adapter::tracked::prepare_fold(
                aggregate, contract, control,
            );
        }
        super::aggregate_window_adapter::prepare(aggregate, contract, control)
    }
}

#[derive(Clone, Copy)]
struct BitwiseFold(AggregateSemantics);

impl Fold for BitwiseFold {
    type Kernel = BitwiseKernel;
    fn arity(self) -> usize {
        1
    }
    fn supports_distinct(self) -> bool {
        true
    }
    fn prepare(
        self,
        contract: Arc<AggregateCallContract>,
        work: &mut CompileCheckpoints<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<Self::Kernel>, KernelFailure> {
        work.flush().map_err(compile_failure)?;
        BitwiseKernel::prepare(contract, self.0, control)
    }
    fn window(
        aggregate: Arc<Self::Kernel>,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        super::aggregate_fold_window::prepare_window(aggregate, contract, control)
    }
}

pub(super) fn build<O: Fold>(
    name: &str,
    declaration: FunctionBindingDeclaration,
    resolver: Arc<AggregateResolver>,
    operation: O,
) -> Result<FunctionDefinition, FunctionCatalogError> {
    let visibility = resolver.visibility();
    let owner = BasicOwner::new(declaration, resolver, operation);
    FunctionDefinition::try_new_pure_aggregate_window(name, visibility, owner).map_err(|error| {
        FunctionCatalogError::InvalidStableIdentity {
            subject: "builtin basic aggregate pure owner",
            value: error.to_string().into(),
        }
    })
}

pub(super) struct BasicOwner<O> {
    operation: O,
    resolver: Arc<AggregateResolver>,
    declaration: FunctionBindingDeclaration,
    implementations: Box<[PureImplementationDeclaration]>,
}
impl<O: Fold> BasicOwner<O> {
    pub(super) fn new(
        declaration: FunctionBindingDeclaration,
        resolver: Arc<AggregateResolver>,
        operation: O,
    ) -> Arc<Self> {
        Arc::new(Self {
            operation,
            implementations: resolver.implementations.clone(),
            resolver,
            declaration,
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

impl<O: Fold> PureAggregateWindowImplementation for BasicOwner<O> {
    fn prepare_aggregate_for_window(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<O::Kernel>, KernelFailure> {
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
        aggregate: Arc<O::Kernel>,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        O::window(aggregate, contract, control)
    }
}
impl<O: Fold> FunctionBindingResolver for BasicOwner<O> {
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
impl<O: Fold> AggregateSignatureResolver for BasicOwner<O> {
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
impl<O: Fold> PureFunctionMetadataOwner for BasicOwner<O> {
    fn admit_selected_lifecycle_profile_observed(
        &self,
        selected: &FunctionBindingSelection,
        logical_argument_count: usize,
        lifecycle: PureCallLifecycle,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        if let PureCallLifecycle::AggregateWindow { distinct, ordered } = lifecycle
            && ((ordered && !self.operation.supports_order())
                || (distinct && !self.operation.supports_window_distinct()))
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
impl<O: Fold> FunctionEffectOwner for BasicOwner<O> {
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
impl<O: Fold> PureAggregateImplementation for BasicOwner<O> {
    novarocks_functions::register_checked_pure_preparation!(
        aggregate,
        "basic-aggregate-profile-v1"
    );

    fn installed_state_format(
        &self,
        overload: &novarocks_functions::FunctionOverloadId,
    ) -> Option<novarocks_functions::AggregateStateFormatIdentity> {
        self.resolver.state(overload)
    }

    type Kernel = O::Kernel;
    fn prepare_aggregate(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<O::Kernel>, KernelFailure> {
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

impl<O: Fold> BasicOwner<O> {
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
                    "basic aggregate requires its original scope and no environment".into(),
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
    ) -> Result<Arc<O::Kernel>, KernelFailure> {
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
                    "basic aggregate preparation differs from its exact checked call",
                ));
            }
            let distinct_supported = if window {
                self.operation.supports_window_distinct()
            } else {
                self.operation.supports_distinct()
            };
            let supported = (!contract.distinct() || distinct_supported)
                && (contract.order_keys().is_empty() || self.operation.supports_order())
                && self
                    .operation
                    .accepts_arity(input.request.logical_argument_count)
                && input.request.logical_argument_count + contract.order_keys().len()
                    == input.request.arguments.len();
            work.step().map_err(compile_failure)?;
            if !supported {
                return Err(invalid(
                    "unsupported aggregate modifiers or update channels",
                ));
            }
            work.flush().map_err(compile_failure)?;
            validate().map_err(|error| match error {
                FunctionBindingError::Control(error) => compile_failure(error),
                _ => invalid("basic aggregate preparation has a stale selected binding"),
            })?;
            for (actual, selected) in input
                .request
                .arguments
                .iter()
                .zip(&input.selected.argument_types)
            {
                if matches!(selected, FunctionArgumentType::Lambda { .. }) {
                    // Both request and selection were checked by the resolver above.
                    work.step().map_err(compile_failure)?;
                    continue;
                }
                let (
                    FunctionArgument::Value {
                        value_type: actual, ..
                    },
                    FunctionArgumentType::Value(selected),
                ) = (actual, selected)
                else {
                    work.step().map_err(compile_failure)?;
                    return Err(invalid(
                        "basic aggregate requires canonical value arguments",
                    ));
                };
                if !actual.exactly_equals_observed::<KernelFailure>(selected, || {
                    work.step().map_err(compile_failure)
                })? {
                    return Err(invalid(
                        "basic aggregate request differs from its exact selected source",
                    ));
                }
            }
            let prepared = self.operation.prepare(contract, &mut work, control)?;
            work.flush().map_err(compile_failure)?;
            Ok(prepared)
        })();
        work.finish_result(result, compile_failure)
    }
}

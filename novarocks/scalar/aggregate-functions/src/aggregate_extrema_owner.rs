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

//! MIN/MAX for fixed-width, byte and composite values, plus ROW window selection.

pub(super) mod row;

use super::aggregate_extrema_dispatch::{ExtremaState, PreparedExtrema};
use super::aggregate_extrema_utf8::BytesExtremaKernel;
use super::aggregate_window_adapter::{InlineAggregateWindowKernel, TrackedWindowOwner};
use super::{
    aggregate_extrema::{CompositeExtrema, ExtremaKernel, ExtremaOperation, supported_type},
    registration::AggregateResolver,
};
use arrow_schema::DataType;
use novarocks_functions::kernel_control::{compile_failure, internal, invalid};
use novarocks_functions::*;
use novarocks_scalar_types::{
    ArgumentControl, CallEffects, CallProofScope, CompileCheckpoints, CompilePhase,
    FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior, ObservableEffects,
    PureCompileControl,
};
use std::sync::Arc;

pub(super) fn operation(name: &str) -> Option<ExtremaOperation> {
    match name {
        "min" => Some(ExtremaOperation::Min),
        "max" => Some(ExtremaOperation::Max),
        _ => None,
    }
}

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
    for (name, unary, top) in [
        ("min", AggregateSemantics::Min, AggregateSemantics::MinTopN),
        ("max", AggregateSemantics::Max, AggregateSemantics::MaxTopN),
    ] {
        super::registration::install(
            builder,
            [
                Aggregate::exact(name, 1, "(any)->derived")
                    .meaning(unary)
                    .independent_root()
                    .display(&[("T", "T")])
                    .installed(effects(), PureKernelAbi::AggregateWindowV1)?,
                Aggregate::exact(name, 2, "(any,i64)->list<any>")
                    .top_n()
                    .meaning(top)
                    .display(&[("T, bigint", "array(T)")])
                    .installed(
                        super::aggregate_n_owner::effects(),
                        PureKernelAbi::AggregateWindowV1,
                    )?,
            ],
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
    let top_n = Arc::new(super::aggregate_n_owner::NOwner::for_extrema_overload(
        name,
        declaration.clone(),
        resolver.clone(),
    ));
    let unary = Arc::new(ExtremaOwner::new(name, declaration, resolver.clone())?);
    let invalid = |error: PureCatalogError| FunctionCatalogError::InvalidStableIdentity {
        subject: "builtin MIN/MAX pure owner",
        value: error.to_string().into(),
    };
    let unary_key = resolver.overload_for(match unary.operation {
        ExtremaOperation::Min => AggregateSemantics::Min,
        ExtremaOperation::Max => AggregateSemantics::Max,
    });
    let routes = [
        PureAggregateWindowRoute::try_new(unary_key, unary.clone()).map_err(invalid)?,
        PureAggregateWindowRoute::try_new(resolver.top_n_key(), top_n).map_err(invalid)?,
    ];
    FunctionDefinition::try_new_pure_aggregate_window_routes(
        name,
        resolver.visibility(),
        unary,
        routes,
    )
    .map_err(invalid)
}
struct ExtremaOwner {
    state_format: novarocks_functions::AggregateStateFormatIdentity,
    resolver: Arc<AggregateResolver>,
    declaration: FunctionBindingDeclaration,
    implementations: Box<[PureImplementationDeclaration]>,
    operation: ExtremaOperation,
}
impl ExtremaOwner {
    fn new(
        name: &str,
        declaration: FunctionBindingDeclaration,
        resolver: Arc<AggregateResolver>,
    ) -> Result<Self, FunctionCatalogError> {
        let implementations = resolver.implementations.clone();
        let state_format = resolver.primary_state();
        let operation = operation(name).expect("registered extremum");
        Ok(Self {
            state_format,
            resolver,
            declaration,
            implementations,
            operation,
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
fn is_variable_width(carrier: &DataType) -> bool {
    matches!(
        carrier,
        DataType::Utf8 | DataType::Binary | DataType::Utf8View | DataType::BinaryView
    )
}

fn supports_source(source: &FunctionValueType) -> bool {
    let carrier = source.data_type();
    source.value_type().temporal().is_some()
        || match source.logical_type() {
            ValueLogicalType::LargeInt | ValueLogicalType::Uuid | ValueLogicalType::IpAddress => {
                carrier == &DataType::FixedSizeBinary(16)
            }
            ValueLogicalType::Physical => {
                is_variable_width(carrier)
                    || (supported_type(carrier) && carrier != &DataType::FixedSizeBinary(16))
            }
            _ => false,
        }
}

fn unsupported_window_input(selected: &FunctionBindingSelection) -> Option<&'static str> {
    let Some(FunctionArgumentType::Value(source)) = selected.argument_types.first() else {
        return None;
    };
    match (source.data_type(), source.logical_type()) {
        (DataType::Binary | DataType::BinaryView, _) => {
            Some("MIN/MAX OVER a VARBINARY value has no inline window state")
        }
        (_, ValueLogicalType::Uuid) => Some("MIN/MAX OVER a UUID value is unsupported"),
        _ => None,
    }
}

impl InlineAggregateWindowKernel for PreparedExtrema {
    // Strict replacement retains the first representation among equal keys.
    fn ignores_repetitions(&self) -> bool {
        true
    }

    fn copy_state(&self, state: &ExtremaState) -> Result<ExtremaState, KernelFailure> {
        match (self, state) {
            (PreparedExtrema::Fixed(_), ExtremaState::Fixed(value)) => {
                Ok(ExtremaState::Fixed(*value))
            }
            _ => Err(internal("MIN/MAX OVER state has no inline window copy")),
        }
    }
}

impl PureAggregateWindowImplementation for ExtremaOwner {
    fn prepare_aggregate_for_window(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<PreparedExtrema>, KernelFailure> {
        self.prepare_core(input, contract, control, true, || {
            self.validate_selected(input.selected, input.request, control)
        })
    }

    fn prepare_aggregate_for_window_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &CheckedCallEffectInput<'_>,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<PreparedExtrema>, CheckedOwnerFailure<KernelFailure>> {
        self.prepare_core(input, contract, control, true, || {
            checked.require_binding_author(self.resolver.as_ref(), input)
        })
        .map_err(CheckedOwnerFailure::Original)
    }

    fn prepare_aggregate_window(
        &self,
        aggregate: Arc<PreparedExtrema>,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        if let Some(message) = unsupported_window_input(contract.call().selected()) {
            control
                .checkpoint(CompilePhase::FunctionSpecialization, 0)
                .map_err(compile_failure)?;
            return Err(invalid(message));
        }
        if let PreparedExtrema::Row(selection) = aggregate.as_ref() {
            return row::prepare(Arc::clone(selection), contract, control);
        }
        if matches!(aggregate.as_ref(), PreparedExtrema::Bytes(_)) {
            TrackedWindowOwner::Utf8Extrema(aggregate).prepare(contract, control)
        } else {
            super::aggregate_window_adapter::prepare(aggregate, contract, control)
        }
    }
}

impl FunctionBindingResolver for ExtremaOwner {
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
impl AggregateSignatureResolver for ExtremaOwner {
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
impl PureFunctionMetadataOwner for ExtremaOwner {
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
    fn admit_selected_profile_observed(
        &self,
        selected: &FunctionBindingSelection,
        logical_argument_count: usize,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
        let [FunctionArgumentType::Value(source)] = selected.argument_types.as_ref() else {
            return Err(FunctionBindingError::InvalidBinding(
                "MIN/MAX requires one exact value channel".into(),
            ));
        };
        if logical_argument_count != 1 {
            return Err(FunctionBindingError::InvalidBinding(
                "MIN/MAX requires one logical argument".into(),
            ));
        }
        let supported = supports_source(source)
            || (PreparedCompositeComparisonRecipe::is_composite(source)
                && ExtremaOrder::supports_orderable(source, || work.step())?);
        work.step()?;
        work.finish()?;
        if !supported {
            return Err(FunctionBindingError::UnavailableImplementation(
                selected.overload.clone(),
            ));
        }
        Ok(())
    }

    fn admit_selected_lifecycle_profile_observed(
        &self,
        selected: &FunctionBindingSelection,
        logical_argument_count: usize,
        lifecycle: PureCallLifecycle,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        let PureCallLifecycle::AggregateWindow { ordered, .. } = lifecycle else {
            return self.admit_selected_profile_observed(selected, logical_argument_count, control);
        };
        if ordered {
            return Err(FunctionBindingError::UnavailableImplementation(
                selected.overload.clone(),
            ));
        }
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
        work.step()?;
        self.declaration.effect_declaration(&selected.overload)?;
        let [FunctionArgumentType::Value(source)] = selected.argument_types.as_ref() else {
            return Err(FunctionBindingError::InvalidBinding(
                "MIN/MAX window admission requires one exact value channel".into(),
            ));
        };
        if logical_argument_count != 1 {
            return Err(FunctionBindingError::InvalidBinding(
                "MIN/MAX window admission requires one logical argument".into(),
            ));
        }
        let supported = if matches!(source.data_type(), DataType::Struct(_)) {
            ExtremaOrder::supports_row_window(source, || work.step())?
        } else {
            supports_source(source) && unsupported_window_input(selected).is_none()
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
impl FunctionEffectOwner for ExtremaOwner {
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
impl PureAggregateImplementation for ExtremaOwner {
    novarocks_functions::register_checked_pure_preparation!(
        aggregate,
        "extrema-aggregate-profile-v1"
    );

    fn installed_state_format(
        &self,
        _overload: &novarocks_functions::FunctionOverloadId,
    ) -> Option<novarocks_functions::AggregateStateFormatIdentity> {
        Some(self.state_format.clone())
    }

    type Kernel = PreparedExtrema;
    fn prepare_aggregate(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<PreparedExtrema>, KernelFailure> {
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

impl ExtremaOwner {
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
                    "MIN/MAX requires its original scope and no environment".into(),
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
        for_window: bool,
        validate: impl FnOnce() -> Result<(), FunctionBindingError>,
    ) -> Result<Arc<PreparedExtrema>, KernelFailure> {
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
                    "MIN/MAX preparation differs from its exact checked call",
                ));
            }
            // DISTINCT is idempotent for these exact extrema algorithms. The
            // original merge contract still forbids repeating DISTINCT there.
            let supported = contract.order_keys().is_empty()
                && input.request.logical_argument_count == 1
                && input.request.logical_argument_count == input.request.arguments.len();
            work.step().map_err(compile_failure)?;
            if !supported {
                return Err(invalid(
                    "MIN/MAX lifecycle requires one value and no function ORDER BY",
                ));
            }
            work.flush().map_err(compile_failure)?;
            validate().map_err(|error| match error {
                FunctionBindingError::Control(error) => compile_failure(error),
                _ => invalid("MIN/MAX preparation has a stale selected binding"),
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
                    return Err(invalid("MIN/MAX requires canonical value arguments"));
                };
                if !actual.exactly_equals_observed::<KernelFailure>(selected, || {
                    work.step().map_err(compile_failure)
                })? {
                    return Err(invalid(
                        "MIN/MAX request differs from its exact selected source",
                    ));
                }
            }
            let Some(FunctionArgumentType::Value(source)) = input.selected.argument_types.first()
            else {
                return Err(invalid("MIN/MAX requires its selected value channel"));
            };
            if for_window && matches!(source.data_type(), DataType::Struct(_)) {
                return row::selection(source, contract, self.operation, &mut work);
            }
            if !for_window && PreparedCompositeComparisonRecipe::is_composite(source) {
                use super::aggregate_any_value::matches_nullable_source;
                if contract.state_format() != &self.state_format
                    || !matches_nullable_source(source, contract.final_type(), &mut work)?
                    || !matches_nullable_source(source, contract.intermediate_type(), &mut work)?
                {
                    return Err(invalid(
                        "composite MIN/MAX requires a nullable complete state",
                    ));
                }
                let order = ExtremaOrder::prepare_orderable(source, || {
                    work.step().map_err(compile_failure)
                })?
                .ok_or_else(|| invalid("MIN/MAX requires an orderable composite"))?;
                return Ok(Arc::new(PreparedExtrema::Composite(CompositeExtrema {
                    contract,
                    operation: self.operation,
                    order: Arc::new(order),
                })));
            }
            let temporal = source.value_type().temporal();
            let variable_width = is_variable_width(source.data_type());
            let supported = supports_source(source);
            work.step().map_err(compile_failure)?;
            if !supported {
                return Err(invalid(
                    "MIN/MAX pure owner does not implement this input carrier",
                ));
            }
            let final_type = contract.final_type();
            let intermediate = contract.intermediate_type();
            let state_carrier = match source.data_type() {
                DataType::Utf8View => &DataType::Utf8,
                DataType::BinaryView => &DataType::Binary,
                original => original,
            };
            let exact = contract.state_format() == &self.state_format
                && final_type.nullable()
                && intermediate.nullable()
                && source.logical_type() == final_type.logical_type()
                && source.logical_type() == intermediate.logical_type()
                && temporal == final_type.value_type().temporal()
                && temporal == intermediate.value_type().temporal()
                && (!variable_width
                    || source.value_type().kind() == intermediate.value_type().kind());
            work.step().map_err(compile_failure)?;
            if !exact
                || !novarocks_scalar_types::arrow_data_types_exact_observed::<KernelFailure>(
                    source.data_type(),
                    final_type.data_type(),
                    || work.step().map_err(compile_failure),
                )?
                || !novarocks_scalar_types::arrow_data_types_exact_observed::<KernelFailure>(
                    state_carrier,
                    intermediate.data_type(),
                    || work.step().map_err(compile_failure),
                )?
            {
                return Err(invalid(
                    "MIN/MAX result and state differ from their complete source domain",
                ));
            }
            work.flush().map_err(compile_failure)?;
            let prepared = if variable_width {
                PreparedExtrema::Bytes(BytesExtremaKernel {
                    contract,
                    operation: self.operation,
                })
            } else {
                PreparedExtrema::Fixed(ExtremaKernel {
                    contract,
                    operation: self.operation,
                })
            };
            let prepared = Arc::new(prepared);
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

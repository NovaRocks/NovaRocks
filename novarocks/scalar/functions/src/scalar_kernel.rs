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

//! Pure immutable scalar preparation and instance-owned batch invocation.
//! An ordinary kernel receives evaluated values, never an expression arena.

use std::{fmt, sync::Arc};

use arrow_array::new_empty_array;
use novarocks_scalar_types::{
    ArgumentControl, CallEffects, CompilePhase, DecimalOverflowPolicy, ExpressionEffectContext,
    FunctionIntrinsicRowError, FunctionKind, FunctionValueType, PureCompileControl,
    SemanticParameters,
};

use crate::{
    CallEffectInput, EvaluatedArgument, FunctionArgumentType, FunctionBindingError,
    FunctionBindingResolver, FunctionBindingSelection, FunctionEffectOwner, FunctionId,
    FunctionResultType, FunctionSpecializationFailure, KernelEvaluationControl, KernelFailure,
    RefinedCallEffects, ScopedExpressionEffects, SelectedValues, Selection,
};

use crate::kernel_control::{internal, invalid};
use crate::kernel_input::{EvaluationCheckpoints, logical_is_null, validate_argument_observed};

/// Ordinary scalar preparation retains the same checked call authority.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScalarCallContract(crate::FunctionCallContract);
impl ScalarCallContract {
    pub fn from_refined(
        input: CallEffectInput<'_>,
        receipt: &RefinedCallEffects<'_>,
        selected: Arc<FunctionBindingSelection>,
        control: &dyn PureCompileControl,
    ) -> Result<Self, KernelFailure> {
        if input.kind != FunctionKind::Scalar || input.selected.aggregate.is_some() {
            return Err(invalid(
                "ordinary scalar preparation requires a scalar binding",
            ));
        }
        if !matches!(
            receipt.facts().argument_control,
            ArgumentControl::Eager | ArgumentControl::TypeOnly | ArgumentControl::OrderedNull
        ) {
            return Err(invalid(
                "guarded, higher-order and relational calls require their own control ABI",
            ));
        }
        crate::FunctionCallContract::from_refined(input, receipt, selected, control).map(Self)
    }
    pub(crate) fn from_refined_invocation(
        input: CallEffectInput<'_>,
        receipt: &RefinedCallEffects<'_>,
        selected: Arc<FunctionBindingSelection>,
        control: &dyn PureCompileControl,
    ) -> Result<Self, KernelFailure> {
        if input.kind != FunctionKind::Scalar
            || input.selected.aggregate.is_some()
            || !matches!(
                receipt.facts().argument_control,
                ArgumentControl::Eager | ArgumentControl::NoArguments
            )
        {
            return Err(invalid(
                "whole-invocation scalar requires its exact argument demand",
            ));
        }
        crate::FunctionCallContract::from_refined(input, receipt, selected, control).map(Self)
    }
    pub const fn call(&self) -> &crate::FunctionCallContract {
        &self.0
    }
    pub const fn function_id(&self) -> &FunctionId {
        self.0.function_id()
    }
    pub const fn context(&self) -> ExpressionEffectContext {
        match self.0.context() {
            novarocks_scalar_types::CallEffectContext::Expression(context) => context,
            novarocks_scalar_types::CallEffectContext::Relation(_) => {
                panic!("scalar contract contains a relation context")
            }
        }
    }
    pub const fn decimal_overflow_policy(&self) -> DecimalOverflowPolicy {
        self.0.decimal_overflow_policy()
    }
    pub fn selected(&self) -> &FunctionBindingSelection {
        self.0.selected()
    }
    pub const fn effects(&self) -> &CallEffects {
        self.0.effects()
    }
    pub const fn parameters(&self) -> &SemanticParameters {
        self.0.parameters()
    }
    pub fn result_type(&self) -> &FunctionValueType {
        match &self.selected().result_type {
            FunctionResultType::Scalar(result) => result,
            FunctionResultType::Relation(_) => {
                unreachable!("constructor accepts scalar results only")
            }
        }
    }
    pub fn value_argument_types(&self) -> impl ExactSizeIterator<Item = &FunctionValueType> {
        let arguments = if matches!(
            self.effects().argument_control,
            ArgumentControl::TypeOnly | ArgumentControl::NoArguments
        ) {
            &[][..]
        } else {
            self.selected().argument_types.as_ref()
        };
        arguments.iter().map(|argument| match argument {
            FunctionArgumentType::Value(value) => value,
            FunctionArgumentType::Lambda { .. } | FunctionArgumentType::CandidateGroup { .. } => {
                unreachable!("checked scalar runtime value channels")
            }
        })
    }
}

/// Exact ordered selected arguments. Logical identities remain in the checked
/// contract; equal Arrow carriers never reselect an overload or erase them.
#[derive(Clone, Copy, Debug)]
pub struct ScalarCallInput<'call, 'a> {
    contract: &'call ScalarCallContract,
    selection: Selection<'a>,
    arguments: &'a [EvaluatedArgument<'a>],
}
impl<'call, 'a> ScalarCallInput<'call, 'a> {
    pub const fn contract(self) -> &'call ScalarCallContract {
        self.contract
    }
    pub const fn selection(self) -> Selection<'a> {
        self.selection
    }
    pub const fn arguments(self) -> &'a [EvaluatedArgument<'a>] {
        self.arguments
    }
}

/// Immutable implementation preparation can be shared by drivers. It owns no
/// mutable instance, task, connector, credentials or expression lookup. The
/// exact implementation owner supplies this object after pure specialization.
/// Dispatch is once per selected batch, not once per row.
pub trait PreparedScalarKernel: Send + Sync + fmt::Debug {
    fn contract(&self) -> &Arc<ScalarCallContract>;
    /// Each demanded row depends only on its selected arguments and the
    /// frozen call environment. Equal rows may share a result or row
    /// diagnostic. The implementation observes no selection-wide semantics
    /// and has no input-dependent whole-invocation data failure. Row errors
    /// are replayable. Physical representation and funding are checked on
    /// the actual materialized output, including repeated dictionary values.
    ///
    /// This is a local implementation proof. The caller must still check the
    /// bound effects, control domain, and equivalence of every argument.
    fn permits_selected_row_reuse(&self) -> bool {
        false
    }
    /// Scalar (one borrowed Arrow row) and Column are equivalent at this
    /// selected argument position. Callers still prove per-row independence
    /// and preserve the original invocation's effects and source custody.
    fn supports_scalar_broadcast(&self, _ordinal: usize) -> bool {
        false
    }
    /// Closed pure source of the complete original wrapper invocation.
    /// None explicitly leaves this source unproved; a positive source's
    /// arithmetic/model refusal must never be converted back to None.
    fn invocation_resource_profile(&self) -> Option<crate::ScalarInvocationResourceProfile> {
        None
    }
    /// Complete lifetime retained bound of one boxed instance: inline body and
    /// all bounded owned heap, including growth on error exits. The host
    /// authorizes construction and remaining mutation headroom before any
    /// allocation; post-call checking cannot recover an exceeded hard limit.
    fn instance_retained_upper_bound(&self) -> usize;
    fn create_instance(&self) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure>;
    /// Exact requested Layout size of the instance's real std Box. Zero
    /// preserves existing owners; a nonzero owner requires actual opaque
    /// admission before construction and retains it until Box deallocation.
    fn instance_inline_allocation_bytes(&self) -> usize {
        0
    }
    /// Optional folding has no evaluation host. An operation can require one
    /// for temporary storage even when its instance has no inline charge.
    fn requires_opaque_allocation_host(&self) -> bool {
        self.instance_inline_allocation_bytes() != 0
    }
    /// Borrow a real host capability. Existing fixed instances preserve their
    /// original construction; owners requiring backing refuse a missing host.
    fn create_instance_with_allocator(
        &self,
        _allocator: Option<Arc<dyn crate::AggregateStateAllocator>>,
    ) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        self.create_instance()
    }
}

pub type CheckedScalarPreparation<O> = for<'a, 'b> fn(
    &O,
    CallEffectInput<'a>,
    &crate::CheckedCallEffectInput<'b>,
    Arc<ScalarCallContract>,
    &dyn PureCompileControl,
) -> Result<
    Arc<dyn PreparedScalarKernel>,
    crate::CheckedOwnerFailure<KernelFailure>,
>;

/// One exact immutable owner supplies binding validation, effect refinement
/// and pure preparation. Invalid constant row data remains a delayed recipe;
/// cancellation, resource and internal failures are immediate outer failures.
pub trait PureScalarImplementation:
    FunctionBindingResolver + FunctionEffectOwner<Error = FunctionBindingError>
{
    fn may_raise_invocation_data(&self, _overload: &crate::FunctionOverloadId) -> bool {
        false
    }
    fn prepare_scalar(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<ScalarCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure>;
    /// Registered production entry point for this exact overload.
    fn checked_scalar_preparation(
        &self,
        _overload: &crate::FunctionOverloadId,
    ) -> Option<crate::CheckedPureRoute<CheckedScalarPreparation<Self>>>
    where
        Self: Sized,
    {
        None
    }

    fn prepare_scalar_checked(
        &self,
        _input: CallEffectInput<'_>,
        _checked: &crate::CheckedCallEffectInput<'_>,
        _contract: Arc<ScalarCallContract>,
        _control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, crate::CheckedOwnerFailure<KernelFailure>> {
        Err(crate::CheckedOwnerFailure::UnconvertedOwner)
    }
}

/// One exact-owner preparation and complete use effects. The temporary
/// refinement receipt and compile control are never retained in this result.
#[derive(Debug)]
pub struct ScalarSpecialization {
    prepared: Arc<dyn PreparedScalarKernel>,
    effects: ScopedExpressionEffects,
}
impl ScalarSpecialization {
    pub fn prepared(&self) -> &Arc<dyn PreparedScalarKernel> {
        &self.prepared
    }
    pub const fn effects(&self) -> ScopedExpressionEffects {
        self.effects
    }
    pub fn into_prepared(self) -> Arc<dyn PreparedScalarKernel> {
        self.prepared
    }
}

/// FE's fresh exact-owner entry. Supplied child effects must already include
/// every required child/domain; a function's own no-error fact cannot erase
/// an argument's failure, state or observable effect.
pub fn specialize_scalar<O: PureScalarImplementation + ?Sized>(
    owner: &O,
    input: CallEffectInput<'_>,
    selected: Arc<FunctionBindingSelection>,
    arguments: ScopedExpressionEffects,
    control: &dyn PureCompileControl,
) -> Result<ScalarSpecialization, FunctionSpecializationFailure> {
    specialize_scalar_once(owner, input, selected, None, arguments, control)
}

/// BE's frozen exact-owner entry. Refine once, compare every frozen fact,
/// compose children in this use's scope, and prepare through that same owner.
/// Inaccurate facts or scopes fail before invoking the implementation prepare.
pub fn specialize_frozen_scalar<O: PureScalarImplementation + ?Sized>(
    owner: &O,
    input: CallEffectInput<'_>,
    selected: Arc<FunctionBindingSelection>,
    frozen: &CallEffects,
    arguments: ScopedExpressionEffects,
    control: &dyn PureCompileControl,
) -> Result<ScalarSpecialization, FunctionSpecializationFailure> {
    specialize_scalar_once(owner, input, selected, Some(frozen), arguments, control)
}

fn specialize_scalar_once<O: PureScalarImplementation + ?Sized>(
    owner: &O,
    input: CallEffectInput<'_>,
    selected: Arc<FunctionBindingSelection>,
    frozen: Option<&CallEffects>,
    arguments: ScopedExpressionEffects,
    control: &dyn PureCompileControl,
) -> Result<ScalarSpecialization, FunctionSpecializationFailure> {
    let (receipt, effects) = crate::specialization::refine_once_for_specialization(
        owner, input, frozen, arguments, control,
    )?;
    let effects = if owner.may_raise_invocation_data(&selected.overload) {
        effects.with_invocation_data_capability()
    } else {
        effects
    };
    finish_scalar_specialization(input, selected, receipt, effects, control, |contract| {
        owner
            .prepare_scalar(input, contract, control)
            .map_err(FunctionSpecializationFailure::from)
    })
}

fn finish_scalar_specialization<E: From<FunctionSpecializationFailure>>(
    input: CallEffectInput<'_>,
    selected: Arc<FunctionBindingSelection>,
    receipt: RefinedCallEffects<'_>,
    effects: ScopedExpressionEffects,
    control: &dyn PureCompileControl,
    prepare: impl FnOnce(Arc<ScalarCallContract>) -> Result<Arc<dyn PreparedScalarKernel>, E>,
) -> Result<ScalarSpecialization, E> {
    let contract = Arc::new(
        ScalarCallContract::from_refined(input, &receipt, selected, control)
            .map_err(FunctionSpecializationFailure::from)?,
    );
    let prepared = prepare(contract.clone())?;
    if !Arc::ptr_eq(prepared.contract(), &contract) {
        return Err(E::from(FunctionSpecializationFailure::Kernel(internal(
            "scalar preparation replaced its exact immutable contract",
        ))));
    }
    control
        .checkpoint(CompilePhase::FunctionSpecialization, 0)
        .map_err(FunctionSpecializationFailure::Control)
        .map_err(E::from)?;
    Ok(ScalarSpecialization { prepared, effects })
}

impl From<FunctionSpecializationFailure>
    for crate::CheckedOwnerFailure<FunctionSpecializationFailure>
{
    fn from(error: FunctionSpecializationFailure) -> Self {
        Self::Original(error)
    }
}

pub(crate) fn specialize_scalar_checked<O: PureScalarImplementation + ?Sized>(
    owner: &O,
    checked: &crate::CheckedCallEffectInput<'_>,
    input: CallEffectInput<'_>,
    selected: Arc<FunctionBindingSelection>,
    frozen: Option<&CallEffects>,
    arguments: ScopedExpressionEffects,
    control: &dyn PureCompileControl,
) -> Result<ScalarSpecialization, crate::CheckedOwnerFailure<FunctionSpecializationFailure>> {
    // Same original specialization entry, and ONE original refinement parser.
    control
        .checkpoint(CompilePhase::FunctionSpecialization, 0)
        .map_err(FunctionSpecializationFailure::Control)?;
    let owner_adapter = crate::specialization::CheckedEffectAdapter { owner, checked };
    let receipt = match frozen {
        Some(frozen) => crate::validate_frozen_call_effects(&owner_adapter, input, frozen, control),
        None => crate::refine_call_effects(&owner_adapter, input, control),
    }
    .map_err(crate::specialization::checked_refinement_failure)?;
    let effects = receipt
        .compose_for_use(input, arguments)
        .map_err(FunctionSpecializationFailure::Effects)?;
    let effects = if owner.may_raise_invocation_data(&selected.overload) {
        effects.with_invocation_data_capability()
    } else {
        effects
    };
    finish_scalar_specialization(input, selected, receipt, effects, control, |contract| {
        owner
            .prepare_scalar_checked(input, checked, contract, control)
            .map_err(|error| match error {
                crate::CheckedOwnerFailure::Original(error) => {
                    crate::CheckedOwnerFailure::Original(FunctionSpecializationFailure::from(error))
                }
                crate::CheckedOwnerFailure::UnconvertedOwner => {
                    crate::CheckedOwnerFailure::UnconvertedOwner
                }
            })
    })
}

/// Mutable state belongs to one expression use in one evaluation instance.
/// FE folding and each driver instantiate separately; cloning preparation
/// cannot clone or replay successful RNG/warning/wait effects.
pub trait ScalarKernelInstance: Send {
    fn evaluate<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure>;
    /// O(1), exact known retained bytes for host reconciliation. The host
    /// supplies headroom for a bounded mutation before calling evaluate.
    fn retained_bytes(&self) -> usize;
}

/// Runtime wrapper retains the exact preparation and validates the selected
/// carrier on both sides of the implementation. Child errors must already be
/// resolved by the expression controller. Strict NULL demand is also decided
/// there; a strict kernel never receives rows skipped for SQL NULL inputs.
pub struct ScalarEvaluationInstance {
    // Drop mutable state while its exact immutable preparation is still alive.
    instance: Box<dyn ScalarKernelInstance>,
    _prepared: Arc<dyn PreparedScalarKernel>,
    contract: Arc<ScalarCallContract>,
    retained_upper_bound: usize,
    failed: bool,
    // The instance Box is destroyed before its actual opaque charge.
    _inline_charge: Option<crate::opaque_memory::OpaqueRetainedCharge>,
}
impl ScalarEvaluationInstance {
    pub fn instantiate(prepared: Arc<dyn PreparedScalarKernel>) -> Result<Self, KernelFailure> {
        Self::instantiate_with_allocator(prepared, None)
    }
    pub fn instantiate_with_allocator(
        prepared: Arc<dyn PreparedScalarKernel>,
        allocator: Option<Arc<dyn crate::AggregateStateAllocator>>,
    ) -> Result<Self, KernelFailure> {
        let contract = Arc::clone(prepared.contract());
        let retained_upper_bound = prepared.instance_retained_upper_bound();
        // Reject an unrepresentable lifetime charge before creating state.
        std::mem::size_of::<Self>()
            .checked_add(retained_upper_bound)
            .ok_or(KernelFailure::ResourceExhausted)?;
        let inline_bytes = prepared.instance_inline_allocation_bytes();
        let mut inline_charge = if inline_bytes == 0 {
            None
        } else {
            let actual = allocator.as_ref().cloned().ok_or_else(|| {
                invalid(&format!(
                    "{} requires an actual scalar opaque allocation host",
                    contract.function_id().as_str(),
                ))
            })?;
            if actual.opaque_allocation_host().is_none() {
                return Err(invalid(&format!(
                    "{} requires an actual scalar opaque allocation host",
                    contract.function_id().as_str(),
                )));
            }
            Some(crate::opaque_memory::OpaqueRetainedCharge::try_new(actual)?)
        };
        let mut reservation = inline_charge
            .as_ref()
            .map(|charge| charge.reserve_operation(inline_bytes))
            .transpose()?;
        let instance = prepared.create_instance_with_allocator(allocator)?;
        if let (Some(charge), Some(reservation)) = (&mut inline_charge, &mut reservation) {
            charge.reconcile_under_reservation(inline_bytes, reservation)?;
        }
        if instance.retained_bytes() > retained_upper_bound {
            return Err(internal(
                "new scalar instance exceeded its authorized bound",
            ));
        }
        Ok(Self {
            _prepared: prepared,
            contract,
            retained_upper_bound,
            instance,
            failed: false,
            _inline_charge: inline_charge,
        })
    }
    pub fn contract(&self) -> &ScalarCallContract {
        &self.contract
    }
    pub fn invocation_resource_profile(&self) -> Option<crate::ScalarInvocationResourceProfile> {
        self._prepared.invocation_resource_profile()
    }
    pub fn permits_selected_row_reuse(&self) -> bool {
        self._prepared.permits_selected_row_reuse()
    }
    pub fn supports_scalar_broadcast(&self, ordinal: usize) -> bool {
        self._prepared.supports_scalar_broadcast(ordinal)
    }
    pub fn retained_bytes(&self) -> Result<usize, KernelFailure> {
        let bytes = self.instance.retained_bytes();
        if bytes > self.retained_upper_bound {
            return Err(internal(
                "scalar instance exceeded its lifetime retained bound",
            ));
        }
        // The immutable upper bound was checked before instance creation.
        Ok(std::mem::size_of::<Self>() + bytes)
    }
    /// Shared preparation backing is accounted by its immutable owner. This
    /// bound covers this wrapper's inline body plus its one owned boxed state.
    pub fn retained_upper_bound(&self) -> usize {
        std::mem::size_of::<Self>() + self.retained_upper_bound
    }
    pub fn evaluate<'a>(
        &mut self,
        selection: Selection<'a>,
        arguments: &'a [EvaluatedArgument<'a>],
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        if self.failed {
            return Err(KernelFailure::InstanceFailed);
        }
        let result = self.evaluate_once(selection, arguments, control);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn evaluate_once<'a>(
        &mut self,
        selection: Selection<'a>,
        arguments: &'a [EvaluatedArgument<'a>],
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        evaluate_scalar_once(
            self.instance.as_mut(),
            &self.contract,
            self.retained_upper_bound,
            selection,
            arguments,
            false,
            control,
        )
    }
}

/// ONE original scalar argument/output validation and lifecycle traversal.
/// Every originating outer failure ends fallible validation. The owning
/// runtime still settles its resource scope after this call returns.
pub(crate) trait ScalarInvocationRuntime<E> {
    fn invoke<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, E>;
    fn retained_bytes(&self) -> usize;
}
impl ScalarInvocationRuntime<KernelFailure> for dyn ScalarKernelInstance {
    fn invoke<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        self.evaluate(input, control)
    }
    fn retained_bytes(&self) -> usize {
        ScalarKernelInstance::retained_bytes(self)
    }
}
pub(crate) fn evaluate_scalar_once<'a, E: From<KernelFailure>>(
    instance: &mut (impl ScalarInvocationRuntime<E> + ?Sized),
    contract: &ScalarCallContract,
    retained_upper_bound: usize,
    selection: Selection<'a>,
    arguments: &'a [EvaluatedArgument<'a>],
    invoke_empty: bool,
    control: &dyn KernelEvaluationControl,
) -> Result<SelectedValues<'a>, E> {
    control.checkpoint(0)?;
    let expected = contract.value_argument_types();
    if arguments.len() != expected.len() {
        return Err(E::from(invalid(
            "evaluated scalar arguments differ from the exact call shape",
        )));
    }
    for (argument, ty) in arguments.iter().zip(expected) {
        validate_argument_observed(*argument, selection, ty, control)?;
    }
    if selection.is_empty() && !invoke_empty {
        return SelectedValues::try_new(
            selection,
            contract.result_type().data_type(),
            new_empty_array(contract.result_type().data_type()),
            Box::default(),
        )
        .map_err(|_| E::from(internal("empty scalar result violates its contract")));
    }
    let output = instance.invoke(
        ScalarCallInput {
            contract,
            selection,
            arguments,
        },
        control,
    )?;
    if instance.retained_bytes() > retained_upper_bound {
        return Err(E::from(internal(
            "scalar instance exceeded its lifetime retained bound",
        )));
    }
    validate_scalar_output_observed(&output, selection, contract, control)?;
    control.checkpoint(0)?;
    Ok(output)
}

/// The one successful scalar output validator, shared by both explicit
/// invocation entries. Failure transport is decided before this author runs.
pub(crate) fn validate_scalar_output_observed(
    output: &SelectedValues<'_>,
    selection: Selection<'_>,
    contract: &ScalarCallContract,
    control: &dyn KernelEvaluationControl,
) -> Result<(), KernelFailure> {
    if !output.errors().is_empty()
        && contract.effects().own_row_error != FunctionIntrinsicRowError::MayRaise
    {
        return Err(internal(
            "never-failing scalar implementation returned a row data error",
        ));
    }
    let mut work = EvaluationCheckpoints::new(control);
    if !output
        .selection()
        .same_rows_observed(selection, || work.step())?
        || !novarocks_scalar_types::arrow_data_types_exact_observed::<KernelFailure>(
            output.values().data_type(),
            contract.result_type().data_type(),
            || work.step(),
        )?
    {
        return Err(internal(
            "scalar implementation returned an unrelated selection or type",
        ));
    }
    work.finish()?;
    if !contract.result_type().nullable() {
        let mut work = EvaluationCheckpoints::new(control);
        let mut errors = output.errors().iter().peekable();
        for row in 0..output.values().len() {
            if errors
                .peek()
                .is_some_and(|error| error.selected_ordinal() == row)
            {
                errors.next();
                work.step()?;
            } else if logical_is_null(output.values().as_ref(), row, 1, &mut work)? {
                return Err(internal(
                    "non-null scalar implementation returned a successful SQL NULL",
                ));
            }
        }
        work.finish()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "scalar_kernel/specialization_tests.rs"]
mod specialization_tests;

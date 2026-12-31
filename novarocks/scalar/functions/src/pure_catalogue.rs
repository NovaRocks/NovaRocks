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

//! Atomic exact-owner registration and pure-sealed process composition.
//! Local handles are resolved here and never encoded into the plan wire.

use std::{collections::BTreeMap, fmt, sync::Arc};

use novarocks_scalar_types::{
    ArgumentControl, CallEffects, CompileCheckpoints, CompilePhase, ExpressionEffects,
    FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior, ObservableEffects,
    PureCompileControl,
};
use sha2::{Digest, Sha256};

use crate::*;

/// Stable compatibility identity of actual implementation code, not an address
/// or a second logical function/overload identity.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PureImplementationId(Box<str>);
impl PureImplementationId {
    pub fn try_new(value: impl AsRef<str>) -> Result<Self, FunctionCatalogError> {
        crate::validate_stable_identity("pure function implementation", value.as_ref())?;
        Ok(Self(value.as_ref().into()))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Each variant names a complete typed lifecycle ABI, including aggregate
/// OVER support from the same aggregate owner. The version is independent of
/// any implementation identity and contributes to the sealed pure catalogue digest.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum PureKernelAbi {
    ScalarV1,
    ScalarInvocationV1,
    HigherOrderV1,
    AggregateV1,
    AggregateWindowV1,
    WindowV1,
    TableV1,
    ControlIntrinsicV1,
}
/// Actual SQL invocation lifecycle, selected by the original call constructor.
/// This is compile-time source evidence, not a wire ABI or a name classifier.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PureCallLifecycle {
    Scalar,
    Aggregate,
    AggregateModifiers { distinct: bool, ordered: bool },
    AggregateWindow { distinct: bool, ordered: bool },
    Window,
    Table,
}
impl PureCallLifecycle {
    pub const fn from_kind(kind: FunctionKind) -> Self {
        match kind {
            FunctionKind::Scalar => Self::Scalar,
            FunctionKind::Aggregate => Self::Aggregate,
            FunctionKind::Window => Self::Window,
            FunctionKind::Table => Self::Table,
        }
    }
    const fn accepts(self, abi: PureKernelAbi) -> bool {
        matches!(
            (self, abi),
            (
                Self::Scalar,
                PureKernelAbi::ScalarV1
                    | PureKernelAbi::ScalarInvocationV1
                    | PureKernelAbi::HigherOrderV1
                    | PureKernelAbi::ControlIntrinsicV1
            ) | (
                Self::Aggregate | Self::AggregateModifiers { .. },
                PureKernelAbi::AggregateV1 | PureKernelAbi::AggregateWindowV1
            ) | (
                Self::AggregateWindow { .. },
                PureKernelAbi::AggregateWindowV1
            ) | (Self::Window, PureKernelAbi::WindowV1)
                | (Self::Table, PureKernelAbi::TableV1)
        )
    }
}

impl PureKernelAbi {
    /// Stable typed capability, independent of names or payload samples.
    pub const fn may_raise_invocation_data(self) -> bool {
        matches!(self, Self::ScalarInvocationV1)
    }
    const fn tag(self) -> u8 {
        match self {
            Self::ScalarV1 => 1,
            Self::ScalarInvocationV1 => 8,
            Self::HigherOrderV1 => 2,
            Self::AggregateV1 => 3,
            Self::AggregateWindowV1 => 4,
            Self::WindowV1 => 5,
            Self::TableV1 => 6,
            Self::ControlIntrinsicV1 => 7,
        }
    }
    fn accepts_preparation(self, options: &PureCallPreparation) -> bool {
        matches!(
            (self, options),
            (
                Self::ScalarV1 | Self::ScalarInvocationV1,
                PureCallPreparation::Scalar { .. }
            ) | (Self::HigherOrderV1, PureCallPreparation::HigherOrder(_))
                | (
                    Self::AggregateV1 | Self::AggregateWindowV1,
                    PureCallPreparation::Aggregate { .. },
                )
                | (
                    Self::AggregateWindowV1,
                    PureCallPreparation::AggregateWindow { .. }
                )
                | (Self::WindowV1, PureCallPreparation::Window { .. })
                | (Self::TableV1, PureCallPreparation::Table { .. })
                | (
                    Self::ControlIntrinsicV1,
                    PureCallPreparation::ControlIntrinsic { .. }
                )
        )
    }
    fn accepts(self, kind: FunctionKind, base: &FunctionEffectDeclaration) -> bool {
        match self {
            Self::ScalarV1 => {
                kind == FunctionKind::Scalar
                    && matches!(
                        base.argument_control,
                        ArgumentControl::Eager
                            | ArgumentControl::TypeOnly
                            | ArgumentControl::OrderedNull
                    )
            }
            Self::ScalarInvocationV1 => {
                kind == FunctionKind::Scalar
                    && matches!(
                        base.argument_control,
                        ArgumentControl::Eager | ArgumentControl::NoArguments
                    )
                    && base.null_behavior == FunctionNullBehavior::CalledOnNull
            }
            Self::HigherOrderV1 => {
                kind == FunctionKind::Scalar
                    && matches!(base.argument_control, ArgumentControl::HigherOrder { .. })
            }
            Self::AggregateV1 | Self::AggregateWindowV1 => {
                kind == FunctionKind::Aggregate
                    && base.argument_control == ArgumentControl::Aggregate
            }
            Self::WindowV1 => {
                kind == FunctionKind::Window && base.argument_control == ArgumentControl::Window
            }
            Self::TableV1 => {
                kind == FunctionKind::Table && base.argument_control == ArgumentControl::Table
            }
            Self::ControlIntrinsicV1 => {
                kind == FunctionKind::Scalar
                    && matches!(
                        base.argument_control,
                        ArgumentControl::If
                            | ArgumentControl::Coalesce
                            | ArgumentControl::NullIf
                            | ArgumentControl::Try
                            | ArgumentControl::SimpleCase
                            | ArgumentControl::SearchedCase
                            | ArgumentControl::OrderedRegexp
                            | ArgumentControl::JsonPath
                            | ArgumentControl::CandidateGroup
                    )
                    && match base.argument_control {
                        ArgumentControl::OrderedRegexp
                        | ArgumentControl::JsonPath
                        | ArgumentControl::NullIf
                        | ArgumentControl::CandidateGroup => {
                            base.own_row_error == FunctionIntrinsicRowError::MayRaise
                        }
                        _ => base.own_row_error == FunctionIntrinsicRowError::NoRowError,
                    }
                    && base.instance_state == FunctionInstanceState::None
                    && base.observable_effects == ObservableEffects::NONE
                    && base.null_behavior == FunctionNullBehavior::ControlDefined
                    && if base.argument_control == ArgumentControl::JsonPath {
                        use novarocks_scalar_types::SemanticParameterKey;
                        base.value_stability == FunctionVolatility::Stable
                            && *base.environment_dependencies
                                == [
                                    SemanticParameterKey::StatementStartUtc,
                                    SemanticParameterKey::TimeZone,
                                ]
                    } else {
                        base.environment_dependencies.is_empty()
                            && base.value_stability == FunctionVolatility::Immutable
                    }
            }
        }
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct PureImplementationDeclaration {
    pub overload: FunctionOverloadId,
    pub implementation: PureImplementationId,
    pub abi: PureKernelAbi,
}

/// Scope-independent facts for the exact installed scalar invocation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StaticScalarCallEffects {
    pub own_effects: ExpressionEffects,
    pub argument_control: ArgumentControl,
}

/// Borrowed base metadata from one actually installed pure overload.
/// This can author invocation control topology, but does not validate a full
/// selected signature, refine effects/environment or authorize execution.
/// Fresh selected preparation against this same catalog remains mandatory.
pub struct PureOverloadDeclaration<'a> {
    attachment: &'a PureFunctionAttachment,
    implementation_index: usize,
    effects: &'a FunctionEffectDeclaration,
}
impl<'a> PureOverloadDeclaration<'a> {
    pub fn implementation(&self) -> &PureImplementationDeclaration {
        self.checked_installation()
            .map(|entry| &entry.identity.implementation)
            .unwrap_or(&self.attachment.implementations[self.implementation_index])
    }
    fn adapter(&self) -> &dyn InstalledPureOwner {
        self.checked_installation()
            .map(|entry| entry.adapter.as_ref())
            .unwrap_or(self.attachment.owner.as_ref())
    }

    fn profile(&self) -> &dyn PureFunctionMetadataOwner {
        if let Some(entry) = self.checked_installation() {
            return entry
                .adapter
                .overload_profile(&entry.identity.implementation.overload)
                .unwrap_or(entry.profile.as_ref());
        }
        self.attachment
            .owner
            .overload_profile(&self.implementation().overload)
            .unwrap_or(self.attachment.metadata_owner.as_ref())
    }

    pub fn checked_installation(&self) -> Option<&'a CheckedPureInstallation> {
        self.attachment.checked_entry(self.implementation_index)
    }

    pub const fn effects(&self) -> &FunctionEffectDeclaration {
        self.effects
    }
    /// Bind only the preimage registered by this selected implementation.
    /// Non-scalar lifecycles and scalar authors without a hook offer no range.
    pub fn bind_preimage(
        &self,
        selected: &FunctionBindingSelection,
        argument: usize,
        constants: &[preimage::Constant<'_>],
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Option<preimage::BoundPreimage>, FunctionBindingError> {
        work.step()?;
        if selected.overload != self.implementation().overload {
            return Err(FunctionBindingError::InvalidBinding(
                "preimage lookup differs from the selected overload".into(),
            ));
        }
        if self.profile().binding_declaration().kind() != FunctionKind::Scalar {
            return Ok(None);
        }
        let Some(hook) = self.profile().preimage_hook(&selected.overload, work)? else {
            return Ok(None);
        };
        work.flush()?;
        self.admit_selected_profile_observed(
            selected,
            selected.argument_types.len(),
            work.control(),
        )?;
        hook(preimage::Binding::new(selected, argument, constants, work)?)
    }

    /// Borrow original selected argument demand from the same installed owner.
    /// Only ScalarInvocationV1 can introduce original demand-zero; metadata and
    /// other ABIs retain their exact original base. No input value is evaluated.
    pub fn selected_argument_control_observed(
        &self,
        function: &FunctionId,
        selected: &FunctionBindingSelection,
        logical_argument_count: usize,
        control: &dyn PureCompileControl,
    ) -> Result<ArgumentControl, FunctionBindingError> {
        if selected.overload != self.implementation().overload
            || logical_argument_count != selected.argument_types.len()
            || function != self.profile().binding_declaration().function_id()
        {
            return Err(FunctionBindingError::InvalidBinding(
                "selected argument demand has a foreign full signature".into(),
            ));
        }
        let actual = self.profile().selected_argument_control_observed(
            function,
            selected,
            logical_argument_count,
            control,
        )?;
        novarocks_scalar_types::validate_selected_argument_control(
            self.effects.argument_control,
            actual,
        )
        .map_err(|_| {
            FunctionBindingError::InvalidBinding(
                "selected argument demand differs from its original declaration".into(),
            )
        })?;
        if actual != self.effects.argument_control
            && self.implementation().abi != PureKernelAbi::ScalarInvocationV1
        {
            return Err(FunctionBindingError::InvalidBinding(
                "original demand-zero requires its actual invocation lifecycle".into(),
            ));
        }
        Ok(actual)
    }
    /// Read conservative intrinsic facts and the selected argument control
    /// without creating a prepared kernel or binding an evaluation region.
    pub fn static_scalar_effects_observed(
        &self,
        function: &FunctionId,
        selected: &FunctionBindingSelection,
        control: &dyn PureCompileControl,
    ) -> Result<StaticScalarCallEffects, FunctionBindingError> {
        let argument_count = selected.argument_types.len();
        self.admit_selected_lifecycle_observed(
            selected,
            argument_count,
            PureCallLifecycle::Scalar,
            control,
        )?;
        let argument_control =
            self.selected_argument_control_observed(function, selected, argument_count, control)?;
        let base = self.effects();
        let (own_row_error, selected_may_raise_invocation_data) = self
            .profile()
            .static_scalar_data_effects_observed(selected, control)?;
        let may_raise_invocation_data = self.implementation().abi.may_raise_invocation_data()
            || selected_may_raise_invocation_data;
        Ok(StaticScalarCallEffects {
            own_effects: ExpressionEffects {
                value_stability: base.value_stability,
                may_raise_row_error: own_row_error == FunctionIntrinsicRowError::MayRaise,
                may_raise_invocation_data,
                has_instance_state: base.instance_state != FunctionInstanceState::None,
                observable_effects: base.observable_effects,
            },
            argument_control,
        })
    }

    /// Check the actual typed registration adapter, not a manifest copied from
    /// metadata. The original selected profile is borrowed without preparation.
    /// This proves installed lifecycle/static admission only; emitted-source
    /// facts, full environment refinement and preparation remain mandatory.
    pub fn admit_selected_lifecycle_observed(
        &self,
        selected: &FunctionBindingSelection,
        logical_argument_count: usize,
        lifecycle: PureCallLifecycle,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        self.admit_selected_identity_observed(
            selected,
            logical_argument_count,
            lifecycle,
            control,
        )?;
        self.profile().admit_selected_lifecycle_profile_observed(
            selected,
            logical_argument_count,
            lifecycle,
            control,
        )
    }

    /// Check the exact identity and known lifecycle facts. Describe can use
    /// this before an original unresolved parameter has an actual value type.
    pub fn admit_selected_identity_observed(
        &self,
        selected: &FunctionBindingSelection,
        logical_argument_count: usize,
        lifecycle: PureCallLifecycle,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        control.checkpoint(CompilePhase::FunctionSpecialization, 0)?;
        let implementation = self.implementation();
        if selected.overload != implementation.overload {
            return Err(FunctionBindingError::InvalidBinding(
                "lifecycle admission differs from the exact selected overload".into(),
            ));
        }
        if !self.adapter().accepts_installed_abi(implementation.abi)
            || !lifecycle.accepts(implementation.abi)
        {
            return Err(FunctionBindingError::UnavailableImplementation(
                implementation.overload.clone(),
            ));
        }
        // Aggregate requests retain ORDER channels after the logical prefix.
        // Scalar/window/table argument lists retain exactly their logical N.
        let valid_count = match lifecycle {
            PureCallLifecycle::Aggregate
            | PureCallLifecycle::AggregateModifiers { .. }
            | PureCallLifecycle::AggregateWindow { .. } => {
                logical_argument_count <= selected.argument_types.len()
            }
            _ => logical_argument_count == selected.argument_types.len(),
        };
        if !valid_count {
            return Err(FunctionBindingError::InvalidBinding(
                "lifecycle admission differs from the original logical argument count".into(),
            ));
        }
        self.profile()
            .admit_selected_modifiers_observed(selected, lifecycle, control)
    }
    /// Check independently known channels while preserving the unresolved
    /// ordinals identified by the original Describe parameter source.
    pub fn admit_selected_partial_lifecycle_observed(
        &self,
        selected: &FunctionBindingSelection,
        logical_argument_count: usize,
        lifecycle: PureCallLifecycle,
        is_unresolved: &dyn Fn(usize) -> bool,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        self.admit_selected_identity_observed(
            selected,
            logical_argument_count,
            lifecycle,
            control,
        )?;
        self.profile().admit_partially_known_profile_observed(
            selected,
            logical_argument_count,
            lifecycle,
            is_unresolved,
            control,
        )
    }

    /// Check the actual owner's frozen semantic references without preparing
    /// a kernel, evaluating constants or refining runtime effects again.
    pub fn admit_frozen_environment_observed(
        &self,
        selected: &FunctionBindingSelection,
        environment: &[novarocks_scalar_types::SemanticParameterRef],
        parameters: &novarocks_scalar_types::SemanticParameters,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        control.checkpoint(CompilePhase::FunctionSpecialization, 0)?;
        if selected.overload != self.implementation().overload {
            return Err(FunctionBindingError::InvalidBinding(
                "environment admission differs from its exact selected overload".into(),
            ));
        }
        self.profile()
            .admit_frozen_environment_observed(selected, environment, parameters, control)
    }
    /// Borrow the exact installed metadata owner; no fresh resolution or
    /// prepared instance is constructed at this static FE admission boundary.
    pub fn admit_selected_profile_observed(
        &self,
        selected: &FunctionBindingSelection,
        logical_argument_count: usize,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        control.checkpoint(CompilePhase::FunctionSpecialization, 0)?;
        if selected.overload != self.implementation().overload
            || selected.argument_types.len() != logical_argument_count
        {
            return Err(FunctionBindingError::InvalidBinding(
                "pure profile admission differs from its exact selected overload".into(),
            ));
        }
        self.profile()
            .admit_selected_profile_observed(selected, logical_argument_count, control)
    }
}
impl fmt::Debug for PureOverloadDeclaration<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PureOverloadDeclaration")
            .field("implementation", self.implementation())
            .field("effects", self.effects())
            .finish()
    }
}

/// The same Arc supplies metadata, resolution, effect refinement and typed
/// preparation. Registration never accepts independently supplied operations.
/// The owner exposes immutable declarations; registration freezes one backing
/// and compares the selected base with the owner's refinement source.
pub trait PureFunctionMetadataOwner:
    FunctionBindingResolver + FunctionEffectOwner<Error = FunctionBindingError>
{
    fn binding_declaration(&self) -> &FunctionBindingDeclaration;
    fn implementation_declarations(&self) -> &[PureImplementationDeclaration];

    /// Optional planning behavior of the installed implementation.
    fn preimage_hook(
        &self,
        _overload: &FunctionOverloadId,
        _work: &mut CompileCheckpoints<'_>,
    ) -> Result<Option<preimage::PreimageHook>, FunctionBindingError> {
        Ok(None)
    }

    /// Conservative intrinsic row-error facts for a previously bound signature.
    /// The default leaves constant- and environment-sensitive refinements scoped.
    fn static_scalar_row_error_observed(
        &self,
        selected: &FunctionBindingSelection,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionIntrinsicRowError, FunctionBindingError> {
        control.checkpoint(CompilePhase::FunctionSpecialization, 0)?;
        Ok(self
            .binding_declaration()
            .effect_declaration(&selected.overload)?
            .own_row_error)
    }

    /// Return the selected signature's row and invocation data effects.
    fn static_scalar_data_effects_observed(
        &self,
        selected: &FunctionBindingSelection,
        control: &dyn PureCompileControl,
    ) -> Result<(FunctionIntrinsicRowError, bool), FunctionBindingError> {
        Ok((
            self.static_scalar_row_error_observed(selected, control)?,
            false,
        ))
    }

    /// Loan the SAME immutable binding author to its single carrier. Concrete
    /// owners loan their original core here; the default remains explicitly
    /// original and cannot claim scoped allocation governance.
    fn binding_resolver_owner(self: Arc<Self>) -> crate::FunctionBindingResolverOwner
    where
        Self: Sized + 'static,
    {
        crate::FunctionBindingResolverOwner::original(self)
    }

    /// Candidate-only static profile admission from this same installed owner.
    /// The default preserves the existing presence contract. It grants no
    /// preparation, payload validation, environment fact or execution seal.
    fn admit_selected_profile_observed(
        &self,
        _selected: &FunctionBindingSelection,
        _logical_argument_count: usize,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        control.checkpoint(CompilePhase::FunctionSpecialization, 0)?;
        Ok(())
    }
    /// Check unconditional modifier restrictions, even when a Describe
    /// parameter has yet to acquire its final type.
    fn admit_selected_modifiers_observed(
        &self,
        _selected: &FunctionBindingSelection,
        _lifecycle: PureCallLifecycle,
        _control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        Ok(())
    }

    /// Check the support rules whose operands are already known in Describe.
    /// A rule that depends on an unresolved operand waits for actual binding.
    fn admit_partially_known_profile_observed(
        &self,
        _selected: &FunctionBindingSelection,
        _logical_argument_count: usize,
        _lifecycle: PureCallLifecycle,
        _is_unresolved: &dyn Fn(usize) -> bool,
        _control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        Ok(())
    }

    /// Check support of the final phase after the original aggregate call
    /// contract has validated its state producer, inputs and interpretation.
    fn admit_prepared_aggregate_observed(
        &self,
        input: CallEffectInput<'_>,
        _contract: &AggregateCallContract,
        lifecycle: PureCallLifecycle,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        self.admit_selected_modifiers_observed(input.selected, lifecycle, control)?;
        self.admit_selected_lifecycle_profile_observed(
            input.selected,
            input.request.logical_argument_count,
            lifecycle,
            control,
        )
    }

    /// Admit only the static profile for this actual invocation lifecycle.
    /// Existing owners retain their exact profile hook; an owner whose window
    /// adapter has a narrower boundary may refine only that lifecycle.
    fn admit_selected_lifecycle_profile_observed(
        &self,
        selected: &FunctionBindingSelection,
        logical_argument_count: usize,
        lifecycle: PureCallLifecycle,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        if matches!(
            lifecycle,
            PureCallLifecycle::AggregateWindow { distinct: true, .. }
                | PureCallLifecycle::AggregateWindow { ordered: true, .. }
        ) {
            return Err(FunctionBindingError::UnavailableImplementation(
                selected.overload.clone(),
            ));
        }
        self.admit_selected_profile_observed(selected, logical_argument_count, control)
    }
    /// An owner with semantic dependencies supplies its original checker.
    /// The empty-dependency branch grants only this exact environment shape;
    /// it is not a complete profile or runtime-effects certificate.
    fn admit_frozen_environment_observed(
        &self,
        selected: &FunctionBindingSelection,
        environment: &[novarocks_scalar_types::SemanticParameterRef],
        _parameters: &novarocks_scalar_types::SemanticParameters,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        control.checkpoint(CompilePhase::FunctionSpecialization, 0)?;
        let base = self
            .binding_declaration()
            .effect_declaration(&selected.overload)?;
        if !base.environment_dependencies.is_empty() || !environment.is_empty() {
            return Err(FunctionBindingError::UnavailableImplementation(
                selected.overload.clone(),
            ));
        }
        Ok(())
    }
}

/// A callable checked preparation and the stable version of its support rule.
pub struct CheckedPureRoute<F> {
    prepare: F,
    support_version: &'static str,
}

impl<F> CheckedPureRoute<F> {
    pub const fn new(support_version: &'static str, prepare: F) -> Self {
        Self {
            prepare,
            support_version,
        }
    }

    pub const fn support_version(&self) -> &'static str {
        self.support_version
    }
}

/// Bind the actual checked owner method to the typed preparation entry.
#[macro_export]
macro_rules! register_checked_pure_preparation {
    (invocation_scalar, $version:literal) => {
        fn checked_invocation_scalar_preparation(
            &self,
            _overload: &$crate::FunctionOverloadId,
        ) -> Option<$crate::CheckedPureRoute<$crate::CheckedInvocationScalarPreparation<Self>>> {
            Some($crate::CheckedPureRoute::new($version, Self::prepare_invocation_scalar_checked))
        }
    };
    (higher_order, $version:literal) => {
        fn checked_higher_order_preparation(
            &self,
            _overload: &$crate::FunctionOverloadId,
        ) -> Option<$crate::CheckedPureRoute<$crate::CheckedHigherOrderPreparation<Self>>> {
            Some($crate::CheckedPureRoute::new($version, Self::prepare_higher_order_checked))
        }
    };
    (aggregate, $version:literal) => {
        fn checked_aggregate_preparation(
            &self,
            _overload: &$crate::FunctionOverloadId,
        ) -> Option<$crate::CheckedPureRoute<$crate::CheckedAggregatePreparation<Self, Self::Kernel>>> {
            Some($crate::CheckedPureRoute::new($version, Self::prepare_aggregate_checked))
        }
    };
    (window, $version:literal) => {
        fn checked_window_preparation(
            &self,
            _overload: &$crate::FunctionOverloadId,
        ) -> Option<$crate::CheckedPureRoute<$crate::CheckedWindowPreparation<Self>>> {
            Some($crate::CheckedPureRoute::new($version, Self::prepare_window_checked))
        }
    };
    (table, $version:literal) => {
        fn checked_table_preparation(
            &self,
            _overload: &$crate::FunctionOverloadId,
        ) -> Option<$crate::CheckedPureRoute<$crate::CheckedTablePreparation<Self>>> {
            Some($crate::CheckedPureRoute::new($version, Self::prepare_table_checked))
        }
    };
}

/// Bind the actual checked refinement method used by the preparation entry.
#[macro_export]
macro_rules! register_checked_effect_refinement {
    () => {
        fn checked_effect_refinement(
            &self,
        ) -> Option<$crate::CheckedEffectRefinement<Self, Self::Error>> {
            Some(Self::validate_and_refine_checked)
        }
    };
}

/// An independently assembled record of actually installed CPU/control
/// owners. Server must produce it from its real closed installation manifest,
/// not copy declarations from a metadata catalogue to manufacture coverage.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct InstalledPureKernel {
    pub function: FunctionId,
    pub kind: FunctionKind,
    pub implementation: PureImplementationDeclaration,
    pub aggregate_state_format: Option<AggregateStateFormatIdentity>,
}

#[derive(Debug)]
pub enum PureCatalogError {
    Catalog(FunctionCatalogError),
    Binding(FunctionBindingError),
    MissingOwner(FunctionId),
    ImplementationCoverage(FunctionId),
    InvalidAbi {
        function: FunctionId,
        overload: FunctionOverloadId,
    },
    CheckedInstallationMismatch {
        function: FunctionId,
        kind: FunctionKind,
        overload: FunctionOverloadId,
        reason: &'static str,
    },
    InstalledManifestMismatch,
}
impl From<FunctionCatalogError> for PureCatalogError {
    fn from(value: FunctionCatalogError) -> Self {
        Self::Catalog(value)
    }
}
impl From<FunctionBindingError> for PureCatalogError {
    fn from(value: FunctionBindingError) -> Self {
        Self::Binding(value)
    }
}
impl fmt::Display for PureCatalogError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Catalog(error) => fmt::Display::fmt(error, formatter),
            Self::Binding(error) => fmt::Display::fmt(error, formatter),
            Self::MissingOwner(function) => write!(formatter,
                "function `{}` has no installed pure owner", function.as_str()),
            Self::ImplementationCoverage(function) => write!(formatter,
                "function `{}` has incomplete or duplicate exact implementation coverage", function.as_str()),
            Self::InvalidAbi { function, overload } => write!(formatter,
                "function `{}` overload `{}` has an incompatible installed ABI",
                function.as_str(), overload.as_str()),
            Self::CheckedInstallationMismatch { function, kind, overload, reason } => write!(
                formatter,
                "{kind:?} function `{}` overload `{}`: {reason}",
                function.as_str(),
                overload.as_str(),
            ),
            Self::InstalledManifestMismatch => formatter.write_str(
                "installed pure kernel manifest differs from exact declared implementation coverage"),
        }
    }
}
impl std::error::Error for PureCatalogError {}

/// Preparation options are typed by lifecycle, with no ignored universal
/// fields. A wrong variant fails before invoking any private prepare method.
#[derive(Clone, Debug)]
pub enum PureCallPreparation {
    Scalar {
        arguments: ScopedExpressionEffects,
    },
    HigherOrder(HigherOrderPreparationOptions),
    Aggregate {
        arguments: ScopedRelationalEffects,
        options: AggregatePreparationOptions,
    },
    AggregateWindow {
        arguments: ScopedRelationalEffects,
        options: AggregateWindowPreparationOptions,
    },
    Window {
        arguments: ScopedRelationalEffects,
        options: WindowCallOptions,
    },
    Table {
        arguments: ScopedRelationalEffects,
    },
    ControlIntrinsic {
        arguments: ScopedExpressionEffects,
    },
}

#[derive(Clone, Debug)]
pub enum PreparedPureKernel {
    Scalar(Arc<dyn PreparedScalarKernel>),
    ScalarInvocation(Arc<dyn PreparedInvocationScalarKernel>),
    HigherOrder(Arc<dyn PreparedHigherOrderKernel>),
    Aggregate(PreparedAggregateHandle),
    Window(Arc<dyn PreparedWindowKernel>),
    Table(Arc<dyn PreparedTableKernel>),
    /// Exact typed control facts for LocalProgram's intrinsic controller;
    /// this variant never pretends to be an ordinary evaluated-argument CPU.
    ControlIntrinsic(Arc<FunctionCallContract>),
    OrderedRegexp(crate::PreparedRegexp),
    NullIf(crate::PreparedNullIf),
    Membership(crate::inlist::PreparedMembership),
}
impl PreparedPureKernel {
    /// Borrow the exact call owned by this resolved lifecycle implementation.
    /// Local compilation inspects one contract rather than reconstructing a
    /// second signature/effect model or dispatching by a SQL function name.
    pub fn call_contract(&self) -> &FunctionCallContract {
        match self {
            Self::Scalar(kernel) => kernel.contract().call(),
            Self::ScalarInvocation(kernel) => kernel.contract().call(),
            Self::HigherOrder(kernel) => kernel.contract().call(),
            Self::Aggregate(kernel) => kernel.contract().call(),
            Self::Window(kernel) => kernel.contract().call(),
            Self::Table(kernel) => kernel.contract().call(),
            Self::ControlIntrinsic(call) => call,
            Self::OrderedRegexp(prepared) => prepared.call(),
            Self::NullIf(prepared) => prepared.call(),
            Self::Membership(prepared) => prepared.call(),
        }
    }
}

/// The catalogue records the actual validation route; a prepared variant or
/// function kind cannot substitute for this provenance on the frozen BE path.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PurePreparationSource {
    Fresh,
    Frozen,
}

#[derive(Clone, Debug)]
pub struct PureCallSpecialization {
    prepared: PreparedPureKernel,
    effects: ScopedCallEffects,
    implementations: Arc<[PureImplementationDeclaration]>,
    implementation_index: usize,
    source: PurePreparationSource,
}
impl PureCallSpecialization {
    /// Preserve the original specialization/effect proof while preparing
    /// the local execution lifecycle of its actual aggregate owner.
    pub fn prepare_local_aggregate_stages(
        &mut self,
        control: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        match &mut self.prepared {
            PreparedPureKernel::Aggregate(handle) => handle.prepare_local_stages(control),
            _ => Err(crate::kernel_control::invalid(
                "local stages require an aggregate specialization",
            )),
        }
    }
    /// Borrow the exact record frozen at atomic owner registration. Seven ABIs
    /// map to six prepared variants, so this is never inferred from a variant.
    pub fn implementation(&self) -> &PureImplementationDeclaration {
        &self.implementations[self.implementation_index]
    }
    pub const fn source(&self) -> PurePreparationSource {
        self.source
    }
    pub const fn prepared(&self) -> &PreparedPureKernel {
        &self.prepared
    }
    pub const fn effects(&self) -> ScopedCallEffects {
        self.effects
    }
    pub fn call_contract(&self) -> &FunctionCallContract {
        self.prepared.call_contract()
    }
    /// Keep both the resolved implementation and its composed, scoped effects
    /// when producing a local instruction. Consuming preparation does not
    /// instantiate mutable state or allocate runtime capabilities.
    pub fn into_parts(self) -> (PreparedPureKernel, ScopedCallEffects) {
        (self.prepared, self.effects)
    }
    pub fn into_prepared(self) -> PreparedPureKernel {
        self.prepared
    }
}

/// Private framework erasure operates once per preparation/batch. There is no
/// public Any/downcast/raw-op port and no runtime name resolver in a handle.
#[derive(Debug)]
struct PreparedPureCallDraft {
    prepared: PreparedPureKernel,
    effects: ScopedCallEffects,
}

trait InstalledPureOwner: Send + Sync {
    /// Implemented by the closed typed adapter that owns real preparation.
    /// Metadata alone cannot claim an uninstalled lifecycle.
    fn accepts_installed_abi(&self, abi: PureKernelAbi) -> bool;
    fn checked_installation(
        &self,
        _implementation: &PureImplementationDeclaration,
    ) -> Option<CheckedInstallationProfile> {
        None
    }

    fn checked_aggregate_adapter(&self) -> Option<Arc<dyn InstalledPureOwner>> {
        None
    }

    fn overload_profile(
        &self,
        _overload: &FunctionOverloadId,
    ) -> Option<&dyn PureFunctionMetadataOwner> {
        None
    }

    fn prepare(
        &self,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, FunctionSpecializationFailure>;
    fn prepare_checked(
        &self,
        _checked: &crate::CheckedCallEffectInput<'_>,
        _input: CallEffectInput<'_>,
        _selected: Arc<FunctionBindingSelection>,
        _frozen: Option<&CallEffects>,
        _options: PureCallPreparation,
        _control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, crate::CheckedOwnerFailure<FunctionSpecializationFailure>>
    {
        Err(crate::CheckedOwnerFailure::UnconvertedOwner)
    }
}

/// The installation is present in both cases. Ordinary scalar support
/// is determined by the installed declaration and its admission checks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InstallationSupport {
    RegisteredScalar,
    Versioned(&'static str),
}

struct CheckedInstallationProfile {
    implementation: PureImplementationDeclaration,
    support: InstallationSupport,
    state_format: Option<AggregateStateFormatIdentity>,
}

#[derive(Clone)]
pub struct CheckedPureInstallation {
    identity: InstalledPureKernel,
    support: InstallationSupport,
    adapter: Arc<dyn InstalledPureOwner>,
    profile: Arc<dyn PureFunctionMetadataOwner>,
    declaration: Arc<FunctionBindingDeclaration>,
    binding: FunctionBindingResolverOwner,
}

impl CheckedPureInstallation {
    pub fn identity(&self) -> &InstalledPureKernel {
        &self.identity
    }

    pub fn support(&self) -> InstallationSupport {
        self.support
    }
}

#[derive(Clone)]
pub(crate) struct PureFunctionAttachment {
    pub(super) implementations: Arc<[PureImplementationDeclaration]>,
    owner: Arc<dyn InstalledPureOwner>,
    metadata_owner: Arc<dyn PureFunctionMetadataOwner>,
    declared_only: Arc<[FunctionOverloadId]>,
    checked_entries: Arc<[CheckedPureInstallation]>,
    checked_seal: bool,
}
impl PureFunctionAttachment {
    /// A definition may have come from an installed catalogue. Only the new
    /// builder's checked seal can authorize dispatch through those entries.
    pub(super) fn reset_installation(&mut self) {
        self.checked_seal = false;
    }

    fn checked_entry(&self, index: usize) -> Option<&CheckedPureInstallation> {
        self.checked_seal.then(|| &self.checked_entries[index])
    }

    pub(crate) fn implementation_abi(
        &self,
        overload: &FunctionOverloadId,
    ) -> Option<PureKernelAbi> {
        let index = self
            .implementations
            .binary_search_by(|implementation| implementation.overload.cmp(overload))
            .ok()?;
        Some(self.implementations[index].abi)
    }
}
impl fmt::Debug for PureFunctionAttachment {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PureFunctionAttachment")
            .field("implementations", &self.implementations)
            .finish_non_exhaustive()
    }
}

/// Private single-backing adapter ensures the canonical declaration is the
/// refinement authority. The real owner must report the same selected base;
/// merely sharing an Arc does not permit two different effect sources.
type PreparedAggregateAdmission<O> = for<'a> fn(
    &O,
    CallEffectInput<'a>,
    &AggregateCallContract,
    PureCallLifecycle,
    &dyn PureCompileControl,
) -> Result<(), FunctionBindingError>;

struct RegisteredOwner<O> {
    declaration: Arc<FunctionBindingDeclaration>,
    owner: Arc<O>,
    aggregate_admission: Option<PreparedAggregateAdmission<O>>,
}
impl<O: PureFunctionMetadataOwner> FunctionBindingResolver for RegisteredOwner<O> {
    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        self.owner.resolve(request, control)
    }

    fn select_at_overload_observed(
        &self,
        overload: &FunctionOverloadId,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        self.owner
            .select_at_overload_observed(overload, request, control)
    }
    fn validate_selected(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        self.owner.validate_selected(selected, request, control)
    }
}
impl<O: PureFunctionMetadataOwner> FunctionEffectOwner for RegisteredOwner<O> {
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
    fn selected_argument_control_observed(
        &self,
        function: &FunctionId,
        selected: &FunctionBindingSelection,
        logical_argument_count: usize,
        control: &dyn PureCompileControl,
    ) -> Result<ArgumentControl, Self::Error> {
        // RegisteredOwner retains the original immutable base and delegates
        // selected demand to the SAME concrete metadata/effect owner.
        self.owner.selected_argument_control_observed(
            function,
            selected,
            logical_argument_count,
            control,
        )
    }
    fn validate_and_refine(
        &self,
        input: CallEffectInput<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<CallEffects, FunctionEffectOwnerError<Self::Error>> {
        self.refine_registered_core(input, control, || {
            self.owner.validate_and_refine(input, control)
        })
    }
    fn validate_and_refine_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &crate::CheckedCallEffectInput<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<CallEffects, crate::CheckedOwnerFailure<FunctionEffectOwnerError<Self::Error>>>
    {
        self.refine_registered_checked_core(input, checked, control)
    }
}

impl<O: PureFunctionMetadataOwner> RegisteredOwner<O> {
    fn with_prepared_aggregate_admission(&self) -> Arc<Self> {
        Arc::new(Self {
            declaration: self.declaration.clone(),
            owner: self.owner.clone(),
            aggregate_admission: Some(O::admit_prepared_aggregate_observed),
        })
    }

    fn checked_installation<F>(
        &self,
        overload: &FunctionOverloadId,
        abi: PureKernelAbi,
        route: Option<CheckedPureRoute<F>>,
        state_format: Option<AggregateStateFormatIdentity>,
    ) -> Option<CheckedInstallationProfile> {
        self.owner.checked_effect_refinement()?;
        let original = self
            .owner
            .implementation_declarations()
            .iter()
            .find(|implementation| &implementation.overload == overload)?;
        Some(CheckedInstallationProfile {
            implementation: PureImplementationDeclaration {
                abi,
                ..original.clone()
            },
            support: InstallationSupport::Versioned(route?.support_version()),
            state_format,
        })
    }

    fn refine_registered_prefix(
        &self,
        input: CallEffectInput<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionEffectOwnerError<FunctionBindingError>> {
        control
            .checkpoint(CompilePhase::FunctionSpecialization, 0)
            .map_err(FunctionEffectOwnerError::Control)?;
        let base = self
            .declaration(input.function_id, input.selected)
            .map_err(effect_binding_failure)?;
        if self
            .owner
            .declaration(input.function_id, input.selected)
            .map_err(effect_binding_failure)?
            != base
        {
            return Err(FunctionBindingError::InvalidBinding(
                "registered effect declaration differs from the exact implementation source".into(),
            )
            .into());
        }
        Ok(())
    }
    fn refine_registered_core(
        &self,
        input: CallEffectInput<'_>,
        control: &dyn PureCompileControl,
        invoke: impl FnOnce() -> Result<CallEffects, FunctionEffectOwnerError<FunctionBindingError>>,
    ) -> Result<CallEffects, FunctionEffectOwnerError<FunctionBindingError>> {
        self.refine_registered_prefix(input, control)?;
        invoke().map_err(|error| match error {
            FunctionEffectOwnerError::Owner(error) => effect_binding_failure(error),
            control => control,
        })
    }
    fn refine_registered_checked_core(
        &self,
        input: CallEffectInput<'_>,
        checked: &crate::CheckedCallEffectInput<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<
        CallEffects,
        crate::CheckedOwnerFailure<FunctionEffectOwnerError<FunctionBindingError>>,
    > {
        self.refine_registered_prefix(input, control)
            .map_err(crate::CheckedOwnerFailure::Original)?;
        checked
            .require_registered(self.declaration.as_ref(), input)
            .map_err(|error| crate::CheckedOwnerFailure::Original(effect_binding_failure(error)))?;
        let refine = self
            .owner
            .checked_effect_refinement()
            .unwrap_or(O::validate_and_refine_checked);
        refine(self.owner.as_ref(), input, checked, control).map_err(|error| match error {
            crate::CheckedOwnerFailure::Original(FunctionEffectOwnerError::Owner(error)) => {
                crate::CheckedOwnerFailure::Original(effect_binding_failure(error))
            }
            other => other,
        })
    }
}

fn effect_binding_failure(
    error: FunctionBindingError,
) -> FunctionEffectOwnerError<FunctionBindingError> {
    match error {
        FunctionBindingError::Control(error) => FunctionEffectOwnerError::Control(error),
        other => FunctionEffectOwnerError::Owner(other),
    }
}

macro_rules! forward_preparation {
    ($bound:ident, $method:ident, $checked:ident, $route:ident, $contract:ty, $prepared:ty) => {
        impl<O: PureFunctionMetadataOwner + $bound> $bound for RegisteredOwner<O> {
            fn $method(
                &self,
                input: CallEffectInput<'_>,
                contract: Arc<$contract>,
                control: &dyn PureCompileControl,
            ) -> Result<Arc<$prepared>, KernelFailure> {
                self.owner.$method(input, contract, control)
            }
            fn $checked(
                &self,
                input: CallEffectInput<'_>,
                checked: &crate::CheckedCallEffectInput<'_>,
                contract: Arc<$contract>,
                control: &dyn PureCompileControl,
            ) -> Result<Arc<$prepared>, crate::CheckedOwnerFailure<KernelFailure>> {
                checked
                    .require_registered(self.declaration.as_ref(), input)
                    .map_err(|_| {
                        crate::CheckedOwnerFailure::Original(crate::kernel_control::invalid(
                            "preparation borrows a different registered checked owner",
                        ))
                    })?;
                let prepare = self
                    .owner
                    .$route(&input.selected.overload)
                    .map(|route| route.prepare)
                    .unwrap_or(O::$checked);
                prepare(self.owner.as_ref(), input, checked, contract, control)
            }
        }
    };
}
impl<O: PureFunctionMetadataOwner + ScalarRegistration> ScalarRegistration for RegisteredOwner<O> {
    fn may_raise_invocation_data(&self, overload: &FunctionOverloadId) -> bool {
        self.owner.may_raise_invocation_data(overload)
    }
    fn prepare_scalar(
        &self,
        input: CallEffectInput<'_>,
        checked: Option<&crate::CheckedCallEffectInput<'_>>,
        contract: Arc<ScalarCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure> {
        if let Some(checked) = checked {
            checked
                .require_registered(self.declaration.as_ref(), input)
                .map_err(|_| {
                    crate::kernel_control::invalid(
                        "scalar preparation borrows a different registered checked owner",
                    )
                })?;
        }
        self.owner.prepare_scalar(input, checked, contract, control)
    }
}
forward_preparation!(
    PureInvocationScalarImplementation,
    prepare_invocation_scalar,
    prepare_invocation_scalar_checked,
    checked_invocation_scalar_preparation,
    ScalarCallContract,
    dyn PreparedInvocationScalarKernel
);
forward_preparation!(
    PureWindowImplementation,
    prepare_window,
    prepare_window_checked,
    checked_window_preparation,
    WindowCallContract,
    dyn PreparedWindowKernel
);
forward_preparation!(
    PureTableImplementation,
    prepare_table,
    prepare_table_checked,
    checked_table_preparation,
    TableCallContract,
    dyn PreparedTableKernel
);
impl<O: PureFunctionMetadataOwner + PureHigherOrderImplementation> PureHigherOrderImplementation
    for RegisteredOwner<O>
{
    fn prepare_higher_order(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<HigherOrderCallContract>,
        body: LambdaBodyContracts,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedHigherOrderKernel>, KernelFailure> {
        self.owner
            .prepare_higher_order(input, contract, body, control)
    }
    fn prepare_higher_order_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &crate::CheckedCallEffectInput<'_>,
        contract: Arc<HigherOrderCallContract>,
        body: LambdaBodyContracts,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedHigherOrderKernel>, crate::CheckedOwnerFailure<KernelFailure>> {
        checked
            .require_registered(self.declaration.as_ref(), input)
            .map_err(|_| {
                crate::CheckedOwnerFailure::Original(crate::kernel_control::invalid(
                    "preparation borrows a different registered checked owner",
                ))
            })?;
        let prepare = self
            .owner
            .checked_higher_order_preparation(&input.selected.overload)
            .map(|route| route.prepare)
            .unwrap_or(O::prepare_higher_order_checked);
        prepare(self.owner.as_ref(), input, checked, contract, body, control)
    }
}
impl<O: PureFunctionMetadataOwner + PureAggregateImplementation> PureAggregateImplementation
    for RegisteredOwner<O>
{
    type Kernel = O::Kernel;
    fn admit_prepared_aggregate_profile(
        &self,
        input: CallEffectInput<'_>,
        contract: &AggregateCallContract,
        lifecycle: PureCallLifecycle,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        if let Some(admit) = self.aggregate_admission {
            admit(self.owner.as_ref(), input, contract, lifecycle, control)?;
        }
        Ok(())
    }

    fn prepare_aggregate(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<Self::Kernel>, KernelFailure> {
        self.owner.prepare_aggregate(input, contract, control)
    }
    fn prepare_aggregate_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &crate::CheckedCallEffectInput<'_>,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<Self::Kernel>, crate::CheckedOwnerFailure<KernelFailure>> {
        checked
            .require_registered(self.declaration.as_ref(), input)
            .map_err(|_| {
                crate::CheckedOwnerFailure::Original(crate::kernel_control::invalid(
                    "preparation borrows a different registered checked owner",
                ))
            })?;
        let prepare = self
            .owner
            .checked_aggregate_preparation(&input.selected.overload)
            .map(|route| route.prepare)
            .unwrap_or(O::prepare_aggregate_checked);
        let prepared = checked.for_aggregate_preparation(control)?;
        prepare(self.owner.as_ref(), input, &prepared, contract, control)
    }
}
impl<O: PureFunctionMetadataOwner + PureAggregateWindowImplementation>
    PureAggregateWindowImplementation for RegisteredOwner<O>
{
    fn prepare_aggregate_for_window(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<Self::Kernel>, KernelFailure> {
        self.owner
            .prepare_aggregate_for_window(input, contract, control)
    }
    fn prepare_aggregate_for_window_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &crate::CheckedCallEffectInput<'_>,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<Self::Kernel>, crate::CheckedOwnerFailure<KernelFailure>> {
        checked
            .require_registered(self.declaration.as_ref(), input)
            .map_err(|_| {
                crate::CheckedOwnerFailure::Original(crate::kernel_control::invalid(
                    "preparation borrows a different registered checked owner",
                ))
            })?;
        let prepare = self
            .owner
            .checked_aggregate_window_preparation(&input.selected.overload)
            .map(|route| route.prepare)
            .unwrap_or(O::prepare_aggregate_for_window_checked);
        let prepared = checked.for_aggregate_preparation(control)?;
        prepare(self.owner.as_ref(), input, &prepared, contract, control)
    }
    fn prepare_aggregate_window(
        &self,
        aggregate: Arc<Self::Kernel>,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        self.owner
            .prepare_aggregate_window(aggregate, contract, control)
    }
}

struct ScalarOwner<O>(Arc<RegisteredOwner<O>>);
struct InvocationScalarOwner<O>(Arc<RegisteredOwner<O>>);
struct HigherOrderOwner<O>(Arc<RegisteredOwner<O>>);
struct ScalarHigherOrderOwner<O>(Arc<RegisteredOwner<O>>);
struct AggregateOwner<O>(Arc<RegisteredOwner<O>>);
struct AggregateWindowOwner<O>(Arc<RegisteredOwner<O>>);

type AggregateWindowFactory =
    dyn FnOnce(Arc<FunctionBindingDeclaration>) -> Arc<dyn InstalledPureOwner>;

/// Carries an aggregate implementation without erasing its preparation checks.
pub struct PureAggregateWindowRoute {
    implementation: PureImplementationDeclaration,
    declaration: Arc<FunctionBindingDeclaration>,
    build: Box<AggregateWindowFactory>,
}
impl PureAggregateWindowRoute {
    pub fn try_new<O>(key: &FunctionOverloadId, owner: Arc<O>) -> Result<Self, PureCatalogError>
    where
        O: PureFunctionMetadataOwner + PureAggregateWindowImplementation + 'static,
    {
        let (registered, implementations) =
            register_owner(owner, &[PureKernelAbi::AggregateWindowV1])?;
        let implementation = implementations
            .iter()
            .find(|item| &item.overload == key)
            .ok_or_else(|| {
                PureCatalogError::ImplementationCoverage(
                    registered.declaration.function_id().clone(),
                )
            })?
            .clone();
        Ok(Self {
            implementation,
            declaration: registered.declaration.clone(),
            // The checked loan uses pointer identity. Build the typed owner
            // from the catalog's one declaration after coverage validation.
            build: Box::new(move |declaration| {
                Arc::new(AggregateWindowOwner(Arc::new(RegisteredOwner {
                    owner: registered.owner.clone(),
                    declaration,
                    aggregate_admission: None,
                })))
            }),
        })
    }
}

/// Typed aggregate owners sharing a binding declaration may implement different
/// overloads even when they have the same ABI. Route only by the selected key.
struct AggregateOverloadOwners {
    routes: Box<[(FunctionOverloadId, Arc<dyn InstalledPureOwner>)]>,
}

impl AggregateOverloadOwners {
    fn select(
        &self,
        overload: &FunctionOverloadId,
    ) -> Result<&dyn InstalledPureOwner, FunctionSpecializationFailure> {
        self.routes
            .binary_search_by(|(key, _)| key.cmp(overload))
            .map(|index| self.routes[index].1.as_ref())
            .map_err(|_| wrong_options())
    }
}
impl InstalledPureOwner for AggregateOverloadOwners {
    fn checked_aggregate_adapter(&self) -> Option<Arc<dyn InstalledPureOwner>> {
        let routes = self
            .routes
            .iter()
            .map(|(key, owner)| Some((key.clone(), owner.checked_aggregate_adapter()?)))
            .collect::<Option<Box<[_]>>>()?;
        Some(Arc::new(Self { routes }))
    }

    fn checked_installation(
        &self,
        implementation: &PureImplementationDeclaration,
    ) -> Option<CheckedInstallationProfile> {
        self.select(&implementation.overload)
            .ok()?
            .checked_installation(implementation)
    }

    fn overload_profile(
        &self,
        overload: &FunctionOverloadId,
    ) -> Option<&dyn PureFunctionMetadataOwner> {
        self.select(overload).ok()?.overload_profile(overload)
    }

    fn accepts_installed_abi(&self, abi: PureKernelAbi) -> bool {
        matches!(
            abi,
            PureKernelAbi::AggregateV1 | PureKernelAbi::AggregateWindowV1
        )
    }

    fn prepare(
        &self,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, FunctionSpecializationFailure> {
        self.select(&selected.overload)?
            .prepare(input, selected, frozen, options, control)
    }

    fn prepare_checked(
        &self,
        checked: &crate::CheckedCallEffectInput<'_>,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, crate::CheckedOwnerFailure<FunctionSpecializationFailure>>
    {
        self.select(&selected.overload)?
            .prepare_checked(checked, input, selected, frozen, options, control)
    }
}
struct WindowOwner<O>(Arc<RegisteredOwner<O>>);
struct TableOwner<O>(Arc<RegisteredOwner<O>>);
struct ControlOwner<O>(
    Arc<RegisteredOwner<O>>,
    Option<crate::ordered_regexp::RegexpProfile>,
);

fn wrong_options() -> FunctionSpecializationFailure {
    FunctionSpecializationFailure::InvalidInput(
        "prepare options differ from the installed exact lifecycle ABI",
    )
}

impl<O: PureFunctionMetadataOwner + ScalarRegistration> InstalledPureOwner for ScalarOwner<O> {
    fn checked_installation(
        &self,
        implementation: &PureImplementationDeclaration,
    ) -> Option<CheckedInstallationProfile> {
        self.0.owner.checked_effect_refinement()?;
        Some(CheckedInstallationProfile {
            implementation: implementation.clone(),
            support: InstallationSupport::RegisteredScalar,
            state_format: None,
        })
    }

    fn overload_profile(
        &self,
        _overload: &FunctionOverloadId,
    ) -> Option<&dyn PureFunctionMetadataOwner> {
        Some(self.0.owner.as_ref())
    }

    fn accepts_installed_abi(&self, abi: PureKernelAbi) -> bool {
        matches!(abi, PureKernelAbi::ScalarV1)
    }
    fn prepare(
        &self,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, FunctionSpecializationFailure> {
        let PureCallPreparation::Scalar { arguments } = options else {
            return Err(wrong_options());
        };
        let value = match frozen {
            Some(frozen) => specialize_frozen_scalar(
                self.0.as_ref(),
                input,
                selected,
                frozen,
                arguments,
                control,
            ),
            None => specialize_scalar(self.0.as_ref(), input, selected, arguments, control),
        }?;
        Ok(PreparedPureCallDraft {
            effects: value.effects().into(),
            prepared: PreparedPureKernel::Scalar(value.into_prepared()),
        })
    }
    fn prepare_checked(
        &self,
        checked: &crate::CheckedCallEffectInput<'_>,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, crate::CheckedOwnerFailure<FunctionSpecializationFailure>>
    {
        let PureCallPreparation::Scalar { arguments } = options else {
            return Err(crate::CheckedOwnerFailure::Original(wrong_options()));
        };
        let value = crate::scalar_kernel::specialize_scalar_checked(
            self.0.as_ref(),
            checked,
            input,
            selected,
            frozen,
            arguments,
            control,
        )?;
        Ok(PreparedPureCallDraft {
            effects: value.effects().into(),
            prepared: PreparedPureKernel::Scalar(value.into_prepared()),
        })
    }
}
impl<O: PureFunctionMetadataOwner + PureInvocationScalarImplementation> InstalledPureOwner
    for InvocationScalarOwner<O>
{
    fn checked_installation(
        &self,
        implementation: &PureImplementationDeclaration,
    ) -> Option<CheckedInstallationProfile> {
        self.0.checked_installation(
            &implementation.overload,
            PureKernelAbi::ScalarInvocationV1,
            self.0
                .owner
                .checked_invocation_scalar_preparation(&implementation.overload),
            None,
        )
    }

    fn overload_profile(
        &self,
        _overload: &FunctionOverloadId,
    ) -> Option<&dyn PureFunctionMetadataOwner> {
        Some(self.0.owner.as_ref())
    }

    fn accepts_installed_abi(&self, abi: PureKernelAbi) -> bool {
        matches!(abi, PureKernelAbi::ScalarInvocationV1)
    }
    fn prepare(
        &self,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, FunctionSpecializationFailure> {
        let PureCallPreparation::Scalar { arguments } = options else {
            return Err(wrong_options());
        };
        let value = match frozen {
            Some(frozen) => specialize_frozen_invocation_scalar(
                self.0.as_ref(),
                input,
                selected,
                frozen,
                arguments,
                control,
            ),
            None => {
                specialize_invocation_scalar(self.0.as_ref(), input, selected, arguments, control)
            }
        }?;
        Ok(PreparedPureCallDraft {
            effects: value.effects().into(),
            prepared: PreparedPureKernel::ScalarInvocation(value.into_prepared()),
        })
    }

    fn prepare_checked(
        &self,
        checked: &crate::CheckedCallEffectInput<'_>,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, crate::CheckedOwnerFailure<FunctionSpecializationFailure>>
    {
        let PureCallPreparation::Scalar { arguments } = options else {
            return Err(wrong_options().into());
        };
        let value = crate::scalar_invocation::specialize_invocation_scalar_once_checked(
            self.0.as_ref(),
            checked,
            input,
            selected,
            frozen,
            arguments,
            control,
        )?;
        Ok(PreparedPureCallDraft {
            effects: value.effects().into(),
            prepared: PreparedPureKernel::ScalarInvocation(value.into_prepared()),
        })
    }
}
impl<O: PureFunctionMetadataOwner + PureHigherOrderImplementation> InstalledPureOwner
    for HigherOrderOwner<O>
{
    fn checked_installation(
        &self,
        implementation: &PureImplementationDeclaration,
    ) -> Option<CheckedInstallationProfile> {
        self.0.checked_installation(
            &implementation.overload,
            PureKernelAbi::HigherOrderV1,
            self.0
                .owner
                .checked_higher_order_preparation(&implementation.overload),
            None,
        )
    }

    fn overload_profile(
        &self,
        _overload: &FunctionOverloadId,
    ) -> Option<&dyn PureFunctionMetadataOwner> {
        Some(self.0.owner.as_ref())
    }

    fn accepts_installed_abi(&self, abi: PureKernelAbi) -> bool {
        matches!(abi, PureKernelAbi::HigherOrderV1)
    }
    fn prepare(
        &self,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, FunctionSpecializationFailure> {
        let PureCallPreparation::HigherOrder(options) = options else {
            return Err(wrong_options());
        };
        let value = match frozen {
            Some(frozen) => specialize_frozen_higher_order(
                self.0.as_ref(),
                input,
                selected,
                frozen,
                options,
                control,
            ),
            None => specialize_higher_order(self.0.as_ref(), input, selected, options, control),
        }?;
        Ok(PreparedPureCallDraft {
            effects: value.effects().into(),
            prepared: PreparedPureKernel::HigherOrder(value.into_prepared()),
        })
    }

    fn prepare_checked(
        &self,
        checked: &crate::CheckedCallEffectInput<'_>,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, crate::CheckedOwnerFailure<FunctionSpecializationFailure>>
    {
        let PureCallPreparation::HigherOrder(options) = options else {
            return Err(wrong_options().into());
        };
        let value = crate::higher_order_kernel::specialize_once_checked(
            self.0.as_ref(),
            checked,
            input,
            selected,
            frozen,
            options,
            control,
        )?;
        Ok(PreparedPureCallDraft {
            effects: value.effects().into(),
            prepared: PreparedPureKernel::HigherOrder(value.into_prepared()),
        })
    }
}
impl<O: PureFunctionMetadataOwner + ScalarRegistration + PureHigherOrderImplementation>
    InstalledPureOwner for ScalarHigherOrderOwner<O>
{
    fn checked_installation(
        &self,
        implementation: &PureImplementationDeclaration,
    ) -> Option<CheckedInstallationProfile> {
        match implementation.abi {
            PureKernelAbi::ScalarV1 => {
                ScalarOwner(self.0.clone()).checked_installation(implementation)
            }
            PureKernelAbi::HigherOrderV1 => {
                HigherOrderOwner(self.0.clone()).checked_installation(implementation)
            }
            _ => None,
        }
    }

    fn accepts_installed_abi(&self, abi: PureKernelAbi) -> bool {
        matches!(abi, PureKernelAbi::ScalarV1 | PureKernelAbi::HigherOrderV1)
    }
    fn prepare(
        &self,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, FunctionSpecializationFailure> {
        match options {
            options @ PureCallPreparation::Scalar { .. } => {
                ScalarOwner(self.0.clone()).prepare(input, selected, frozen, options, control)
            }
            options @ PureCallPreparation::HigherOrder(_) => {
                HigherOrderOwner(self.0.clone()).prepare(input, selected, frozen, options, control)
            }
            _ => Err(wrong_options()),
        }
    }

    fn prepare_checked(
        &self,
        checked: &crate::CheckedCallEffectInput<'_>,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, crate::CheckedOwnerFailure<FunctionSpecializationFailure>>
    {
        match options {
            options @ PureCallPreparation::Scalar { .. } => ScalarOwner(self.0.clone())
                .prepare_checked(checked, input, selected, frozen, options, control),
            options @ PureCallPreparation::HigherOrder(_) => HigherOrderOwner(self.0.clone())
                .prepare_checked(checked, input, selected, frozen, options, control),
            _ => Err(wrong_options().into()),
        }
    }
}
impl<O: PureFunctionMetadataOwner + PureAggregateImplementation + 'static> InstalledPureOwner
    for AggregateOwner<O>
{
    fn checked_aggregate_adapter(&self) -> Option<Arc<dyn InstalledPureOwner>> {
        Some(Arc::new(Self(self.0.with_prepared_aggregate_admission())))
    }

    fn checked_installation(
        &self,
        implementation: &PureImplementationDeclaration,
    ) -> Option<CheckedInstallationProfile> {
        self.0.checked_installation(
            &implementation.overload,
            PureKernelAbi::AggregateV1,
            self.0
                .owner
                .checked_aggregate_preparation(&implementation.overload),
            Some(
                self.0
                    .owner
                    .installed_state_format(&implementation.overload)?,
            ),
        )
    }

    fn overload_profile(
        &self,
        _overload: &FunctionOverloadId,
    ) -> Option<&dyn PureFunctionMetadataOwner> {
        Some(self.0.owner.as_ref())
    }

    fn accepts_installed_abi(&self, abi: PureKernelAbi) -> bool {
        matches!(abi, PureKernelAbi::AggregateV1)
    }
    fn prepare(
        &self,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, FunctionSpecializationFailure> {
        let PureCallPreparation::Aggregate { arguments, options } = options else {
            return Err(wrong_options());
        };
        prepare_aggregate_handle(
            self.0.as_ref(),
            input,
            selected,
            frozen,
            arguments,
            options,
            control,
        )
    }

    fn prepare_checked(
        &self,
        checked: &crate::CheckedCallEffectInput<'_>,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, crate::CheckedOwnerFailure<FunctionSpecializationFailure>>
    {
        let PureCallPreparation::Aggregate { arguments, options } = options else {
            return Err(wrong_options().into());
        };
        let value = crate::aggregate_kernel::specialize_aggregate_once_checked(
            self.0.as_ref(),
            checked,
            input,
            selected,
            frozen,
            arguments,
            options,
            control,
        )?;
        let effects = value.effects().into();
        let handle = install_aggregate(&self.0.declaration, value.into_prepared(), control)?;
        Ok(PreparedPureCallDraft {
            effects,
            prepared: PreparedPureKernel::Aggregate(handle),
        })
    }
}
fn prepare_aggregate_handle<O: PureFunctionMetadataOwner + PureAggregateImplementation>(
    owner: &RegisteredOwner<O>,
    input: CallEffectInput<'_>,
    selected: Arc<FunctionBindingSelection>,
    frozen: Option<&CallEffects>,
    arguments: ScopedRelationalEffects,
    options: AggregatePreparationOptions,
    control: &dyn PureCompileControl,
) -> Result<PreparedPureCallDraft, FunctionSpecializationFailure> {
    let value = match frozen {
        Some(frozen) => {
            specialize_frozen_aggregate(owner, input, selected, frozen, arguments, options, control)
        }
        None => specialize_aggregate(owner, input, selected, arguments, options, control),
    }?;
    let effects = value.effects().into();
    let handle = install_aggregate(&owner.declaration, value.into_prepared(), control)?;
    Ok(PreparedPureCallDraft {
        effects,
        prepared: PreparedPureKernel::Aggregate(handle),
    })
}
/// The one place where a grouped aggregate kernel becomes a handle.
fn install_aggregate<K: PreparedAggregateKernel>(
    declaration: &FunctionBindingDeclaration,
    kernel: Arc<K>,
    control: &dyn PureCompileControl,
) -> Result<PreparedAggregateHandle, FunctionSpecializationFailure> {
    let overload = &kernel.contract().call().selected().overload;
    let semantics = declaration.aggregate_semantics(overload);
    crate::aggregate_distinct_input::install(kernel, semantics, control)
        .map_err(FunctionSpecializationFailure::from)
}
impl<O: PureFunctionMetadataOwner + PureAggregateWindowImplementation + 'static> InstalledPureOwner
    for AggregateWindowOwner<O>
{
    fn checked_aggregate_adapter(&self) -> Option<Arc<dyn InstalledPureOwner>> {
        Some(Arc::new(Self(self.0.with_prepared_aggregate_admission())))
    }

    fn checked_installation(
        &self,
        implementation: &PureImplementationDeclaration,
    ) -> Option<CheckedInstallationProfile> {
        let overload = &implementation.overload;
        let state_format = Some(self.0.owner.installed_state_format(overload)?);
        let route = match implementation.abi {
            PureKernelAbi::AggregateV1 => self.0.owner.checked_aggregate_preparation(overload),
            PureKernelAbi::AggregateWindowV1 => {
                self.0.owner.checked_aggregate_preparation(overload)?;
                self.0.owner.checked_aggregate_window_preparation(overload)
            }
            _ => return None,
        };
        self.0
            .checked_installation(overload, implementation.abi, route, state_format)
    }

    fn overload_profile(
        &self,
        _overload: &FunctionOverloadId,
    ) -> Option<&dyn PureFunctionMetadataOwner> {
        Some(self.0.owner.as_ref())
    }

    fn accepts_installed_abi(&self, abi: PureKernelAbi) -> bool {
        matches!(
            abi,
            PureKernelAbi::AggregateV1 | PureKernelAbi::AggregateWindowV1
        )
    }
    fn prepare(
        &self,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, FunctionSpecializationFailure> {
        match options {
            PureCallPreparation::Aggregate { arguments, options } => prepare_aggregate_handle(
                self.0.as_ref(),
                input,
                selected,
                frozen,
                arguments,
                options,
                control,
            ),
            PureCallPreparation::AggregateWindow { arguments, options } => {
                let value = match frozen {
                    Some(frozen) => specialize_frozen_aggregate_window(
                        self.0.as_ref(),
                        input,
                        selected,
                        frozen,
                        arguments,
                        options,
                        control,
                    ),
                    None => specialize_aggregate_window(
                        self.0.as_ref(),
                        input,
                        selected,
                        arguments,
                        options,
                        control,
                    ),
                }?;
                Ok(PreparedPureCallDraft {
                    effects: value.effects().into(),
                    prepared: PreparedPureKernel::Window(value.into_prepared()),
                })
            }
            _ => Err(wrong_options()),
        }
    }

    fn prepare_checked(
        &self,
        checked: &crate::CheckedCallEffectInput<'_>,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, crate::CheckedOwnerFailure<FunctionSpecializationFailure>>
    {
        match options {
            options @ PureCallPreparation::Aggregate { .. } => AggregateOwner(self.0.clone())
                .prepare_checked(checked, input, selected, frozen, options, control),
            PureCallPreparation::AggregateWindow { arguments, options } => {
                let value = crate::window_kernel::specialize_aggregate_window_once_checked(
                    self.0.as_ref(),
                    checked,
                    input,
                    selected,
                    frozen,
                    arguments,
                    options,
                    control,
                )?;
                Ok(PreparedPureCallDraft {
                    effects: value.effects().into(),
                    prepared: PreparedPureKernel::Window(value.into_prepared()),
                })
            }
            _ => Err(wrong_options().into()),
        }
    }
}
impl<O: PureFunctionMetadataOwner + PureWindowImplementation> InstalledPureOwner
    for WindowOwner<O>
{
    fn checked_installation(
        &self,
        implementation: &PureImplementationDeclaration,
    ) -> Option<CheckedInstallationProfile> {
        self.0.checked_installation(
            &implementation.overload,
            PureKernelAbi::WindowV1,
            self.0
                .owner
                .checked_window_preparation(&implementation.overload),
            None,
        )
    }

    fn overload_profile(
        &self,
        _overload: &FunctionOverloadId,
    ) -> Option<&dyn PureFunctionMetadataOwner> {
        Some(self.0.owner.as_ref())
    }

    fn accepts_installed_abi(&self, abi: PureKernelAbi) -> bool {
        matches!(abi, PureKernelAbi::WindowV1)
    }
    fn prepare(
        &self,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, FunctionSpecializationFailure> {
        let PureCallPreparation::Window { arguments, options } = options else {
            return Err(wrong_options());
        };
        let value = match frozen {
            Some(frozen) => specialize_frozen_window(
                self.0.as_ref(),
                input,
                selected,
                frozen,
                arguments,
                options,
                control,
            ),
            None => specialize_window(
                self.0.as_ref(),
                input,
                selected,
                arguments,
                options,
                control,
            ),
        }?;
        Ok(PreparedPureCallDraft {
            effects: value.effects().into(),
            prepared: PreparedPureKernel::Window(value.into_prepared()),
        })
    }

    fn prepare_checked(
        &self,
        checked: &crate::CheckedCallEffectInput<'_>,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, crate::CheckedOwnerFailure<FunctionSpecializationFailure>>
    {
        let PureCallPreparation::Window { arguments, options } = options else {
            return Err(wrong_options().into());
        };
        let value = crate::window_kernel::specialize_window_once_checked(
            self.0.as_ref(),
            checked,
            input,
            selected,
            frozen,
            arguments,
            options,
            control,
        )?;
        Ok(PreparedPureCallDraft {
            effects: value.effects().into(),
            prepared: PreparedPureKernel::Window(value.into_prepared()),
        })
    }
}
impl<O: PureFunctionMetadataOwner + PureTableImplementation> InstalledPureOwner for TableOwner<O> {
    fn checked_installation(
        &self,
        implementation: &PureImplementationDeclaration,
    ) -> Option<CheckedInstallationProfile> {
        self.0.checked_installation(
            &implementation.overload,
            PureKernelAbi::TableV1,
            self.0
                .owner
                .checked_table_preparation(&implementation.overload),
            None,
        )
    }

    fn overload_profile(
        &self,
        _overload: &FunctionOverloadId,
    ) -> Option<&dyn PureFunctionMetadataOwner> {
        Some(self.0.owner.as_ref())
    }

    fn accepts_installed_abi(&self, abi: PureKernelAbi) -> bool {
        matches!(abi, PureKernelAbi::TableV1)
    }
    fn prepare(
        &self,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, FunctionSpecializationFailure> {
        let PureCallPreparation::Table { arguments } = options else {
            return Err(wrong_options());
        };
        let value = match frozen {
            Some(frozen) => specialize_frozen_table(
                self.0.as_ref(),
                input,
                selected,
                frozen,
                arguments,
                control,
            ),
            None => specialize_table(self.0.as_ref(), input, selected, arguments, control),
        }?;
        Ok(PreparedPureCallDraft {
            effects: value.effects().into(),
            prepared: PreparedPureKernel::Table(value.into_prepared()),
        })
    }

    fn prepare_checked(
        &self,
        checked: &crate::CheckedCallEffectInput<'_>,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, crate::CheckedOwnerFailure<FunctionSpecializationFailure>>
    {
        let PureCallPreparation::Table { arguments } = options else {
            return Err(wrong_options().into());
        };
        let value = crate::table_kernel::specialize_table_once_checked(
            self.0.as_ref(),
            checked,
            input,
            selected,
            frozen,
            arguments,
            control,
        )?;
        Ok(PreparedPureCallDraft {
            effects: value.effects().into(),
            prepared: PreparedPureKernel::Table(value.into_prepared()),
        })
    }
}
impl<O: PureFunctionMetadataOwner> InstalledPureOwner for ControlOwner<O> {
    fn checked_installation(
        &self,
        implementation: &PureImplementationDeclaration,
    ) -> Option<CheckedInstallationProfile> {
        self.0.checked_installation(
            &implementation.overload,
            PureKernelAbi::ControlIntrinsicV1,
            Some(CheckedPureRoute::new(
                "control-call-v1",
                Self::prepare_checked,
            )),
            None,
        )
    }

    fn accepts_installed_abi(&self, abi: PureKernelAbi) -> bool {
        matches!(abi, PureKernelAbi::ControlIntrinsicV1)
    }
    fn prepare(
        &self,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, FunctionSpecializationFailure> {
        let PureCallPreparation::ControlIntrinsic { arguments } = options else {
            return Err(wrong_options());
        };
        let (receipt, effects) = crate::specialization::refine_once_for_specialization(
            self.0.as_ref(),
            input,
            frozen,
            arguments,
            control,
        )?;
        let call = Arc::new(
            FunctionCallContract::from_refined(input, &receipt, selected, control)
                .map_err(FunctionSpecializationFailure::from)?,
        );
        control
            .checkpoint(CompilePhase::FunctionSpecialization, 0)
            .map_err(FunctionSpecializationFailure::Control)?;
        prepared_control_draft(call, self.1.as_ref(), effects, control)
    }

    fn prepare_checked(
        &self,
        checked: &crate::CheckedCallEffectInput<'_>,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PreparedPureCallDraft, crate::CheckedOwnerFailure<FunctionSpecializationFailure>>
    {
        let PureCallPreparation::ControlIntrinsic { arguments } = options else {
            return Err(wrong_options().into());
        };
        let (receipt, effects) = crate::specialization::refine_once_checked(
            self.0.as_ref(),
            checked,
            input,
            frozen,
            arguments,
            control,
        )?;
        let call = Arc::new(
            FunctionCallContract::from_refined(input, &receipt, selected, control)
                .map_err(FunctionSpecializationFailure::from)?,
        );
        control
            .checkpoint(CompilePhase::FunctionSpecialization, 0)
            .map_err(FunctionSpecializationFailure::Control)?;
        Ok(prepared_control_draft(
            call,
            self.1.as_ref(),
            effects,
            control,
        )?)
    }
}

fn prepared_control_call(
    call: Arc<FunctionCallContract>,
    regexp: Option<&crate::ordered_regexp::RegexpProfile>,
    control: &dyn PureCompileControl,
) -> Result<PreparedPureKernel, FunctionSpecializationFailure> {
    if let Some(profile) = regexp {
        return crate::PreparedRegexp::from_call(profile, call)
            .map(PreparedPureKernel::OrderedRegexp);
    }
    if call.effects().argument_control == ArgumentControl::OrderedRegexp {
        return Err(FunctionSpecializationFailure::InvalidInput(
            "missing ordered regexp owner profile",
        ));
    }
    if call.effects().argument_control == ArgumentControl::NullIf {
        return crate::PreparedNullIf::from_call(call, control).map(PreparedPureKernel::NullIf);
    }
    if call.effects().argument_control == ArgumentControl::CandidateGroup {
        return crate::inlist::PreparedMembership::from_call(call, control)
            .map(PreparedPureKernel::Membership);
    }
    Ok(PreparedPureKernel::ControlIntrinsic(call))
}

fn prepared_control_draft(
    call: Arc<FunctionCallContract>,
    regexp: Option<&crate::ordered_regexp::RegexpProfile>,
    mut effects: ScopedExpressionEffects,
    control: &dyn PureCompileControl,
) -> Result<PreparedPureCallDraft, FunctionSpecializationFailure> {
    let prepared = prepared_control_call(call, regexp, control)?;
    if matches!(&prepared, PreparedPureKernel::Membership(membership)
        if membership.comparison_effects().may_raise_invocation_data)
    {
        effects = effects.with_invocation_data_capability();
    }
    Ok(PreparedPureCallDraft {
        effects: effects.into(),
        prepared,
    })
}

type RegisteredParts<O> = (
    Arc<RegisteredOwner<O>>,
    Arc<[PureImplementationDeclaration]>,
);

fn register_owner<O: PureFunctionMetadataOwner + 'static>(
    owner: Arc<O>,
    allowed: &[PureKernelAbi],
) -> Result<RegisteredParts<O>, PureCatalogError> {
    register_owner_with_declared_only(owner, allowed, &[])
}

fn register_owner_with_declared_only<O: PureFunctionMetadataOwner + 'static>(
    owner: Arc<O>,
    allowed: &[PureKernelAbi],
    declared_only: &[FunctionOverloadId],
) -> Result<RegisteredParts<O>, PureCatalogError> {
    let declaration = owner.binding_declaration();
    declaration.validate_complete_effects()?;
    let mut implementations = owner.implementation_declarations().to_vec();
    implementations.sort_unstable();
    let coverage_error =
        || PureCatalogError::ImplementationCoverage(declaration.function_id().clone());
    if implementations.len() + declared_only.len() != declaration.overloads().len() {
        return Err(coverage_error());
    }
    let mut remaining = implementations.iter().peekable();
    for overload in declaration.overloads() {
        if declared_only.contains(&overload.identity) {
            if remaining
                .peek()
                .is_some_and(|installed| installed.overload == overload.identity)
            {
                return Err(coverage_error());
            }
            continue;
        }
        let implementation = remaining.next().ok_or_else(coverage_error)?;
        if overload.identity != implementation.overload {
            return Err(coverage_error());
        }
        if !allowed.contains(&implementation.abi)
            || (declaration.has_scalar_invocation_data(&overload.identity)?
                && implementation.abi != PureKernelAbi::ScalarInvocationV1)
            || !implementation.abi.accepts(
                declaration.kind(),
                declaration.effect_declaration(&overload.identity)?,
            )
        {
            return Err(PureCatalogError::InvalidAbi {
                function: declaration.function_id().clone(),
                overload: overload.identity.clone(),
            });
        }
    }
    if remaining.next().is_some() {
        return Err(coverage_error());
    }
    let declaration = Arc::new(declaration.clone());
    Ok((
        Arc::new(RegisteredOwner {
            declaration,
            owner,
            aggregate_admission: None,
        }),
        implementations.into(),
    ))
}

fn attach_definition<O: PureFunctionMetadataOwner + 'static>(
    name: impl AsRef<str>,
    visibility: FunctionVisibility,
    registered: Arc<RegisteredOwner<O>>,
    implementations: Arc<[PureImplementationDeclaration]>,
    owner: Arc<dyn InstalledPureOwner>,
    aggregate_resolver: Option<Arc<dyn AggregateSignatureResolver>>,
    declared_only: &[FunctionOverloadId],
) -> Result<FunctionDefinition, PureCatalogError> {
    let mut definition = FunctionDefinition::bound_with_owner(
        name,
        visibility,
        registered.declaration.as_ref().clone(),
        Arc::clone(&registered.owner).binding_resolver_owner(),
        aggregate_resolver,
    )?;
    let binding = definition
        .binding
        .as_mut()
        .expect("bound constructor returns a binding");
    binding.declaration = registered.declaration.clone();
    let checked_entries = if binding.resolver.checked_binding().is_some() {
        let adapter = owner
            .checked_aggregate_adapter()
            .unwrap_or_else(|| owner.clone());
        registered
            .owner
            .implementation_declarations()
            .iter()
            .filter_map(|implementation| {
                let profile = adapter.checked_installation(implementation)?;
                Some(CheckedPureInstallation {
                    identity: InstalledPureKernel {
                        function: registered.declaration.function_id().clone(),
                        kind: registered.declaration.kind(),
                        implementation: profile.implementation,
                        aggregate_state_format: profile.state_format,
                    },
                    support: profile.support,
                    adapter: adapter.clone(),
                    profile: registered.owner.clone(),
                    declaration: registered.declaration.clone(),
                    binding: binding.resolver.clone(),
                })
            })
            .collect()
    } else {
        Arc::from([])
    };
    binding.pure = Some(PureFunctionAttachment {
        implementations,
        owner,
        metadata_owner: registered.owner.clone(),
        declared_only: declared_only.into(),
        checked_entries,
        checked_seal: false,
    });
    Ok(definition)
}

macro_rules! ordinary_registration {
    ($method:ident, $bound:ident, $adapter:ident, $abi:ident) => {
        impl FunctionDefinition {
            pub fn $method<O: PureFunctionMetadataOwner + $bound + 'static>(
                name: impl AsRef<str>,
                visibility: FunctionVisibility,
                owner: Arc<O>,
            ) -> Result<Self, PureCatalogError> {
                let (registered, implementations) = register_owner(owner, &[PureKernelAbi::$abi])?;
                attach_definition(
                    name,
                    visibility,
                    registered.clone(),
                    implementations,
                    Arc::new($adapter(registered)),
                    None,
                    &[],
                )
            }
        }
    };
}
impl FunctionDefinition {
    pub(crate) fn registered_scalar(
        name: impl AsRef<str>,
        visibility: FunctionVisibility,
        owner: Arc<crate::authoring::registration::AuthoredScalar>,
    ) -> Result<Self, PureCatalogError> {
        Self::attach_scalar(name, visibility, owner)
    }

    fn attach_scalar<O: PureFunctionMetadataOwner + ScalarRegistration + 'static>(
        name: impl AsRef<str>,
        visibility: FunctionVisibility,
        owner: Arc<O>,
    ) -> Result<Self, PureCatalogError> {
        let (registered, implementations) = register_owner(owner, &[PureKernelAbi::ScalarV1])?;
        attach_definition(
            name,
            visibility,
            registered.clone(),
            implementations,
            Arc::new(ScalarOwner(registered)),
            None,
            &[],
        )
    }
}
ordinary_registration!(
    try_new_pure_invocation_scalar,
    PureInvocationScalarImplementation,
    InvocationScalarOwner,
    ScalarInvocationV1
);
ordinary_registration!(
    try_new_pure_higher_order,
    PureHigherOrderImplementation,
    HigherOrderOwner,
    HigherOrderV1
);
ordinary_registration!(
    try_new_pure_window,
    PureWindowImplementation,
    WindowOwner,
    WindowV1
);
ordinary_registration!(
    try_new_pure_table,
    PureTableImplementation,
    TableOwner,
    TableV1
);
impl FunctionDefinition {
    /// Project the explicit boundary of the declarations expected to have a
    /// pure installation. Missing checked entries do not turn into exclusions.
    pub fn pure_definition_exclusion(&self) -> Option<String> {
        let Some(binding) = &self.binding else {
            return Some("no binding declaration".to_owned());
        };
        if let Err(error) = binding.declaration.validate_complete_effects() {
            return Some(error.to_string());
        }
        if binding.pure.is_none() {
            let first = &binding.declaration.overloads()[0].identity;
            let cause = FunctionSpecializationFailure::MissingPureImplementation(first.clone());
            return Some(format!("{}: {cause}", first.as_str()));
        }
        None
    }

    /// A gap approved by the declaration's pure registration. Missing
    /// attachments and unknown overload identities cannot supply this fact.
    pub fn is_declared_only_pure_overload(&self, overload: &FunctionOverloadId) -> bool {
        let Some(binding) = &self.binding else {
            return false;
        };
        let Some(attachment) = &binding.pure else {
            return false;
        };
        attachment.declared_only.contains(overload)
    }

    pub(crate) fn registered_scalar_higher_order(
        name: impl AsRef<str>,
        visibility: FunctionVisibility,
        owner: Arc<crate::authoring::registration::AuthoredScalar>,
    ) -> Result<Self, PureCatalogError> {
        Self::attach_scalar_higher_order(name, visibility, owner)
    }

    fn attach_scalar_higher_order<
        O: PureFunctionMetadataOwner + ScalarRegistration + PureHigherOrderImplementation + 'static,
    >(
        name: impl AsRef<str>,
        visibility: FunctionVisibility,
        owner: Arc<O>,
    ) -> Result<Self, PureCatalogError> {
        let (registered, implementations) = register_owner(
            owner,
            &[PureKernelAbi::ScalarV1, PureKernelAbi::HigherOrderV1],
        )?;
        attach_definition(
            name,
            visibility,
            registered.clone(),
            implementations,
            Arc::new(ScalarHigherOrderOwner(registered)),
            None,
            &[],
        )
    }
    pub fn try_new_pure_control<O: PureFunctionMetadataOwner + 'static>(
        name: impl AsRef<str>,
        visibility: FunctionVisibility,
        owner: Arc<O>,
    ) -> Result<Self, PureCatalogError> {
        Self::try_new_control_with_regexp(name, visibility, owner, None)
    }
    pub(crate) fn try_new_control_with_regexp<O: PureFunctionMetadataOwner + 'static>(
        name: impl AsRef<str>,
        visibility: FunctionVisibility,
        owner: Arc<O>,
        regexp: Option<crate::ordered_regexp::RegexpProfile>,
    ) -> Result<Self, PureCatalogError> {
        let (registered, implementations) =
            register_owner(owner, &[PureKernelAbi::ControlIntrinsicV1])?;
        attach_definition(
            name,
            visibility,
            registered.clone(),
            implementations,
            Arc::new(ControlOwner(registered, regexp)),
            None,
            &[],
        )
    }
    /// The retained legacy signature port is supplied by the same owner. Pure
    /// compilation only uses exact bindings/typed prepare and never this port.
    pub fn try_new_pure_aggregate<
        O: PureFunctionMetadataOwner
            + PureAggregateImplementation
            + AggregateSignatureResolver
            + 'static,
    >(
        name: impl AsRef<str>,
        visibility: FunctionVisibility,
        owner: Arc<O>,
    ) -> Result<Self, PureCatalogError> {
        let legacy = owner.clone();
        let (registered, implementations) = register_owner(owner, &[PureKernelAbi::AggregateV1])?;
        attach_definition(
            name,
            visibility,
            registered.clone(),
            implementations,
            Arc::new(AggregateOwner(registered)),
            Some(legacy),
            &[],
        )
    }

    /// Declared signatures remain bindable even when this edition installs
    /// only a subset of the family.
    pub fn try_new_pure_aggregate_with_declared_only<O>(
        name: impl AsRef<str>,
        visibility: FunctionVisibility,
        owner: Arc<O>,
        declared_only: &[FunctionOverloadId],
    ) -> Result<Self, PureCatalogError>
    where
        O: PureFunctionMetadataOwner
            + PureAggregateImplementation
            + AggregateSignatureResolver
            + 'static,
    {
        let legacy = owner.clone();
        let (registered, implementations) =
            register_owner_with_declared_only(owner, &[PureKernelAbi::AggregateV1], declared_only)?;
        attach_definition(
            name,
            visibility,
            registered.clone(),
            implementations,
            Arc::new(AggregateOwner(registered)),
            Some(legacy),
            declared_only,
        )
    }

    /// One registered binding author can install distinct aggregate kernels
    /// with different lifecycle support. Both kernels use the same checked
    /// binding declaration and dispatch by the selected overload identity.
    pub fn try_new_pure_aggregate_overloads<W, A>(
        name: impl AsRef<str>,
        visibility: FunctionVisibility,
        window: Arc<W>,
        ordinary: Arc<A>,
    ) -> Result<Self, PureCatalogError>
    where
        W: PureFunctionMetadataOwner
            + PureAggregateWindowImplementation
            + AggregateSignatureResolver
            + 'static,
        A: PureFunctionMetadataOwner + PureAggregateImplementation + 'static,
    {
        let legacy = window.clone();
        let (registered, implementations) = register_owner(
            window,
            &[PureKernelAbi::AggregateV1, PureKernelAbi::AggregateWindowV1],
        )?;
        let mut declared_ordinary = ordinary.implementation_declarations().to_vec();
        declared_ordinary.sort_unstable();
        if registered.declaration.as_ref() != ordinary.binding_declaration()
            || !implementations
                .iter()
                .filter(|entry| entry.abi == PureKernelAbi::AggregateV1)
                .eq(declared_ordinary.iter())
        {
            return Err(PureCatalogError::ImplementationCoverage(
                registered.declaration.function_id().clone(),
            ));
        }
        let grouped: Arc<dyn InstalledPureOwner> =
            Arc::new(AggregateOwner(Arc::new(RegisteredOwner {
                declaration: registered.declaration.clone(),
                owner: ordinary,
                aggregate_admission: None,
            })));
        let both: Arc<dyn InstalledPureOwner> = Arc::new(AggregateWindowOwner(registered.clone()));
        let routes = implementations
            .iter()
            .map(|entry| {
                let adapter = if entry.abi == PureKernelAbi::AggregateV1 {
                    &grouped
                } else {
                    &both
                };
                (entry.overload.clone(), adapter.clone())
            })
            .collect();
        let owner = Arc::new(AggregateOverloadOwners { routes });
        attach_definition(
            name,
            visibility,
            registered,
            implementations,
            owner,
            Some(legacy),
            &[],
        )
    }

    /// Install one checked aggregate-window adapter for each overload. All
    /// implementations must agree with the resolver's full declaration.
    pub fn try_new_pure_aggregate_window_routes<O>(
        name: impl AsRef<str>,
        visibility: FunctionVisibility,
        binding: Arc<O>,
        routes: impl IntoIterator<Item = PureAggregateWindowRoute>,
    ) -> Result<Self, PureCatalogError>
    where
        O: PureFunctionMetadataOwner
            + PureAggregateWindowImplementation
            + AggregateSignatureResolver
            + 'static,
    {
        let (registered, implementations) =
            register_owner(binding.clone(), &[PureKernelAbi::AggregateWindowV1])?;
        let mut routes = routes.into_iter().collect::<Vec<_>>();
        routes.sort_unstable_by(|a, b| a.implementation.overload.cmp(&b.implementation.overload));
        if routes.len() != implementations.len()
            || routes
                .iter()
                .zip(implementations.iter())
                .any(|(route, expected)| {
                    &route.implementation != expected || route.declaration != registered.declaration
                })
        {
            return Err(PureCatalogError::ImplementationCoverage(
                registered.declaration.function_id().clone(),
            ));
        }
        let routes = routes
            .into_iter()
            .map(|route| {
                (
                    route.implementation.overload,
                    (route.build)(registered.declaration.clone()),
                )
            })
            .collect();
        attach_definition(
            name,
            visibility,
            registered,
            implementations,
            Arc::new(AggregateOverloadOwners { routes }),
            Some(binding),
            &[],
        )
    }

    pub fn try_new_pure_aggregate_window<
        O: PureFunctionMetadataOwner
            + PureAggregateWindowImplementation
            + AggregateSignatureResolver
            + 'static,
    >(
        name: impl AsRef<str>,
        visibility: FunctionVisibility,
        owner: Arc<O>,
    ) -> Result<Self, PureCatalogError> {
        let legacy = owner.clone();
        let (registered, implementations) = register_owner(
            owner,
            &[PureKernelAbi::AggregateV1, PureKernelAbi::AggregateWindowV1],
        )?;
        attach_definition(
            name,
            visibility,
            registered.clone(),
            implementations,
            Arc::new(AggregateWindowOwner(registered)),
            Some(legacy),
            &[],
        )
    }
}

/// This type can only be created by complete metadata/typed-owner/independent
/// installed-manifest closure. A metadata-only EngineFunctionCatalog cannot
/// become this type through a public constructor or unchecked conversion.
#[derive(Clone, Debug)]
pub struct PureEngineFunctionCatalog {
    catalog: EngineFunctionCatalog,
}
impl EngineFunctionCatalogBuilder {
    /// Publish the production dispatcher only after the independently bound
    /// checked entries agree with every expected declaration.
    // Design: ADR-0285 (docs/adr/ADR-0285-checked-function-installations-own-execution-admission.md)
    pub fn seal_checked_pure(
        mut self,
        entries: impl IntoIterator<Item = CheckedPureInstallation>,
    ) -> Result<PureEngineFunctionCatalog, PureCatalogError> {
        self.finish_partial_scalars()?;
        let mut actual = BTreeMap::new();
        for entry in entries {
            let record = &entry.identity;
            let key = (
                record.function.clone(),
                record.kind,
                record.implementation.overload.clone(),
            );
            if actual.insert(key.clone(), entry).is_some() {
                return Err(installation_mismatch(key, "duplicate checked installation"));
            }
        }
        for definition in self.definitions.values_mut() {
            let binding = definition.binding.as_mut().ok_or_else(|| {
                FunctionCatalogError::MissingBindingDeclaration {
                    name: definition.canonical_name.clone(),
                    kind: definition.kind,
                }
            })?;
            binding.declaration.validate_complete_effects()?;
            let function = binding.declaration.function_id();
            let kind = binding.declaration.kind();
            let attachment = binding
                .pure
                .as_mut()
                .ok_or_else(|| PureCatalogError::MissingOwner(function.clone()))?;
            let mut validated = Vec::with_capacity(attachment.implementations.len());
            for implementation in attachment.implementations.iter() {
                let overload = &implementation.overload;
                let key = (function.clone(), kind, overload.clone());
                let entry = actual.remove(&key).ok_or_else(|| {
                    installation_mismatch(key.clone(), "missing checked installation")
                })?;
                let expected_state = binding
                    .declaration
                    .overloads()
                    .iter()
                    .find(|declared| &declared.identity == overload)
                    .and_then(|declared| declared.aggregate.as_ref())
                    .map(|aggregate| &aggregate.state_format);
                if entry.identity.implementation != *implementation
                    || entry.identity.aggregate_state_format.as_ref() != expected_state
                {
                    return Err(installation_mismatch(
                        key,
                        "checked implementation identity, ABI or state format differs from the declaration",
                    ));
                }
                match (implementation.abi, entry.support) {
                    (PureKernelAbi::ScalarV1, InstallationSupport::RegisteredScalar) => {}
                    (PureKernelAbi::ScalarV1, _) | (_, InstallationSupport::RegisteredScalar) => {
                        return Err(installation_mismatch(
                            key,
                            "support declaration differs from the installed ABI",
                        ));
                    }
                    (_, InstallationSupport::Versioned(version)) => {
                        crate::validate_stable_identity("checked pure support rule", version)?;
                    }
                }
                if !Arc::ptr_eq(&entry.declaration, &binding.declaration) {
                    return Err(installation_mismatch(
                        key,
                        "checked entries do not share the original binding author",
                    ));
                }
                validated.push(entry);
            }
            if let Some(first) = validated.first() {
                binding.resolver = first.binding.clone();
            }
            attachment.checked_entries = validated.into();
            attachment.checked_seal = true;
        }
        if let Some((key, _)) = actual.pop_first() {
            return Err(installation_mismatch(
                key,
                "unexpected checked installation",
            ));
        }
        Ok(PureEngineFunctionCatalog {
            catalog: self.seal_bound()?,
        })
    }

    pub fn seal_pure(
        mut self,
        installed: impl IntoIterator<Item = InstalledPureKernel>,
    ) -> Result<PureEngineFunctionCatalog, PureCatalogError> {
        self.finish_partial_scalars()?;
        let mut expected = BTreeMap::new();
        for definition in self.definitions() {
            let binding = definition.binding.as_ref().ok_or_else(|| {
                PureCatalogError::Catalog(FunctionCatalogError::MissingBindingDeclaration {
                    name: definition.canonical_name.clone(),
                    kind: definition.kind(),
                })
            })?;
            binding.declaration.validate_complete_effects()?;
            let attachment = binding.pure.as_ref().ok_or_else(|| {
                PureCatalogError::MissingOwner(binding.declaration.function_id().clone())
            })?;
            for implementation in attachment.implementations.iter() {
                let overload = binding
                    .declaration
                    .overloads()
                    .iter()
                    .find(|overload| overload.identity == implementation.overload)
                    .ok_or_else(|| {
                        PureCatalogError::ImplementationCoverage(
                            binding.declaration.function_id().clone(),
                        )
                    })?;
                let base = binding
                    .declaration
                    .effect_declaration(&implementation.overload)?;
                if !implementation.abi.accepts(binding.declaration.kind(), base)
                    || (binding
                        .declaration
                        .has_scalar_invocation_data(&overload.identity)?
                        && implementation.abi != PureKernelAbi::ScalarInvocationV1)
                {
                    return Err(PureCatalogError::InvalidAbi {
                        function: binding.declaration.function_id().clone(),
                        overload: implementation.overload.clone(),
                    });
                }
                let record = InstalledPureKernel {
                    function: binding.declaration.function_id().clone(),
                    kind: binding.declaration.kind(),
                    implementation: implementation.clone(),
                    aggregate_state_format: overload
                        .aggregate
                        .as_ref()
                        .map(|aggregate| aggregate.state_format.clone()),
                };
                expected.insert(
                    (
                        record.function.clone(),
                        record.implementation.overload.clone(),
                    ),
                    record,
                );
            }
        }
        let mut actual = BTreeMap::new();
        for record in installed {
            if actual
                .insert(
                    (
                        record.function.clone(),
                        record.implementation.overload.clone(),
                    ),
                    record,
                )
                .is_some()
            {
                return Err(PureCatalogError::InstalledManifestMismatch);
            }
        }
        if expected != actual {
            return Err(PureCatalogError::InstalledManifestMismatch);
        }
        Ok(PureEngineFunctionCatalog {
            catalog: self.seal_bound()?,
        })
    }
}
fn installation_mismatch(
    (function, kind, overload): (FunctionId, FunctionKind, FunctionOverloadId),
    reason: &'static str,
) -> PureCatalogError {
    PureCatalogError::CheckedInstallationMismatch {
        function,
        kind,
        overload,
        reason,
    }
}

/// One SQL-visible name and originally installed overload.
#[derive(Clone, Copy, Debug)]
pub struct PublicFunctionOverload<'a> {
    pub name: &'a str,
    pub function_id: &'a FunctionId,
    pub overload_id: &'a FunctionOverloadId,
    pub return_type: &'a str,
    pub argument_types: &'a str,
    pub kind: FunctionKind,
    pub deterministic: bool,
    pub description: &'a str,
}

impl PureEngineFunctionCatalog {
    pub fn installed_overload_observed<'a>(
        &'a self,
        function: &FunctionId,
        kind: FunctionKind,
        overload: &FunctionOverloadId,
        control: &dyn PureCompileControl,
    ) -> Result<PureOverloadDeclaration<'a>, FunctionSpecializationFailure> {
        self.catalog
            .pure_overload_declaration_observed(function, kind, overload, control)
            .map_err(|error| match error {
                FunctionSpecializationFailure::Binding(FunctionBindingError::UnknownFunction) => {
                    FunctionSpecializationFailure::MissingPureImplementation(overload.clone())
                }
                other => other,
            })
    }

    /// Borrow published overloads without allocating rows or copying strings.
    pub fn public_function_overloads(&self) -> impl Iterator<Item = PublicFunctionOverload<'_>> {
        self.catalog
            .definitions()
            .iter()
            .filter_map(|function| {
                if function.visibility() == FunctionVisibility::Public {
                    Some((function, function.binding_declaration()?))
                } else {
                    None
                }
            })
            .flat_map(|(function, declaration)| {
                declaration
                    .public_signatures()
                    .filter(move |(overload, _)| {
                        !function.is_declared_only_pure_overload(&overload.identity)
                    })
                    .map(move |(overload, signature)| PublicFunctionOverload {
                        name: function.canonical_name(),
                        function_id: declaration.function_id(),
                        overload_id: &overload.identity,
                        return_type: &signature.return_type,
                        argument_types: &signature.argument_types,
                        kind: declaration.kind(),
                        deterministic: signature.deterministic.unwrap_or_else(|| {
                            overload.semantics.volatility.is_replica_deterministic()
                        }),
                        description: &signature.description,
                    })
            })
            .chain(
                self.catalog
                    .session_scalar
                    .iter()
                    .map(SessionScalar::public_overload),
            )
    }

    pub fn metadata(&self) -> &EngineFunctionCatalog {
        &self.catalog
    }
    pub fn digest(&self) -> [u8; 32] {
        self.catalog.digest()
    }
    pub fn prepare_fresh(
        &self,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PureCallSpecialization, FunctionSpecializationFailure> {
        self.prepare(input, selected, None, options, control)
    }
    /// BE always supplies frozen facts. There is no public optional/fresh
    /// fallback on the frozen path and no SQL name parameter to re-resolve.
    pub fn prepare_frozen(
        &self,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: &CallEffects,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PureCallSpecialization, FunctionSpecializationFailure> {
        self.prepare(input, selected, Some(frozen), options, control)
    }
    /// The actual BE caller supplies its original finite construction scope.
    /// Binding validation and all installed owner repeats consume one exact
    /// borrowed receipt; an unconverted owner never falls back to pure work.
    pub fn prepare_frozen_with_creator_in<H>(
        &self,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: &CallEffects,
        options: PureCallPreparation,
        creation: &mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>,
        control: &dyn PureCompileControl,
    ) -> Result<PureCallSpecialization, CheckedCallPreparationFailure<H>> {
        prepare_selected_with_creation(
            &self.catalog,
            input,
            selected,
            Some(frozen),
            options,
            control,
            Some(creation),
        )
    }
    fn prepare(
        &self,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PureCallSpecialization, FunctionSpecializationFailure> {
        prepare_selected(&self.catalog, input, selected, frozen, options, control)
    }
}

impl EngineFunctionCatalog {
    /// Loan the checked registrations emitted by the typed adapters during
    /// original construction. Metadata-only definitions produce no entries.
    pub fn checked_pure_installations(&self) -> impl Iterator<Item = CheckedPureInstallation> + '_ {
        self.definitions()
            .iter()
            .filter_map(|definition| definition.binding.as_ref()?.pure.as_ref())
            .flat_map(|attachment| attachment.checked_entries.iter().cloned())
    }

    /// Look up one registered base by exact identities without resolving a
    /// SQL name or constructing a selected signature. A metadata-only entry
    /// has no capability here. This loan uses the same attachment and effect
    /// declaration consulted by actual selected preparation below.
    pub fn pure_overload_declaration_observed<'a>(
        &'a self,
        function_id: &FunctionId,
        kind: FunctionKind,
        overload: &FunctionOverloadId,
        control: &dyn PureCompileControl,
    ) -> Result<PureOverloadDeclaration<'a>, FunctionSpecializationFailure> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
        let result = (|| {
            let binding = lookup_selected_binding(self, function_id, &mut work)?;
            let exact_kind = binding.declaration.kind() == kind;
            work.step()?;
            if !exact_kind {
                return Err(FunctionSpecializationFailure::InvalidInput(
                    "pure preparation has a different exact kind or selected owner",
                ));
            }
            lookup_installed_overload(binding, overload, &mut work)
        })();
        work.finish_result(result, FunctionSpecializationFailure::from)
    }

    /// Prepare one exact selected implementation from this catalogue's
    /// original installed attachment. This grants no whole-catalogue seal and
    /// never resolves a SQL name or manufactures missing implementation facts.
    pub fn prepare_fresh_selected(
        &self,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PureCallSpecialization, FunctionSpecializationFailure> {
        prepare_selected(self, input, selected, None, options, control)
    }
    /// Prepare this exact installed overload from original frozen call facts.
    /// This grants no whole-catalogue seal and cannot fall back to fresh facts.
    pub fn prepare_frozen_selected(
        &self,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: &CallEffects,
        options: PureCallPreparation,
        control: &dyn PureCompileControl,
    ) -> Result<PureCallSpecialization, FunctionSpecializationFailure> {
        prepare_selected(self, input, selected, Some(frozen), options, control)
    }
}

fn lookup_selected_binding<'a>(
    catalog: &'a EngineFunctionCatalog,
    function_id: &FunctionId,
    work: &mut CompileCheckpoints<'_>,
) -> Result<&'a FunctionBindingDefinition, FunctionSpecializationFailure> {
    let definition = catalog.definition_by_id(function_id);
    work.step()?;
    let definition = definition.ok_or(FunctionSpecializationFailure::Binding(
        FunctionBindingError::UnknownFunction,
    ))?;
    let binding = definition.binding.as_ref();
    work.step()?;
    binding.ok_or(FunctionSpecializationFailure::Binding(
        FunctionBindingError::MissingBindingDeclaration,
    ))
}

fn lookup_installed_overload<'a>(
    binding: &'a FunctionBindingDefinition,
    overload: &FunctionOverloadId,
    work: &mut CompileCheckpoints<'_>,
) -> Result<PureOverloadDeclaration<'a>, FunctionSpecializationFailure> {
    let attachment = binding.pure.as_ref();
    work.step()?;
    let attachment = attachment.ok_or_else(|| {
        FunctionSpecializationFailure::MissingPureImplementation(overload.clone())
    })?;
    let effects = binding.declaration.effect_declaration(overload);
    work.step()?;
    let effects = effects?;
    let index = attachment
        .implementations
        .binary_search_by(|record| record.overload.cmp(overload));
    work.step()?;
    let implementation_index = index
        .map_err(|_| FunctionSpecializationFailure::MissingPureImplementation(overload.clone()))?;
    Ok(PureOverloadDeclaration {
        attachment,
        implementation_index,
        effects,
    })
}

fn prepare_selected(
    catalog: &EngineFunctionCatalog,
    input: CallEffectInput<'_>,
    selected: Arc<FunctionBindingSelection>,
    frozen: Option<&CallEffects>,
    options: PureCallPreparation,
    control: &dyn PureCompileControl,
) -> Result<PureCallSpecialization, FunctionSpecializationFailure> {
    prepare_selected_with_creation::<std::convert::Infallible>(
        catalog, input, selected, frozen, options, control, None,
    )
    .map_err(|error| match error {
        CheckedCallPreparationFailure::Preparation(crate::CheckedOwnerFailure::Original(error)) => {
            error
        }
        CheckedCallPreparationFailure::Binding(crate::FunctionBindingCreationFailure::Binding(
            error,
        )) => error.into(),
        CheckedCallPreparationFailure::Binding(crate::FunctionBindingCreationFailure::Creator(
            never,
        )) => match never {},
        CheckedCallPreparationFailure::Binding(
            crate::FunctionBindingCreationFailure::Resource(_),
        )
        | CheckedCallPreparationFailure::Binding(
            crate::FunctionBindingCreationFailure::UnconvertedResolverOwner,
        )
        | CheckedCallPreparationFailure::Preparation(
            crate::CheckedOwnerFailure::UnconvertedOwner,
        ) => unreachable!("pure validation cannot refuse an absent construction creator"),
    })
}

fn prepare_selected_with_creation<H>(
    catalog: &EngineFunctionCatalog,
    input: CallEffectInput<'_>,
    selected: Arc<FunctionBindingSelection>,
    frozen: Option<&CallEffects>,
    options: PureCallPreparation,
    control: &dyn PureCompileControl,
    mut creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
) -> Result<PureCallSpecialization, CheckedCallPreparationFailure<H>> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
    let result: Result<PureCallSpecialization, CheckedCallPreparationFailure<H>> = (|| {
        let binding = lookup_selected_binding(catalog, input.function_id, &mut work)?;
        let exact_owner = binding.declaration.kind() == input.kind
            && std::ptr::eq(input.selected, selected.as_ref());
        work.step()?;
        if !exact_owner {
            return Err(FunctionSpecializationFailure::InvalidInput(
                "pure preparation has a different exact kind or selected owner",
            )
            .into());
        }
        // Use the same complete selected-signature author as frozen metadata
        // consumers. Owner refinement below still validates its own facts.
        work.flush()?;
        let requires_checked = binding
            .resolver
            .requires_checked_preparation(&binding.declaration, &selected.overload);
        let checked = match creation.as_mut() {
            Some(scope) => Some(catalog.check_call_effect_input_with_creator_in(
                input,
                &mut **scope,
                control,
            )?),
            None if requires_checked => {
                Some(catalog.check_call_effect_input_without_creator(input, control)?)
            }
            None => {
                catalog
                    .validate_frozen_selection(
                        input.function_id,
                        input.kind,
                        selected.as_ref(),
                        input.request,
                        control,
                    )
                    .map_err(FunctionSpecializationFailure::from)?;
                None
            }
        };
        work.flush()?;
        let declaration = lookup_installed_overload(binding, &selected.overload, &mut work)?;
        if requires_checked && declaration.checked_installation().is_none() {
            return Err(FunctionSpecializationFailure::MissingPureImplementation(
                selected.overload.clone(),
            )
            .into());
        }
        let attachment = declaration.attachment;
        let index = declaration.implementation_index;
        let accepts = attachment.implementations[index]
            .abi
            .accepts_preparation(&options);
        work.step()?;
        if !accepts {
            return Err(wrong_options().into());
        }
        work.flush()?;
        let draft = match &checked {
            Some(checked) => {
                checked
                    .require_catalog(catalog)
                    .map_err(FunctionSpecializationFailure::from)?;
                declaration
                    .adapter()
                    .prepare_checked(checked, input, selected, frozen, options, control)
                    .map_err(CheckedCallPreparationFailure::Preparation)?
            }
            None => declaration
                .adapter()
                .prepare(input, selected, frozen, options, control)?,
        };
        work.flush()?;
        Ok(PureCallSpecialization {
            prepared: draft.prepared,
            effects: draft.effects,
            implementations: attachment.implementations.clone(),
            implementation_index: index,
            source: if frozen.is_some() {
                PurePreparationSource::Frozen
            } else {
                PurePreparationSource::Fresh
            },
        })
    })();
    work.finish_result(result, CheckedCallPreparationFailure::from)
}

#[derive(Debug)]
pub enum CheckedCallPreparationFailure<H> {
    Binding(crate::FunctionBindingCreationFailure<H>),
    Preparation(crate::CheckedOwnerFailure<FunctionSpecializationFailure>),
}
impl<H> CheckedCallPreparationFailure<H> {
    pub(crate) fn is_interruption(&self) -> bool {
        match self {
            Self::Binding(
                crate::FunctionBindingCreationFailure::Creator(_)
                | crate::FunctionBindingCreationFailure::Resource(_)
                | crate::FunctionBindingCreationFailure::Binding(FunctionBindingError::Control(_)),
            ) => true,
            Self::Preparation(crate::CheckedOwnerFailure::Original(cause)) => {
                cause.is_interruption()
            }
            _ => false,
        }
    }
}
impl<H> From<crate::FunctionBindingCreationFailure<H>> for CheckedCallPreparationFailure<H> {
    fn from(error: crate::FunctionBindingCreationFailure<H>) -> Self {
        Self::Binding(error)
    }
}
impl<H> From<FunctionSpecializationFailure> for CheckedCallPreparationFailure<H> {
    fn from(error: FunctionSpecializationFailure) -> Self {
        Self::Preparation(crate::CheckedOwnerFailure::Original(error))
    }
}
impl<H> From<novarocks_scalar_types::CompileControlError> for CheckedCallPreparationFailure<H> {
    fn from(error: novarocks_scalar_types::CompileControlError) -> Self {
        FunctionSpecializationFailure::Control(error).into()
    }
}
impl EngineFunctionCatalog {
    pub(crate) fn prepare_selected_checked_with_creator_in<H>(
        &self,
        input: CallEffectInput<'_>,
        selected: Arc<FunctionBindingSelection>,
        frozen: Option<&CallEffects>,
        options: PureCallPreparation,
        creation: &mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>,
        control: &dyn PureCompileControl,
    ) -> Result<PureCallSpecialization, CheckedCallPreparationFailure<H>> {
        prepare_selected_with_creation(
            self,
            input,
            selected,
            frozen,
            options,
            control,
            Some(creation),
        )
    }
}

pub(crate) fn digest_pure_attachment(
    hasher: &mut Sha256,
    attachment: Option<&PureFunctionAttachment>,
) {
    let Some(attachment) = attachment else {
        hasher.update([0]);
        return;
    };
    hasher.update([1]);
    hasher.update((attachment.implementations.len() as u64).to_be_bytes());
    for implementation in attachment.implementations.iter() {
        digest_text(hasher, implementation.overload.as_str());
        digest_text(hasher, implementation.implementation.as_str());
        hasher.update([implementation.abi.tag()]);
    }
    if attachment.checked_seal {
        hasher.update(b"checked-pure-execution-v1\0");
        for entry in attachment.checked_entries.iter() {
            if let InstallationSupport::Versioned(version) = entry.support {
                digest_text(hasher, version);
            }
            if let Some(format) = &entry.identity.aggregate_state_format {
                hasher.update([1]);
                digest_text(hasher, format.as_str());
            } else {
                hasher.update([0]);
            }
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod typed_tests;

#[cfg(test)]
#[path = "pure_catalogue/selected_fresh_tests.rs"]
mod selected_fresh_tests;

#[cfg(test)]
#[path = "pure_catalogue/checked_selection_tests.rs"]
mod checked_selection_tests;

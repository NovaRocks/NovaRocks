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

//! Hidden complete-state MIN/MAX bindings over the ordinary comparison owner.
use super::aggregate_extrema::ExtremaOperation;
use super::mv_extremum_kernel::MvExtremumBuildKernel;
use crate::aggregate_maintenance::extremum_admission;
use crate::kernel_control::{compile_failure, invalid};
use crate::*;
use arrow_schema::{DataType, Field};
use novarocks_scalar_types::{
    AggregateStateArgumentContract, CallEffects, CallProofScope, CompileCheckpoints, CompilePhase,
    FunctionEffectDeclaration, PureCompileControl, ValueField, ValueKind, ValueLayout,
    ValueTypeRef, ValueTypeStorageLifetime, arrow_data_types_exact_observed,
};
use std::{fmt::Display, sync::Arc};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvExtremumKernel {
    MinState,
    MaxState,
    MinDelta,
    MaxDelta,
    MinApply,
    MaxApply,
    MinAppendApply,
    MaxAppendApply,
}

impl MvExtremumKernel {
    pub const fn function_id(self) -> &'static str {
        match self {
            Self::MinState => "builtin.aggregate/__mv_min_state/v1",
            Self::MaxState => "builtin.aggregate/__mv_max_state/v1",
            Self::MinDelta => "builtin.aggregate/__mv_min_delta/v1",
            Self::MaxDelta => "builtin.aggregate/__mv_max_delta/v1",
            Self::MinApply => "builtin.scalar/__mv_min_apply/v1",
            Self::MaxApply => "builtin.scalar/__mv_max_apply/v1",
            Self::MinAppendApply => "builtin.scalar/__mv_min_append_apply/v1",
            Self::MaxAppendApply => "builtin.scalar/__mv_max_append_apply/v1",
        }
    }

    pub const fn overload_id(self) -> &'static str {
        match self {
            Self::MinState => "builtin.aggregate/__mv_min_state/derived-v1",
            Self::MaxState => "builtin.aggregate/__mv_max_state/derived-v1",
            Self::MinDelta => "builtin.aggregate/__mv_min_delta/derived-v1",
            Self::MaxDelta => "builtin.aggregate/__mv_max_delta/derived-v1",
            Self::MinApply => "builtin.scalar/__mv_min_apply/derived-v1",
            Self::MaxApply => "builtin.scalar/__mv_max_apply/derived-v1",
            Self::MinAppendApply => "builtin.scalar/__mv_min_append_apply/derived-v1",
            Self::MaxAppendApply => "builtin.scalar/__mv_max_append_apply/derived-v1",
        }
    }

    pub const fn kind(self) -> FunctionKind {
        match self {
            Self::MinApply | Self::MaxApply | Self::MinAppendApply | Self::MaxAppendApply => {
                FunctionKind::Scalar
            }
            _ => FunctionKind::Aggregate,
        }
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::MinState => "__mv_min_state",
            Self::MaxState => "__mv_max_state",
            Self::MinDelta => "__mv_min_delta",
            Self::MaxDelta => "__mv_max_delta",
            Self::MinApply => "__mv_min_apply",
            Self::MaxApply => "__mv_max_apply",
            Self::MinAppendApply => "__mv_min_append_apply",
            Self::MaxAppendApply => "__mv_max_append_apply",
        }
    }

    pub fn ordinary(self) -> PersistentAggregateContract {
        let noun = match self.operation() {
            ExtremaOperation::Min => "min",
            ExtremaOperation::Max => "max",
        };
        PersistentAggregateContract {
            function: FunctionId::try_new(format!("builtin.aggregate/{noun}/v1"))
                .expect("static extremum function"),
            overload: FunctionOverloadId::try_new(format!("builtin.aggregate/{noun}/derived-v1"))
                .expect("static extremum overload"),
            state_format: AggregateStateFormatIdentity::try_new(format!(
                "novarocks/{noun}/state-v1"
            ))
            .expect("static extremum format"),
        }
    }

    pub fn supports_signed_input(value: &FunctionValueType) -> bool {
        crate::aggregate_maintenance::signed_extremum_integral_input(value)
    }

    pub fn bind(
        self,
        catalog: &EngineFunctionCatalog,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        catalog.resolve_bound_trusted_at_overload(
            &FunctionId::try_new(self.function_id()).expect("static MV extremum identity"),
            self.kind(),
            &FunctionOverloadId::try_new(self.overload_id()).expect("static MV extremum overload"),
            request,
            control,
        )
    }

    fn names(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Self::MinState => (
                "__mv_min_state",
                "min",
                "novarocks/mv/min-build-exchange-v1",
            ),
            Self::MaxState => (
                "__mv_max_state",
                "max",
                "novarocks/mv/max-build-exchange-v1",
            ),
            _ => unreachable!("signed extrema use their own exact binding owner"),
        }
    }

    pub(super) fn operation(self) -> ExtremaOperation {
        match self {
            Self::MinState | Self::MinDelta | Self::MinApply | Self::MinAppendApply => {
                ExtremaOperation::Min
            }
            Self::MaxState | Self::MaxDelta | Self::MaxApply | Self::MaxAppendApply => {
                ExtremaOperation::Max
            }
        }
    }
}

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    for family in [MvExtremumKernel::MinState, MvExtremumKernel::MaxState] {
        let (name, _, _) = family.names();
        let definition = FunctionDefinition::try_new_pure_aggregate(
            name,
            FunctionVisibility::Hidden,
            Arc::new(MvExtremumOwner::new(family)?),
        )
        .map_err(|error| registration_error(&error))?;
        builder.register(definition)?;
    }
    super::mv_extremum_signed_owner::register(builder)
}

fn registration_error(error: &dyn Display) -> FunctionCatalogError {
    FunctionCatalogError::InvalidStableIdentity {
        subject: "builtin MV extremum owner",
        value: error.to_string().into(),
    }
}

pub(crate) struct MvExtremumOwner {
    family: MvExtremumKernel,
    declaration: FunctionBindingDeclaration,
    implementations: [PureImplementationDeclaration; 1],
    exchange: AggregateStateFormatIdentity,
    ordinary: PersistentAggregateContract,
    count_type: FunctionValueType,
}

impl MvExtremumOwner {
    fn new(family: MvExtremumKernel) -> Result<Self, FunctionCatalogError> {
        let (name, ordinary, exchange) = family.names();
        let function = FunctionId::try_new(family.function_id())
            .map_err(|error| registration_error(&error))?;
        let overload = FunctionOverloadId::try_new(family.overload_id())
            .map_err(|error| registration_error(&error))?;
        let exchange = AggregateStateFormatIdentity::try_new(exchange)
            .map_err(|error| registration_error(&error))?;
        let declared = super::aggregate_extrema_owner::effects();
        let declaration = FunctionBindingDeclaration::try_new(
            function,
            FunctionKind::Aggregate,
            [FunctionOverloadDeclaration {
                identity: overload.clone(),
                argument_pattern: "(exact reproducible MIN/MAX value)".into(),
                result_pattern: "row(_value T, _multiplicity i64, _non_nulls i64)".into(),
                semantics: FunctionSemantics {
                    volatility: declared.value_stability,
                    argument_evaluation: FunctionArgumentEvaluation::Eager,
                    failure_behavior: declared.failure_behavior,
                    intrinsic_row_error: declared.own_row_error,
                },
                effects: Some(declared),
                aggregate: Some(AggregateBindingDeclaration {
                    state_argument_contract: AggregateStateArgumentContract::ExactSignature,
                    intermediate_pattern: "typed durable extremum witness lanes".into(),
                    state_format: exchange.clone(),
                }),
            }],
        )
        .map_err(|error| registration_error(&error))?;
        Ok(Self {
            family,
            declaration,
            implementations: [PureImplementationDeclaration {
                overload,
                implementation: PureImplementationId::try_new(format!(
                    "builtin.aggregate/{name}/selected-v1"
                ))?,
                abi: PureKernelAbi::AggregateV1,
            }],
            exchange,
            ordinary: PersistentAggregateContract {
                function: FunctionId::try_new(format!("builtin.aggregate/{ordinary}/v1"))
                    .map_err(|error| registration_error(&error))?,
                overload: FunctionOverloadId::try_new(format!(
                    "builtin.aggregate/{ordinary}/derived-v1"
                ))
                .map_err(|error| registration_error(&error))?,
                state_format: AggregateStateFormatIdentity::try_new(format!(
                    "novarocks/{ordinary}/state-v1"
                ))
                .map_err(|error| registration_error(&error))?,
            },
            count_type: FunctionValueType::new(DataType::Int64, false),
        })
    }

    fn input<'request>(
        &self,
        request: FunctionBindingRequest<'request>,
    ) -> Result<&'request FunctionValueType, FunctionBindingError> {
        match request.arguments {
            [FunctionArgument::Value { value_type, .. }]
                if request.logical_argument_count == 1
                    && extremum_admission(value_type)
                        == Ok(AggregateMaintenanceAdmission::Supported) =>
            {
                Ok(value_type)
            }
            _ => Err(FunctionBindingError::NoMatchingOverload),
        }
    }

    fn build_row(
        &self,
        source: &FunctionValueType,
    ) -> Result<FunctionValueType, FunctionBindingError> {
        let storage = ValueTypeStorageLifetime::pure();
        let value = source
            .with_nullable(true)
            .map_err(FunctionBindingError::from)?;
        let parts = [
            ("_value", &value),
            ("_multiplicity", &self.count_type),
            ("_non_nulls", &self.count_type),
        ];
        let fields = parts
            .iter()
            .map(|(name, ty)| ValueField::new(*name, ty.value_type().clone(), storage.clone()))
            .collect::<Vec<_>>();
        let physical = parts
            .iter()
            .map(|(name, ty)| Arc::new(Field::new(*name, ty.data_type().clone(), ty.nullable())))
            .collect::<Vec<_>>();
        let value = ValueTypeRef::try_new(
            ValueKind::Struct(fields.into_boxed_slice()),
            false,
            storage.clone(),
        )
        .map_err(|error| FunctionBindingError::InvalidBinding(error.to_string().into()))?;
        let layout =
            ValueLayout::try_from_normalized_arrow(DataType::Struct(physical.into()), storage)
                .map_err(|error| FunctionBindingError::InvalidBinding(error.to_string().into()))?;
        FunctionValueType::try_from_value(value, layout).map_err(FunctionBindingError::from)
    }

    fn matches_row(
        &self,
        source: &FunctionValueType,
        result: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<bool, FunctionBindingError> {
        let (DataType::Struct(physical), ValueKind::Struct(semantic)) =
            (result.data_type(), result.value_type().kind())
        else {
            return Ok(false);
        };
        if result.nullable() || physical.len() != 3 || semantic.len() != 3 {
            return Ok(false);
        }
        for (ordinal, (name, ty, nullable)) in [
            ("_value", source, true),
            ("_multiplicity", &self.count_type, false),
            ("_non_nulls", &self.count_type, false),
        ]
        .into_iter()
        .enumerate()
        {
            let physical = &physical[ordinal];
            let semantic = &semantic[ordinal];
            work.step()?;
            if physical.name() != name
                || semantic.name() != name
                || physical.is_nullable() != nullable
                || semantic.value_type().nullable() != nullable
                || semantic.value_type().kind() != ty.value_type().kind()
                || !arrow_data_types_exact_observed::<FunctionBindingError>(
                    physical.data_type(),
                    ty.data_type(),
                    || work.step().map_err(Into::into),
                )?
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn refine(
        &self,
        input: CallEffectInput<'_>,
        control: &dyn PureCompileControl,
        validate: impl FnOnce() -> Result<(), FunctionBindingError>,
    ) -> Result<CallEffects, FunctionEffectOwnerError<FunctionBindingError>> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(FunctionEffectOwnerError::Control)?;
        let result = (|| {
            work.step().map_err(FunctionEffectOwnerError::Control)?;
            if input.kind != FunctionKind::Aggregate
                || !input.environment.is_empty()
                || (input.proof_scope != CallProofScope::Unconditional
                    && input.proof_scope != input.context.proof_scope())
            {
                return Err(FunctionBindingError::NoMatchingOverload.into());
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
        })();
        work.finish_result(result, FunctionEffectOwnerError::Control)
    }
}

impl FunctionBindingResolver for MvExtremumOwner {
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
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
        let result = (|| {
            work.step()?;
            if overload != &self.implementations[0].overload {
                return Err(FunctionBindingError::UnknownOverload(overload.clone()));
            }
            let source = self.input(request)?;
            work.flush()?;
            let row = self.build_row(source)?;
            let binding = FunctionBindingSelection {
                overload: overload.clone(),
                argument_types: [FunctionArgumentType::Value(source.clone())].into(),
                result_type: FunctionResultType::Scalar(row.clone()),
                aggregate: Some(AggregateBindingSelection {
                    state_argument_contract: AggregateStateArgumentContract::ExactSignature,
                    intermediate_type: row,
                    state_format: self.exchange.clone(),
                }),
            };
            self.validate_selected(&binding, request, control)?;
            Ok(binding)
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
            work.step()?;
            let missing = || FunctionBindingError::NoMatchingOverload;
            let source = self.input(request)?;
            let (
                [FunctionArgumentType::Value(operand)],
                FunctionResultType::Scalar(result),
                Some(state),
            ) = (
                selected.argument_types.as_ref(),
                &selected.result_type,
                &selected.aggregate,
            )
            else {
                return Err(missing());
            };
            if selected.overload != self.implementations[0].overload
                || state.state_format != self.exchange
                || state.state_argument_contract != AggregateStateArgumentContract::ExactSignature
                || !source.exactly_equals_observed::<FunctionBindingError>(operand, || {
                    work.step().map_err(Into::into)
                })?
                || !self.matches_row(source, result, &mut work)?
                || !result.exactly_equals_observed::<FunctionBindingError>(
                    &state.intermediate_type,
                    || work.step().map_err(Into::into),
                )?
                || (request.expected_result_type.is_some()
                    && !result.exactly_equals_observed::<FunctionBindingError>(
                        request
                            .expected_result_type
                            .expect("checked expected result"),
                        || work.step().map_err(Into::into),
                    )?)
            {
                return Err(missing());
            }
            Ok(())
        })();
        work.finish_result(result, FunctionBindingError::Control)
    }
}

impl AggregateSignatureResolver for MvExtremumOwner {
    fn resolve_aggregate(
        &self,
        _: &[DataType],
    ) -> Result<ResolvedAggregateSignature, FunctionResolutionError> {
        Err(FunctionResolutionError::BadSignature(
            "MV extrema state requires the exact typed binding API".into(),
        ))
    }
    fn produces_null(&self) -> bool {
        false
    }
}

impl PureFunctionMetadataOwner for MvExtremumOwner {
    fn binding_resolver_owner(self: Arc<Self>) -> FunctionBindingResolverOwner {
        FunctionBindingResolverOwner::borrowed_mv_extremum(self)
    }
    fn binding_declaration(&self) -> &FunctionBindingDeclaration {
        &self.declaration
    }
    fn implementation_declarations(&self) -> &[PureImplementationDeclaration] {
        &self.implementations
    }
}

impl FunctionEffectOwner for MvExtremumOwner {
    crate::register_checked_effect_refinement!();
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
        self.refine(input, control, || {
            self.validate_selected(input.selected, input.request, control)
        })
    }
    fn validate_and_refine_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &CheckedCallEffectInput<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<CallEffects, CheckedOwnerFailure<FunctionEffectOwnerError<Self::Error>>> {
        self.refine(input, control, || {
            checked.require_binding_author(self, input)
        })
        .map_err(CheckedOwnerFailure::Original)
    }
}

impl PureAggregateImplementation for MvExtremumOwner {
    crate::register_checked_pure_preparation!(aggregate, "mv-extremum-build-v1");
    type Kernel = MvExtremumBuildKernel;

    fn installed_state_format(
        &self,
        overload: &FunctionOverloadId,
    ) -> Option<AggregateStateFormatIdentity> {
        (overload == &self.implementations[0].overload).then(|| self.exchange.clone())
    }
    fn prepare_aggregate(
        &self,
        _: CallEffectInput<'_>,
        _: Arc<AggregateCallContract>,
        _: &dyn PureCompileControl,
    ) -> Result<Arc<Self::Kernel>, KernelFailure> {
        Err(invalid(
            "MV extremum state requires the sealed checked installation",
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
            let binding_error = |error| match error {
                FunctionBindingError::Control(source) => compile_failure(source),
                _ => invalid("MV extremum state has an invalid exact binding"),
            };
            checked
                .require_binding_author(self, input)
                .map_err(binding_error)?;
            if contract.state_format() != &self.exchange
                || contract.distinct()
                || !contract.order_keys().is_empty()
            {
                return Err(invalid(
                    "MV extremum preparation has incompatible qualifiers",
                ));
            }
            let value = self
                .input(input.request)
                .map_err(binding_error)?
                .with_nullable(true)
                .map_err(crate::kernel_control::type_failure)?;
            let domain = AggregateMaintenanceContract::from_frozen(
                checked.catalog(),
                &self.ordinary,
                input.request,
                &value,
                false,
                input.decimal_overflow_policy,
                control,
            )
            .map_err(|error| match error {
                AggregateMaintenancePreparationError::Binding(source) => binding_error(source),
                _ => invalid("MV extremum preparation differs from its exact ordinary aggregate"),
            })?;
            if domain.admission() != AggregateMaintenanceAdmission::Supported {
                return Err(invalid("MV extremum lacks an exact visible representative"));
            }
            Ok(Arc::new(MvExtremumBuildKernel {
                contract,
                domain,
                operation: self.family.operation(),
            }))
        };
        prepare().map_err(CheckedOwnerFailure::Original)
    }
}

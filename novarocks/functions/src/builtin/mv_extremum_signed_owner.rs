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

//! Trusted bindings for integral MIN/MAX signed reductions and repair decisions.
use crate::builtin::mv_extremum_kernel::{
    MvExtremumBuildKernel, SignedExtremumApplyKernel, SignedExtremumDeltaKernel,
};
use crate::builtin::mv_extremum_owner::MvExtremumKernel;
use crate::kernel_control::{compile_failure, invalid};
use crate::*;
use arrow_schema::{DataType, Field};
use novarocks_type_contract::{
    AggregateStateArgumentContract, ArgumentControl, CallEffects, CallProofScope,
    CompileCheckpoints, CompilePhase, FunctionEffectDeclaration, FunctionInstanceState,
    FunctionNullBehavior, ObservableEffects, PureCompileControl, ValueKind,
};
use std::sync::Arc;

#[derive(Clone, Copy)]
enum Lane {
    Value,
    Count,
    Flag,
}

const fn delta_fields(positive: &'static str, negative: &'static str) -> [(&'static str, Lane); 6] {
    [
        ("_inserted", Lane::Count),
        ("_retracted", Lane::Count),
        (positive, Lane::Value),
        ("_positive_count", Lane::Count),
        (negative, Lane::Value),
        ("_negative_count", Lane::Count),
    ]
}

const MIN_DELTA: [(&str, Lane); 6] = delta_fields("_positive_min", "_negative_min");
const MAX_DELTA: [(&str, Lane); 6] = delta_fields("_positive_max", "_negative_max");
const APPLY: &[(&str, Lane)] = &[
    ("_needs_repair", Lane::Flag),
    ("_value", Lane::Value),
    ("_multiplicity", Lane::Count),
    ("_non_nulls", Lane::Count),
];
const APPEND_APPLY: &[(&str, Lane)] = &[
    ("_value", Lane::Value),
    ("_multiplicity", Lane::Count),
    ("_non_nulls", Lane::Count),
];
impl Lane {
    fn ty(self, source: &FunctionValueType) -> &DataType {
        match self {
            Self::Value => source.data_type(),
            Self::Count => &DataType::Int64,
            Self::Flag => &DataType::Boolean,
        }
    }
    fn nullable(self) -> bool {
        matches!(self, Self::Value)
    }
}

fn noun(family: MvExtremumKernel) -> &'static str {
    match family {
        MvExtremumKernel::MinDelta
        | MvExtremumKernel::MinApply
        | MvExtremumKernel::MinAppendApply => "min",
        MvExtremumKernel::MaxDelta
        | MvExtremumKernel::MaxApply
        | MvExtremumKernel::MaxAppendApply => "max",
        _ => unreachable!("complete extremum has its own binding owner"),
    }
}

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    for family in [
        MvExtremumKernel::MinDelta,
        MvExtremumKernel::MaxDelta,
        MvExtremumKernel::MinApply,
        MvExtremumKernel::MaxApply,
        MvExtremumKernel::MinAppendApply,
        MvExtremumKernel::MaxAppendApply,
    ] {
        let owner = Arc::new(SignedExtremumOwner::new(family)?);
        let definition = match family.kind() {
            FunctionKind::Aggregate => FunctionDefinition::try_new_pure_aggregate(
                family.name(),
                FunctionVisibility::Hidden,
                owner,
            ),
            FunctionKind::Scalar => FunctionDefinition::try_new_pure_scalar(
                family.name(),
                FunctionVisibility::Hidden,
                owner,
            ),
            _ => unreachable!(),
        }
        .map_err(registration_error)?;
        builder.register(definition)?;
    }
    Ok(())
}

fn registration_error(error: impl std::fmt::Display) -> FunctionCatalogError {
    FunctionCatalogError::InvalidStableIdentity {
        subject: "builtin signed MV extremum owner",
        value: error.to_string().into(),
    }
}

fn binding_failure(error: FunctionBindingError) -> KernelFailure {
    match error {
        FunctionBindingError::Control(cause) => compile_failure(cause),
        _ => invalid("signed MV extremum differs from its exact checked binding"),
    }
}

fn no_match() -> FunctionBindingError {
    FunctionBindingError::NoMatchingOverload
}

fn physical(ty: &FunctionValueType, data: &DataType, nullable: bool) -> bool {
    ty.value_type().kind() == &ValueKind::Scalar(data.clone())
        && ty.data_type() == data
        && ty.nullable() == nullable
}

pub(crate) struct SignedExtremumOwner {
    family: MvExtremumKernel,
    declaration: FunctionBindingDeclaration,
    implementation: [PureImplementationDeclaration; 1],
    exchange: Option<AggregateStateFormatIdentity>,
    ordinary: PersistentAggregateContract,
}

impl SignedExtremumOwner {
    fn new(family: MvExtremumKernel) -> Result<Self, FunctionCatalogError> {
        let kind = family.kind();
        let aggregate = kind == FunctionKind::Aggregate;
        let name = family.name();
        let noun = noun(family);
        let exchange = aggregate
            .then(|| {
                AggregateStateFormatIdentity::try_new(format!(
                    "novarocks/mv/{noun}-signed-exchange-v1"
                ))
                .map_err(registration_error)
            })
            .transpose()?;
        let effects = if aggregate {
            super::aggregate_extrema_owner::effects()
        } else {
            FunctionEffectDeclaration {
                value_stability: FunctionVolatility::Immutable,
                own_row_error: FunctionIntrinsicRowError::MayRaise,
                failure_behavior: FunctionFailureBehavior::Propagate,
                null_behavior: FunctionNullBehavior::CalledOnNull,
                argument_control: ArgumentControl::Eager,
                instance_state: FunctionInstanceState::None,
                observable_effects: ObservableEffects::NONE,
                environment_dependencies: Box::new([]),
            }
        };
        let overload =
            FunctionOverloadId::try_new(family.overload_id()).map_err(registration_error)?;
        let declaration = FunctionBindingDeclaration::try_new(
            FunctionId::try_new(family.function_id()).map_err(registration_error)?,
            kind,
            [FunctionOverloadDeclaration {
                identity: overload.clone(),
                argument_pattern: if aggregate {
                    "(exact integral value, required BIGINT signed weight)"
                } else {
                    "(nullable old witness/counts/rows, exact signed receipt, required new rows)"
                }
                .into(),
                result_pattern: if aggregate {
                    "bounded signed witness row"
                } else {
                    "checked repair and updated witness row"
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
                        intermediate_pattern: "bounded two-edge signed witness row".into(),
                        state_format,
                    }),
            }],
        )
        .map_err(registration_error)?;
        let namespace = if aggregate {
            "builtin.aggregate"
        } else {
            "builtin.scalar"
        };
        Ok(Self {
            family,
            declaration,
            implementation: [PureImplementationDeclaration {
                overload,
                implementation: PureImplementationId::try_new(format!(
                    "{namespace}/{name}/selected-v1"
                ))?,
                abi: if aggregate {
                    PureKernelAbi::AggregateV1
                } else {
                    PureKernelAbi::ScalarV1
                },
            }],
            exchange,
            ordinary: PersistentAggregateContract {
                function: FunctionId::try_new(format!("builtin.aggregate/{noun}/v1"))
                    .map_err(registration_error)?,
                overload: FunctionOverloadId::try_new(format!(
                    "builtin.aggregate/{noun}/derived-v1"
                ))
                .map_err(registration_error)?,
                state_format: AggregateStateFormatIdentity::try_new(format!(
                    "novarocks/{noun}/state-v1"
                ))
                .map_err(registration_error)?,
            },
        })
    }

    fn delta_shape(&self) -> &'static [(&'static str, Lane)] {
        match self.family {
            MvExtremumKernel::MinDelta
            | MvExtremumKernel::MinApply
            | MvExtremumKernel::MinAppendApply => &MIN_DELTA,
            MvExtremumKernel::MaxDelta
            | MvExtremumKernel::MaxApply
            | MvExtremumKernel::MaxAppendApply => &MAX_DELTA,
            _ => unreachable!("signed owner cannot author a complete call"),
        }
    }

    fn append_only(&self) -> bool {
        matches!(
            self.family,
            MvExtremumKernel::MinAppendApply | MvExtremumKernel::MaxAppendApply
        )
    }

    fn shape(&self) -> &'static [(&'static str, Lane)] {
        if self.exchange.is_some() {
            self.delta_shape()
        } else if self.append_only() {
            APPEND_APPLY
        } else {
            APPLY
        }
    }

    fn matches_row(
        &self,
        row: &FunctionValueType,
        source: &FunctionValueType,
        shape: &[(&str, Lane)],
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<bool, FunctionBindingError> {
        let (DataType::Struct(fields), ValueKind::Struct(semantic)) =
            (row.data_type(), row.value_type().kind())
        else {
            return Ok(false);
        };
        if row.nullable() || fields.len() != shape.len() || semantic.len() != shape.len() {
            return Ok(false);
        }
        for ((field, semantic), (name, lane)) in fields.iter().zip(semantic.iter()).zip(shape) {
            work.step()?;
            let data = lane.ty(source);
            if field.name() != *name
                || semantic.name() != *name
                || field.data_type() != data
                || field.is_nullable() != lane.nullable()
                || semantic.value_type().nullable() != lane.nullable()
                || !matches!(semantic.value_type().kind(), ValueKind::Scalar(ty) if ty == data)
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn input<'a>(
        &self,
        request: FunctionBindingRequest<'a>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<&'a FunctionValueType, FunctionBindingError> {
        if request.logical_argument_count != request.arguments.len() {
            return Err(no_match());
        }
        let [
            FunctionArgument::Value {
                value_type: source, ..
            },
            rest @ ..,
        ] = request.arguments
        else {
            return Err(no_match());
        };
        if !crate::aggregate_maintenance::signed_extremum_integral_input(source) {
            return Err(no_match());
        }
        if self.exchange.is_some() {
            if !matches!(rest, [FunctionArgument::Value { value_type: weight, .. }] if physical(weight, &DataType::Int64, false))
            {
                return Err(no_match());
            }
        } else {
            let [
                FunctionArgument::Value {
                    value_type: count, ..
                },
                FunctionArgument::Value {
                    value_type: total, ..
                },
                FunctionArgument::Value {
                    value_type: rows, ..
                },
                FunctionArgument::Value {
                    value_type: receipt,
                    ..
                },
                FunctionArgument::Value {
                    value_type: new_rows,
                    ..
                },
                group_retractions @ ..,
            ] = rest
            else {
                return Err(no_match());
            };
            let retraction_shape = if self.append_only() {
                matches!(group_retractions,
                    [FunctionArgument::Value { value_type, .. }] if physical(value_type, &DataType::Int64, false))
            } else {
                group_retractions.is_empty()
            };
            if !retraction_shape
                || !source.nullable()
                || [count, total, rows]
                    .into_iter()
                    .any(|ty| !physical(ty, &DataType::Int64, true))
                || !physical(new_rows, &DataType::Int64, false)
                || !self.matches_row(receipt, source, self.delta_shape(), work)?
            {
                return Err(no_match());
            }
        }
        Ok(source)
    }

    fn reconstruct(
        &self,
        input: CallEffectInput<'_>,
        checked: &CheckedCallEffectInput<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<AggregateMaintenanceContract, KernelFailure> {
        checked
            .require_binding_author(self, input)
            .map_err(binding_failure)?;
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(compile_failure)?;
        let source = self
            .input(input.request, &mut work)
            .map_err(binding_failure)?;
        work.finish().map_err(compile_failure)?;
        let result = source
            .with_nullable(true)
            .map_err(crate::kernel_control::type_failure)?;
        AggregateMaintenanceContract::from_frozen(
            checked.catalog(),
            &self.ordinary,
            FunctionBindingRequest {
                arguments: &input.request.arguments[..1],
                logical_argument_count: 1,
                expected_result_type: None,
            },
            &result,
            false,
            input.decimal_overflow_policy,
            control,
        )
        .map_err(|error| match error {
            AggregateMaintenancePreparationError::Binding(error) => binding_failure(error),
            _ => invalid("signed MV extremum recipe differs from the ordinary owner"),
        })
    }

    fn refine(
        &self,
        input: CallEffectInput<'_>,
        checked: impl FnOnce() -> Result<(), FunctionBindingError>,
    ) -> Result<CallEffects, FunctionEffectOwnerError<FunctionBindingError>> {
        if input.kind != self.family.kind()
            || !input.environment.is_empty()
            || (input.proof_scope != CallProofScope::Unconditional
                && input.proof_scope != input.context.proof_scope())
        {
            return Err(no_match().into());
        }
        checked().map_err(|error| match error {
            FunctionBindingError::Control(cause) => FunctionEffectOwnerError::Control(cause),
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
}

impl FunctionBindingResolver for SignedExtremumOwner {
    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        self.select_at_overload_observed(&self.implementation[0].overload, request, control)
    }

    fn select_at_overload_observed(
        &self,
        overload: &FunctionOverloadId,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        if overload != &self.implementation[0].overload {
            return Err(FunctionBindingError::UnknownOverload(overload.clone()));
        }
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
        let result = (|| {
            let source = self.input(request, &mut work)?;
            work.flush()?;
            let fields = self
                .shape()
                .iter()
                .map(|(name, lane)| {
                    Arc::new(Field::new(*name, lane.ty(source).clone(), lane.nullable()))
                })
                .collect::<Vec<_>>();
            let row = FunctionValueType::new(DataType::Struct(fields.into()), false);
            let selection = FunctionBindingSelection {
                overload: overload.clone(),
                argument_types: request
                    .arguments
                    .iter()
                    .map(|argument| match argument {
                        FunctionArgument::Value { value_type, .. } => {
                            FunctionArgumentType::Value(value_type.clone())
                        }
                        _ => unreachable!("checked reconstructed argument shape"),
                    })
                    .collect::<Vec<_>>()
                    .into(),
                result_type: FunctionResultType::Scalar(row.clone()),
                aggregate: self
                    .exchange
                    .clone()
                    .map(|state_format| AggregateBindingSelection {
                        state_argument_contract: AggregateStateArgumentContract::ExactSignature,
                        intermediate_type: row,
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
            let input = self.input(request, &mut work)?;
            if selected.overload != self.implementation[0].overload
                || selected.argument_types.len() != request.arguments.len()
            {
                return Err(no_match());
            }
            let same = |a: &FunctionValueType,
                        b: &FunctionValueType,
                        work: &mut CompileCheckpoints<'_>| {
                a.exactly_equals_observed::<FunctionBindingError>(b, || {
                    work.step().map_err(Into::into)
                })
            };
            for (arg, bound) in request.arguments.iter().zip(&selected.argument_types) {
                let (
                    FunctionArgument::Value {
                        value_type: value, ..
                    },
                    FunctionArgumentType::Value(bound),
                ) = (arg, bound)
                else {
                    return Err(no_match());
                };
                if !same(value, bound, &mut work)? {
                    return Err(no_match());
                }
            }
            let FunctionResultType::Scalar(row) = &selected.result_type else {
                return Err(no_match());
            };
            if !self.matches_row(row, input, self.shape(), &mut work)?
                || request
                    .expected_result_type
                    .is_some_and(|expected| expected != row)
            {
                return Err(no_match());
            }
            match (&self.exchange, &selected.aggregate) {
                (None, None) => Ok(()),
                (Some(format), Some(state))
                    if &state.state_format == format
                        && state.state_argument_contract
                            == AggregateStateArgumentContract::ExactSignature
                        && same(row, &state.intermediate_type, &mut work)? =>
                {
                    Ok(())
                }
                _ => Err(no_match()),
            }
        })();
        work.finish_result(result, FunctionBindingError::Control)
    }
}

impl AggregateSignatureResolver for SignedExtremumOwner {
    fn resolve_aggregate(
        &self,
        _: &[DataType],
    ) -> Result<ResolvedAggregateSignature, FunctionResolutionError> {
        Err(FunctionResolutionError::BadSignature(
            "signed MV extrema require an exact typed binding".into(),
        ))
    }
    fn produces_null(&self) -> bool {
        false
    }
}

impl PureFunctionMetadataOwner for SignedExtremumOwner {
    fn binding_resolver_owner(self: Arc<Self>) -> FunctionBindingResolverOwner {
        FunctionBindingResolverOwner::borrowed_mv_signed_extremum(self)
    }
    fn binding_declaration(&self) -> &FunctionBindingDeclaration {
        &self.declaration
    }
    fn implementation_declarations(&self) -> &[PureImplementationDeclaration] {
        &self.implementation
    }
}

impl FunctionEffectOwner for SignedExtremumOwner {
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

impl PureAggregateImplementation for SignedExtremumOwner {
    crate::register_checked_pure_preparation!(aggregate, "mv-integral-extremum-delta-v1");
    type Kernel = SignedExtremumDeltaKernel;

    fn installed_state_format(
        &self,
        overload: &FunctionOverloadId,
    ) -> Option<AggregateStateFormatIdentity> {
        (overload == &self.implementation[0].overload)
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
            "signed MV extrema require a sealed checked installation",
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
                return Err(invalid("signed MV extremum modifiers or exchange differ"));
            }
            let domain = self.reconstruct(input, checked, control)?;
            Ok(Arc::new(SignedExtremumDeltaKernel {
                witness: MvExtremumBuildKernel {
                    contract,
                    domain,
                    operation: self.family.operation(),
                },
            }))
        };
        prepare().map_err(CheckedOwnerFailure::Original)
    }
}

impl PureScalarImplementation for SignedExtremumOwner {
    crate::register_checked_pure_preparation!(scalar, "mv-integral-extremum-apply-v1");

    fn prepare_scalar(
        &self,
        _: CallEffectInput<'_>,
        _: Arc<ScalarCallContract>,
        _: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure> {
        Err(invalid(
            "signed MV extrema require a sealed checked installation",
        ))
    }

    fn prepare_scalar_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &CheckedCallEffectInput<'_>,
        contract: Arc<ScalarCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, CheckedOwnerFailure<KernelFailure>> {
        let domain = self
            .reconstruct(input, checked, control)
            .map_err(CheckedOwnerFailure::Original)?;
        Ok(Arc::new(SignedExtremumApplyKernel {
            contract,
            domain,
            append_only: self.append_only(),
        }))
    }
}

#[cfg(test)]
#[path = "mv_extremum_signed_tests.rs"]
mod tests;

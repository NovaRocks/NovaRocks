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
//! Sealed native carriers of the selected ordinary Trino approximate count.

use super::approx_distinct_kernel::{ApproxProfile, fixed_distinct_precision};
use super::mv_sketch_kernel::{
    MvSketchBuild, MvSketchFinish, MvSketchRequireBinary, MvSketchTransition,
};
use crate::kernel_control::{compile_failure, invalid};
use crate::*;
use arrow_schema::{DataType, Field};
use novarocks_type_contract::{
    AggregateStateArgumentContract, ArgumentControl, CallEffects, CallProofScope,
    CompileCheckpoints, CompilePhase, DecimalOverflowPolicy, FunctionEffectDeclaration,
    FunctionInstanceState, FunctionNullBehavior, ObservableEffects, PureCompileControl, ValueKind,
    ValueLogicalType,
};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvSketchKernel {
    TrinoBuild,
    TrinoDelta,
    TrinoUnion,
    TrinoAppendApply,
    TrinoSignedApply,
    TrinoRequireBinary,
    TrinoFinish,
}

impl MvSketchKernel {
    pub const fn name(self) -> &'static str {
        match self {
            Self::TrinoBuild => "__mv_trino_hll_build",
            Self::TrinoDelta => "__mv_trino_hll_delta",
            Self::TrinoUnion => "__mv_trino_hll_union",
            Self::TrinoAppendApply => "__mv_trino_hll_append_apply",
            Self::TrinoSignedApply => "__mv_trino_hll_signed_apply",
            Self::TrinoRequireBinary => "__mv_trino_hll_require_binary",
            Self::TrinoFinish => "__mv_trino_hll_finish",
        }
    }

    pub const fn kind(self) -> FunctionKind {
        match self {
            Self::TrinoBuild | Self::TrinoDelta | Self::TrinoUnion => FunctionKind::Aggregate,
            Self::TrinoFinish
            | Self::TrinoAppendApply
            | Self::TrinoSignedApply
            | Self::TrinoRequireBinary => FunctionKind::Scalar,
        }
    }

    pub const fn function_id(self) -> &'static str {
        match self {
            Self::TrinoBuild => "builtin.aggregate/__mv_trino_hll_build/v1",
            Self::TrinoDelta => "builtin.aggregate/__mv_trino_hll_delta/v1",
            Self::TrinoUnion => "builtin.aggregate/__mv_trino_hll_union/v1",
            Self::TrinoAppendApply => "builtin.scalar/__mv_trino_hll_append_apply/v1",
            Self::TrinoSignedApply => "builtin.scalar/__mv_trino_hll_signed_apply/v1",
            Self::TrinoRequireBinary => "builtin.scalar/__mv_trino_hll_require_binary/v1",
            Self::TrinoFinish => "builtin.scalar/__mv_trino_hll_finish/v1",
        }
    }

    pub const fn overload_id(self) -> &'static str {
        match self {
            Self::TrinoBuild => "builtin.aggregate/__mv_trino_hll_build/derived-v2",
            Self::TrinoDelta => "builtin.aggregate/__mv_trino_hll_delta/derived-v2",
            Self::TrinoUnion => "builtin.aggregate/__mv_trino_hll_union/derived-v2",
            Self::TrinoAppendApply => "builtin.scalar/__mv_trino_hll_append_apply/derived-v2",
            Self::TrinoSignedApply => "builtin.scalar/__mv_trino_hll_signed_apply/derived-v2",
            Self::TrinoRequireBinary => "builtin.scalar/__mv_trino_hll_require_binary/derived-v2",
            Self::TrinoFinish => "builtin.scalar/__mv_trino_hll_finish/derived-v2",
        }
    }

    /// The SQL owner must prove exact per-(group,value) cancellation for this
    /// input equivalence before sending signed weights. The first signed
    /// route has an exact integral representation at all four widths.
    pub fn supports_trino_delta_input(value: &FunctionValueType) -> bool {
        value.logical_type() == ValueLogicalType::Physical
            && matches!(
                value.value_type().kind(),
                ValueKind::Scalar(
                    DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
                )
            )
            && matches!(
                value.data_type(),
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            )
    }

    fn ordinary_arguments<'a>(
        self,
        request: FunctionBindingRequest<'a>,
    ) -> Result<&'a [FunctionArgument], FunctionBindingError> {
        if request.arguments.len() != request.logical_argument_count {
            return Err(no_match());
        }
        if self == Self::TrinoBuild {
            return Ok(request.arguments);
        }
        if self == Self::TrinoDelta {
            let [
                ordinary @ ..,
                FunctionArgument::Value {
                    value_type: weight, ..
                },
            ] = request.arguments
            else {
                return Err(no_match());
            };
            if weight.data_type() != &DataType::Int64
                || weight.logical_type() != ValueLogicalType::Physical
                || weight.nullable()
                || !matches!(ordinary.first(), Some(FunctionArgument::Value { value_type, .. })
                    if Self::supports_trino_delta_input(value_type))
            {
                return Err(no_match());
            }
            return Ok(ordinary);
        }
        if matches!(self, Self::TrinoAppendApply | Self::TrinoSignedApply) {
            let args = request.arguments;
            let ordinary_start = if self == Self::TrinoSignedApply { 5 } else { 4 };
            if !(ordinary_start + 1..=ordinary_start + 2).contains(&args.len()) {
                return Err(no_match());
            }
            let value = |index| match &args[index] {
                FunctionArgument::Value { value_type, .. } => Ok(value_type),
                _ => Err(no_match()),
            };
            if !physical(value(0)?, &DataType::BinaryView, true)
                || value(1)? != &signed_delta_type()
                || !physical(value(2)?, &DataType::Int64, true)
                || !physical(value(3)?, &DataType::Int64, false)
                || (ordinary_start == 5 && !physical(value(4)?, &DataType::Int64, false))
                || !physical(value(ordinary_start)?, &DataType::Int64, true)
            {
                return Err(no_match());
            }
            return Ok(&args[ordinary_start..]);
        }
        if self == Self::TrinoRequireBinary {
            let [
                FunctionArgument::Value {
                    value_type: chosen, ..
                },
                FunctionArgument::Value {
                    value_type: witness,
                    ..
                },
                ..,
            ] = request.arguments
            else {
                return Err(no_match());
            };
            if !physical(chosen, &DataType::BinaryView, true)
                || !physical(witness, &DataType::Int64, true)
            {
                return Err(no_match());
            }
            return Ok(&request.arguments[1..]);
        }
        let [FunctionArgument::Value { value_type, .. }, witness, ..] = request.arguments else {
            return Err(no_match());
        };
        if !required_sketch(value_type)
            || !matches!(witness, FunctionArgument::Value { value_type, .. } if value_type.nullable())
        {
            return Err(no_match());
        }
        Ok(&request.arguments[1..])
    }

    /// Recover the optional accuracy from the exact ordered hidden call.
    /// The SQL author compares this value to its rebound definition, including
    /// the original bits when distinct literals select the same precision.
    pub fn selected_accuracy<'a>(
        self,
        request: FunctionBindingRequest<'a>,
    ) -> Result<Option<&'a FunctionArgument>, FunctionBindingError> {
        Ok(self.ordinary_arguments(request)?.get(1))
    }

    /// Plan-time authoring checks the original persisted invocation before
    /// freezing the separate native program call. The native checked owner
    /// independently reconstructs the same ordinary overload from its inputs.
    pub fn bind(
        self,
        catalog: &EngineFunctionCatalog,
        original: &AggregateMaintenanceContract,
        request: FunctionBindingRequest<'_>,
        overflow: DecimalOverflowPolicy,
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        let derived = ordinary_maintenance(
            catalog,
            self.ordinary_arguments(request)?,
            overflow,
            control,
        )
        .map_err(|error| match error {
            KernelFailure::CompileControl(error) => FunctionBindingError::Control(error),
            _ => FunctionBindingError::InvalidBinding(error.to_string().into()),
        })?;
        let (Some(original_value), Some(actual_value)) = (original.input(), derived.input()) else {
            return Err(no_match());
        };
        let matched_input = if matches!(self, Self::TrinoBuild | Self::TrinoDelta) {
            original_value.exactly_equals_observed::<FunctionBindingError>(actual_value, || {
                control
                    .checkpoint(CompilePhase::FunctionSpecialization, 1)
                    .map_err(Into::into)
            })?
        } else {
            // Source root nullability has no effect on the hash recipe. The
            // author passes a typed NULL witness on already-built state reads.
            original_value
                .same_physical_binding_ignoring_root_nullability_observed::<FunctionBindingError>(
                    actual_value,
                    || {
                        control
                            .checkpoint(CompilePhase::FunctionSpecialization, 1)
                            .map_err(Into::into)
                    },
                )?
        };
        if !matched_input
            || original.ordinary() != derived.ordinary()
            || original.format() != derived.format()
            || original.result() != derived.result()
            || original.components() != derived.components()
        {
            return Err(FunctionBindingError::InvalidBinding(
                "MV sketch caller differs from its exact original persistent binding".into(),
            ));
        }
        catalog.resolve_bound_trusted_at_overload(
            &FunctionId::try_new(self.function_id()).expect("static MV sketch identity"),
            self.kind(),
            &FunctionOverloadId::try_new(self.overload_id()).expect("static MV sketch overload"),
            request,
            control,
        )
    }
}

fn physical(value: &FunctionValueType, data_type: &DataType, nullable: bool) -> bool {
    value.data_type() == data_type
        && value.logical_type() == ValueLogicalType::Physical
        && value.nullable() == nullable
}

fn required_sketch(value: &FunctionValueType) -> bool {
    physical(value, &DataType::BinaryView, false)
}

fn signed_delta_type() -> FunctionValueType {
    FunctionValueType::new(
        DataType::Struct(
            [
                Arc::new(Field::new("_sketch", DataType::BinaryView, false)),
                Arc::new(Field::new("_needs_repair", DataType::Boolean, false)),
            ]
            .into(),
        ),
        false,
    )
}

fn no_match() -> FunctionBindingError {
    FunctionBindingError::NoMatchingOverload
}

fn binding_failure(error: FunctionBindingError) -> KernelFailure {
    match error {
        FunctionBindingError::Control(error) => compile_failure(error),
        _ => invalid("MV sketch does not bind the exact installed aggregate"),
    }
}

fn ordinary_maintenance(
    catalog: &EngineFunctionCatalog,
    arguments: &[FunctionArgument],
    overflow: DecimalOverflowPolicy,
    control: &dyn PureCompileControl,
) -> Result<AggregateMaintenanceContract, KernelFailure> {
    let function = FunctionId::try_new("builtin.aggregate/approx_distinct/v1")
        .expect("static ordinary Trino identity");
    let request = FunctionBindingRequest {
        arguments,
        logical_argument_count: arguments.len(),
        expected_result_type: None,
    };
    let binding = catalog
        .resolve_bound_trusted_by_id(&function, FunctionKind::Aggregate, request, control)
        .map_err(binding_failure)?;
    catalog
        .validate_bound(&binding, request, control)
        .map_err(binding_failure)?;
    let installed = catalog
        .pure_overload_declaration_observed(
            &function,
            FunctionKind::Aggregate,
            &binding.selected.overload,
            control,
        )
        .map_err(|error| match error {
            FunctionSpecializationFailure::Control(cause) => compile_failure(cause),
            FunctionSpecializationFailure::Binding(cause) => binding_failure(cause),
            _ => invalid("ordinary approx_distinct overload has no installed pure kernel"),
        })?;
    installed
        .admit_selected_lifecycle_observed(
            &binding.selected,
            arguments.len(),
            PureCallLifecycle::Aggregate,
            control,
        )
        .map_err(binding_failure)?;
    if installed.implementation().abi != PureKernelAbi::AggregateV1 {
        return Err(invalid(
            "ordinary approx_distinct has a foreign installed ABI",
        ));
    }
    let maintenance =
        AggregateMaintenanceContract::for_binding(&binding, false, overflow, arguments.get(1))
            .map_err(|_| {
                invalid("ordinary approx_distinct has no exact selected sketch contract")
            })?;
    if maintenance.admission() != AggregateMaintenanceAdmission::Supported
        || (maintenance.result().data_type() != &DataType::Int64
            || maintenance.result().nullable()
            || maintenance.result().logical_type() != ValueLogicalType::Physical)
    {
        return Err(invalid(
            "ordinary approx_distinct cannot finish the persistent sketch",
        ));
    }
    Ok(maintenance)
}

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    for variant in [
        MvSketchKernel::TrinoBuild,
        MvSketchKernel::TrinoDelta,
        MvSketchKernel::TrinoUnion,
        MvSketchKernel::TrinoAppendApply,
        MvSketchKernel::TrinoSignedApply,
        MvSketchKernel::TrinoRequireBinary,
        MvSketchKernel::TrinoFinish,
    ] {
        let owner = Arc::new(MvSketchOwner::new(variant)?);
        let definition = match variant.kind() {
            FunctionKind::Aggregate => FunctionDefinition::try_new_pure_aggregate(
                variant.name(),
                FunctionVisibility::Hidden,
                owner,
            ),
            FunctionKind::Scalar => FunctionDefinition::try_new_pure_scalar(
                variant.name(),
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
        let effects = if aggregate {
            super::aggregate_count_owner::effects()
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
        let namespace = if aggregate {
            "builtin.aggregate"
        } else {
            "builtin.scalar"
        };
        let name = variant.name();
        let exchange = aggregate
            .then(|| {
                AggregateStateFormatIdentity::try_new(format!("novarocks/mv/{name}/exchange-v2"))
                    .map_err(registration_error)
            })
            .transpose()?;
        let overload =
            FunctionOverloadId::try_new(variant.overload_id()).map_err(registration_error)?;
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
                    MvSketchKernel::TrinoAppendApply => {
                        "(nullable prior VARBINARY sketch, signed sketch ROW, nullable prior rows, required retracted rows, BIGINT witness[, fixed DOUBLE accuracy])"
                    }
                    MvSketchKernel::TrinoSignedApply => {
                        "(nullable prior VARBINARY sketch, signed sketch ROW, nullable prior rows, required retracted rows, required checked next rows, BIGINT witness[, fixed DOUBLE accuracy])"
                    }
                    MvSketchKernel::TrinoRequireBinary => "(nullable chosen sketch, BIGINT witness[, fixed DOUBLE accuracy])",
                    _ => "(required VARBINARY sketch, type witness[, fixed DOUBLE accuracy])",
                }
                .into(),
                result_pattern: match variant {
                    MvSketchKernel::TrinoDelta | MvSketchKernel::TrinoSignedApply => {
                        "row(_sketch VARBINARY required, _needs_repair BOOLEAN required)"
                    }
                    MvSketchKernel::TrinoFinish => "required BIGINT",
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
        .map_err(registration_error)?;
        Ok(Self {
            variant,
            declaration,
            implementations: [PureImplementationDeclaration {
                overload,
                implementation: PureImplementationId::try_new(format!(
                    "{namespace}/{name}/selected-v2"
                ))?,
                abi: if aggregate {
                    PureKernelAbi::AggregateV1
                } else {
                    PureKernelAbi::ScalarV1
                },
            }],
            exchange,
            result: match variant {
                MvSketchKernel::TrinoDelta | MvSketchKernel::TrinoSignedApply => {
                    signed_delta_type()
                }
                MvSketchKernel::TrinoFinish => FunctionValueType::new(DataType::Int64, false),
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
        ordinary_maintenance(
            checked.catalog(),
            self.variant
                .ordinary_arguments(input.request)
                .map_err(binding_failure)?,
            input.decimal_overflow_policy,
            control,
        )?
        .sketch_program(control)
    }
}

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
        FunctionBindingResolverOwner::borrowed_mv_sketch(self)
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

impl PureScalarImplementation for MvSketchOwner {
    crate::register_checked_pure_preparation!(scalar, "mv-trino-sketch-finish-v2");

    fn prepare_scalar(
        &self,
        _: CallEffectInput<'_>,
        _: Arc<ScalarCallContract>,
        _: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure> {
        Err(invalid(
            "MV sketch finalizer requires the sealed checked installation",
        ))
    }

    fn prepare_scalar_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &CheckedCallEffectInput<'_>,
        contract: Arc<ScalarCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, CheckedOwnerFailure<KernelFailure>> {
        let program = self
            .program(input, checked, control)
            .map_err(CheckedOwnerFailure::Original)?;
        let accuracy = self
            .accuracy_bits(input.request)
            .map_err(CheckedOwnerFailure::Original)?;
        if matches!(
            self.variant,
            MvSketchKernel::TrinoAppendApply | MvSketchKernel::TrinoSignedApply
        ) {
            return Ok(Arc::new(MvSketchTransition {
                contract,
                program,
                signed: self.variant == MvSketchKernel::TrinoSignedApply,
                accuracy,
            }));
        }
        if self.variant == MvSketchKernel::TrinoRequireBinary {
            return Ok(Arc::new(MvSketchRequireBinary {
                contract,
                program,
                accuracy,
            }));
        }
        Ok(Arc::new(MvSketchFinish {
            contract,
            program,
            accuracy,
        }))
    }
}

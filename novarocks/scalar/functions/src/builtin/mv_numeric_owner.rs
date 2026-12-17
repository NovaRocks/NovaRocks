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

//! Exact, hidden builders for reversible aggregate state. Their new exchange
//! state carries the original group cardinality for merge validation.

use super::mv_numeric_kernel::MvNumericBuildKernel;
use crate::kernel_control::{compile_failure, invalid};
use crate::*;
use arrow_schema::{DataType, Field};
use novarocks_scalar_types::{
    AggregateStateArgumentContract, CallEffects, CallProofScope, CompileCheckpoints, CompilePhase,
    FunctionEffectDeclaration, PureCompileControl,
};
use std::{fmt::Display, sync::Arc};

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    for family in [
        MvNumericKernel::CountState,
        MvNumericKernel::SumState,
        MvNumericKernel::SumDelta,
        MvNumericKernel::AvgDecimalState,
        MvNumericKernel::AvgDecimalDelta,
        MvNumericKernel::BoolAndState,
        MvNumericKernel::BoolOrState,
    ] {
        let owner = Arc::new(MvNumericOwner::new(family)?);
        let definition = FunctionDefinition::try_new_pure_aggregate(
            family.name(),
            FunctionVisibility::Hidden,
            owner,
        )
        .map_err(|error| registration_error(&error))?;
        builder.register(definition)?;
    }
    Ok(())
}
fn registration_error(error: &dyn Display) -> FunctionCatalogError {
    FunctionCatalogError::InvalidStableIdentity {
        subject: "builtin MV numeric owner",
        value: error.to_string().into(),
    }
}

struct Shape {
    result: FunctionValueType,
    intermediate: FunctionValueType,
}

impl Shape {
    fn boolean() -> Self {
        let count = |name| Arc::new(Field::new(name, DataType::Int64, false));
        let lanes = [count("_true_count"), count("_false_count")];
        Self {
            result: FunctionValueType::new(DataType::Struct(lanes.clone().into()), false),
            intermediate: FunctionValueType::new(
                DataType::Struct([lanes[0].clone(), lanes[1].clone(), count("_rows")].into()),
                false,
            ),
        }
    }

    fn new(sum_width: Option<i32>, signed: bool) -> Self {
        let count = |name| Arc::new(Field::new(name, DataType::Int64, false));
        let mut lanes = match sum_width {
            None => vec![count("_count")],
            Some(width) => {
                let sum = Arc::new(Field::new("_sum", DataType::FixedSizeBinary(width), false));
                if signed {
                    vec![sum, count("_insertions"), count("_retractions")]
                } else {
                    vec![sum, count("_non_nulls")]
                }
            }
        };
        let result = FunctionValueType::new(DataType::Struct(lanes.clone().into()), false);
        let intermediate = if signed {
            result.clone()
        } else {
            lanes.push(count("_rows"));
            FunctionValueType::new(DataType::Struct(lanes.into()), false)
        };
        Self {
            result,
            intermediate,
        }
    }
}

pub(crate) struct MvNumericOwner {
    family: MvNumericKernel,
    declaration: FunctionBindingDeclaration,
    implementations: [PureImplementationDeclaration; 1],
    exchange_format: Option<AggregateStateFormatIdentity>,
    narrow: Shape,
    wide: Option<Shape>,
    ordinary_count_result: FunctionValueType,
}

impl MvNumericOwner {
    fn new(family: MvNumericKernel) -> Result<Self, FunctionCatalogError> {
        let scope = FunctionKind::Aggregate;
        let effects = super::aggregate_count_owner::effects();
        let function =
            FunctionId::try_new(family.function_id()).map_err(|e| registration_error(&e))?;
        let overload = FunctionOverloadId::try_new(family.aggregate_overload_id())
            .map_err(|e| registration_error(&e))?;
        let exchange_format = family
            .exchange_format()
            .map(AggregateStateFormatIdentity::try_new)
            .transpose()
            .map_err(|e| registration_error(&e))?;
        let (args, result) = match family {
            MvNumericKernel::CountState => ("()->row | (any)->row", "row(_count i64)"),
            MvNumericKernel::SumState => (
                "(integral|decimal)->row",
                "row(_sum fixed-binary, _non_nulls i64)",
            ),
            MvNumericKernel::SumDelta => (
                "(integral|decimal, bigint)",
                "row(_sum, _insertions, _retractions)",
            ),
            MvNumericKernel::AvgDecimalState => (
                "(exact decimal AVG input)->row",
                "row(_sum fixed-binary(32), _non_nulls i64)",
            ),
            MvNumericKernel::AvgDecimalDelta => (
                "(exact decimal AVG input,bigint)->row",
                "row(_sum fixed-binary(32), _insertions i64, _retractions i64)",
            ),
            MvNumericKernel::BoolAndState | MvNumericKernel::BoolOrState => {
                ("(boolean)->row", "row(_true_count i64, _false_count i64)")
            }
            _ => unreachable!("only MV builders own exchange state"),
        };
        let declaration = FunctionBindingDeclaration::try_new(
            function,
            scope,
            [FunctionOverloadDeclaration {
                identity: overload.clone(),
                argument_pattern: args.into(),
                result_pattern: result.into(),
                semantics: FunctionSemantics {
                    volatility: effects.value_stability,
                    argument_evaluation: FunctionArgumentEvaluation::Eager,
                    failure_behavior: effects.failure_behavior,
                    intrinsic_row_error: effects.own_row_error,
                },
                effects: Some(effects),
                aggregate: exchange_format.clone().map(|state_format| {
                    AggregateBindingDeclaration {
                        state_argument_contract: AggregateStateArgumentContract::ExactSignature,
                        intermediate_pattern: "typed durable lanes and original group cardinality"
                            .into(),
                        state_format,
                    }
                }),
            }],
        )
        .and_then(|declaration| {
            declaration.with_aggregate_facts(
                [(
                    overload.clone(),
                    AggregateOverloadFacts {
                        semantics: None,
                        dependencies: vec![crate::authoring::FunctionDependency {
                            function: family
                                .ordinary_function()
                                .expect("numeric aggregate has an ordinary target"),
                            kind: FunctionKind::Aggregate,
                            overload: None,
                            arguments: match family {
                                MvNumericKernel::SumDelta | MvNumericKernel::AvgDecimalDelta => {
                                    |request| {
                                        request.arguments.get(..1).ok_or_else(|| {
                                            invalid("MV numeric delta lacks its value")
                                        })
                                    }
                                }
                                _ => |request| Ok(request.arguments),
                            },
                        }],
                    },
                )],
                None,
            )
        })
        .map_err(|e| registration_error(&e))?;
        let implementation = PureImplementationId::try_new(format!(
            "builtin.aggregate/{}/selected-v1",
            family.name(),
        ))?;
        Ok(Self {
            family,
            declaration,
            implementations: [PureImplementationDeclaration {
                overload,
                implementation,
                abi: PureKernelAbi::AggregateV1,
            }],
            exchange_format,
            narrow: match family {
                MvNumericKernel::BoolAndState | MvNumericKernel::BoolOrState => Shape::boolean(),
                MvNumericKernel::AvgDecimalState => Shape::new(Some(32), false),
                MvNumericKernel::AvgDecimalDelta => Shape::new(Some(32), true),
                _ => Shape::new(
                    (family != MvNumericKernel::CountState).then_some(16),
                    family == MvNumericKernel::SumDelta,
                ),
            },
            wide: matches!(
                family,
                MvNumericKernel::SumState | MvNumericKernel::SumDelta
            )
            .then(|| Shape::new(Some(32), family == MvNumericKernel::SumDelta)),
            ordinary_count_result: FunctionValueType::new(DataType::Int64, false),
        })
    }

    fn request_shape<'a>(
        &self,
        request: FunctionBindingRequest<'a>,
    ) -> Result<RequestShape<'a, '_>, FunctionBindingError> {
        if request.logical_argument_count != request.arguments.len() {
            return Err(FunctionBindingError::NoMatchingOverload);
        }
        let missing = || FunctionBindingError::NoMatchingOverload;
        let raw = |ordinal| match request.arguments.get(ordinal) {
            Some(FunctionArgument::Value { value_type, .. }) => Ok(value_type),
            _ => Err(missing()),
        };
        match (self.family, request.arguments.len()) {
            (MvNumericKernel::CountState, 0) => Ok(RequestShape::Build {
                layout: &self.narrow,
                input: None,
            }),
            (MvNumericKernel::CountState, 1) => Ok(RequestShape::Build {
                layout: &self.narrow,
                input: Some(raw(0)?),
            }),
            (MvNumericKernel::SumState, 1) | (MvNumericKernel::SumDelta, 2) => {
                if self.family == MvNumericKernel::SumDelta
                    && !required_physical(raw(1)?, &DataType::Int64)
                {
                    return Err(missing());
                }
                let input = raw(0)?;
                let sum = MaintenanceSumInput::for_type(input).ok_or_else(missing)?;
                Ok(RequestShape::Build {
                    layout: self.sum_layout(sum),
                    input: Some(input),
                })
            }
            (MvNumericKernel::AvgDecimalState, 1) | (MvNumericKernel::AvgDecimalDelta, 2) => {
                if self.family == MvNumericKernel::AvgDecimalDelta
                    && !required_physical(raw(1)?, &DataType::Int64)
                {
                    return Err(missing());
                }
                let input = raw(0)?;
                MaintenanceSumInput::average(
                    input,
                    self.family == MvNumericKernel::AvgDecimalState,
                )
                .ok_or_else(missing)?;
                Ok(RequestShape::Build {
                    layout: &self.narrow,
                    input: Some(input),
                })
            }
            (MvNumericKernel::BoolAndState | MvNumericKernel::BoolOrState, 1) => {
                let value = raw(0)?;
                if !physical(value, &DataType::Boolean, value.nullable()) {
                    return Err(missing());
                }
                Ok(RequestShape::Build {
                    layout: &self.narrow,
                    input: Some(value),
                })
            }
            _ => Err(missing()),
        }
    }

    fn sum_layout(&self, domain: MaintenanceSumInput) -> &Shape {
        if domain.width() == 16 {
            &self.narrow
        } else {
            self.wide.as_ref().expect("SUM owns wide lanes")
        }
    }

    fn refine(
        &self,
        input: CallEffectInput<'_>,
        control: &dyn PureCompileControl,
        check: impl FnOnce() -> Result<(), FunctionBindingError>,
    ) -> Result<CallEffects, FunctionEffectOwnerError<FunctionBindingError>> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(FunctionEffectOwnerError::Control)?;
        let result = (|| {
            if input.kind != self.family.kind()
                || !input.environment.is_empty()
                || (input.proof_scope != CallProofScope::Unconditional
                    && input.proof_scope != input.context.proof_scope())
            {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            }
            work.step().map_err(FunctionEffectOwnerError::Control)?;
            check().map_err(|error| match error {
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

    fn maintenance(
        &self,
        input: CallEffectInput<'_>,
        checked: &CheckedCallEffectInput<'_>,
    ) -> Result<AggregateMaintenanceContract, KernelFailure> {
        let shape = self.request_shape(input.request).map_err(binding_kernel)?;
        let (arguments, result) = match shape {
            RequestShape::Build {
                input: Some(value), ..
            } if matches!(
                self.family,
                MvNumericKernel::SumState | MvNumericKernel::SumDelta
            ) =>
            {
                (
                    &input.request.arguments[..1],
                    MaintenanceSumInput::result_type(
                        MaintenanceSumInput::for_type(value).expect("checked sum input"),
                    )?,
                )
            }
            RequestShape::Build {
                input: Some(value), ..
            } if matches!(
                self.family,
                MvNumericKernel::AvgDecimalState | MvNumericKernel::AvgDecimalDelta
            ) =>
            {
                (
                    &input.request.arguments[..1],
                    MaintenanceSumInput::result_type(
                        MaintenanceSumInput::average(
                            value,
                            self.family == MvNumericKernel::AvgDecimalState,
                        )
                        .expect("checked decimal AVG input"),
                    )?,
                )
            }
            RequestShape::Build { .. }
                if matches!(
                    self.family,
                    MvNumericKernel::BoolAndState | MvNumericKernel::BoolOrState
                ) =>
            {
                (
                    input.request.arguments,
                    FunctionValueType::new(DataType::Boolean, true),
                )
            }
            RequestShape::Build { .. } => {
                (input.request.arguments, self.ordinary_count_result.clone())
            }
        };
        let maintenance = AggregateMaintenanceContract::from_dependency(
            checked.aggregate_dependencies()?.get(0)?,
            arguments,
            &result,
            input.decimal_overflow_policy,
        )
        .map_err(|error| match error {
            AggregateMaintenancePreparationError::Binding(source) => binding_kernel(source),
            _ => invalid("MV numeric recipe differs from the exact ordinary aggregate"),
        })?;
        let complete_count_proof = matches!(self.family, MvNumericKernel::AvgDecimalState)
            && maintenance.supports_complete_decimal_average_count_proof();
        if maintenance.admission() != AggregateMaintenanceAdmission::Supported
            && !complete_count_proof
        {
            return Err(invalid(
                "MV numeric recipe lacks original aggregate reproducibility",
            ));
        }
        Ok(maintenance)
    }
}

enum RequestShape<'request, 'owner> {
    Build {
        layout: &'owner Shape,
        input: Option<&'request FunctionValueType>,
    },
}

fn required_physical(typed: &FunctionValueType, data: &DataType) -> bool {
    physical(typed, data, false)
}

fn physical(typed: &FunctionValueType, data: &DataType, nullable: bool) -> bool {
    typed.data_type() == data
        && typed.logical_type() == ValueLogicalType::Physical
        && typed.value_type().temporal().is_none()
        && typed.nullable() == nullable
}

fn binding_kernel(error: FunctionBindingError) -> KernelFailure {
    match error {
        FunctionBindingError::Control(source) => compile_failure(source),
        _ => invalid("MV numeric recipe has an invalid selected binding"),
    }
}

impl crate::BorrowedBindingResolver for MvNumericOwner {}

impl FunctionBindingResolver for MvNumericOwner {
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
            let shape = self.request_shape(request)?;
            let (result, aggregate) = match shape {
                RequestShape::Build { layout, .. } => (
                    layout.result.clone(),
                    Some(AggregateBindingSelection {
                        state_argument_contract: AggregateStateArgumentContract::ExactSignature,
                        intermediate_type: layout.intermediate.clone(),
                        state_format: self
                            .exchange_format
                            .clone()
                            .expect("MV builder exchange format"),
                    }),
                ),
            };
            work.flush()?;
            let argument_types = request
                .arguments
                .iter()
                .map(|argument| match argument {
                    FunctionArgument::Value { value_type, .. } => {
                        FunctionArgumentType::Value(value_type.clone())
                    }
                    _ => unreachable!("checked MV numeric arguments are scalar values"),
                })
                .collect::<Vec<_>>()
                .into();
            let selected = FunctionBindingSelection {
                overload: overload.clone(),
                argument_types,
                result_type: FunctionResultType::Scalar(result),
                aggregate,
            };
            self.validate_selected(&selected, request, control)?;
            Ok(selected)
        })();
        work.finish_result(result, FunctionBindingError::Control)
    }

    // Checked binding uses the same borrowed original shape. The two builder
    // layouts are owned at installation; final numeric result checks create
    // no expected type descriptors at either caller's creation frontier.
    fn validate_selected(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
        let result = (|| {
            let missing = || FunctionBindingError::NoMatchingOverload;
            let shape = self.request_shape(request)?;
            work.step()?;
            if selected.overload != self.implementations[0].overload
                || selected.argument_types.len() != request.arguments.len()
            {
                return Err(missing());
            }
            for (original, bound) in request.arguments.iter().zip(&selected.argument_types) {
                let (
                    FunctionArgument::Value {
                        value_type: original,
                        ..
                    },
                    FunctionArgumentType::Value(bound),
                ) = (original, bound)
                else {
                    return Err(missing());
                };
                if !original.exactly_equals_observed::<FunctionBindingError>(bound, || {
                    work.step().map_err(Into::into)
                })? {
                    return Err(missing());
                }
            }
            let FunctionResultType::Scalar(result) = &selected.result_type else {
                return Err(missing());
            };
            if let Some(expected) = request.expected_result_type
                && !result.exactly_equals_observed::<FunctionBindingError>(expected, || {
                    work.step().map_err(Into::into)
                })?
            {
                return Err(missing());
            }
            let valid = match (shape, &selected.aggregate) {
                (RequestShape::Build { layout, .. }, Some(state)) => {
                    self.exchange_format.as_ref() == Some(&state.state_format)
                        && state.state_argument_contract
                            == AggregateStateArgumentContract::ExactSignature
                        && result.exactly_equals_observed::<FunctionBindingError>(
                            &layout.result,
                            || work.step().map_err(Into::into),
                        )?
                        && state
                            .intermediate_type
                            .exactly_equals_observed::<FunctionBindingError>(
                                &layout.intermediate,
                                || work.step().map_err(Into::into),
                            )?
                }
                _ => false,
            };
            work.step()?;
            if valid { Ok(()) } else { Err(missing()) }
        })();
        work.finish_result(result, FunctionBindingError::Control)
    }
}

impl AggregateSignatureResolver for MvNumericOwner {
    fn resolve_aggregate(
        &self,
        _argument_types: &[DataType],
    ) -> Result<ResolvedAggregateSignature, FunctionResolutionError> {
        // The plan protocol binds these calls by exact typed identity. This
        // retained catalogue compatibility port cannot supply those facts.
        Err(FunctionResolutionError::BadSignature(
            "MV state builders require the exact typed binding API".into(),
        ))
    }

    fn produces_null(&self) -> bool {
        false
    }
}

impl PureFunctionMetadataOwner for MvNumericOwner {
    fn binding_resolver_owner(self: Arc<Self>) -> FunctionBindingResolverOwner {
        FunctionBindingResolverOwner::borrowed(self)
    }
    fn binding_declaration(&self) -> &FunctionBindingDeclaration {
        &self.declaration
    }
    fn implementation_declarations(&self) -> &[PureImplementationDeclaration] {
        &self.implementations
    }
}

impl FunctionEffectOwner for MvNumericOwner {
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

impl PureAggregateImplementation for MvNumericOwner {
    crate::register_checked_pure_preparation!(aggregate, "mv-numeric-build-v1");
    type Kernel = MvNumericBuildKernel;

    fn installed_state_format(
        &self,
        overload: &FunctionOverloadId,
    ) -> Option<AggregateStateFormatIdentity> {
        (overload == &self.implementations[0].overload)
            .then_some(self.exchange_format.clone())
            .flatten()
    }
    fn prepare_aggregate(
        &self,
        _input: CallEffectInput<'_>,
        _contract: Arc<AggregateCallContract>,
        _control: &dyn PureCompileControl,
    ) -> Result<Arc<Self::Kernel>, KernelFailure> {
        Err(invalid(
            "MV numeric aggregate requires the sealed checked installation",
        ))
    }
    fn prepare_aggregate_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &CheckedCallEffectInput<'_>,
        contract: Arc<AggregateCallContract>,
        _control: &dyn PureCompileControl,
    ) -> Result<Arc<Self::Kernel>, CheckedOwnerFailure<KernelFailure>> {
        let prepare = || {
            checked
                .require_binding_author(self, input)
                .map_err(binding_kernel)?;
            if contract.distinct()
                || !contract.order_keys().is_empty()
                || self.exchange_format.as_ref() != Some(contract.state_format())
            {
                return Err(invalid(
                    "MV numeric aggregate preparation has incompatible modifiers or exchange state",
                ));
            }
            let maintenance = self.maintenance(input, checked)?;
            Ok(Arc::new(MvNumericBuildKernel {
                contract,
                maintenance,
                signed: matches!(
                    self.family,
                    MvNumericKernel::SumDelta | MvNumericKernel::AvgDecimalDelta
                ),
            }))
        };
        prepare().map_err(CheckedOwnerFailure::Original)
    }
}

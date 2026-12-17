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

//! Stable maintenance call identities. Aggregate exchange keys are fixed.
//! Scalar keys come from the original signature selected in this catalogue.
use crate::builtin::aggregate_extrema::ExtremaOperation;
use crate::kernel_control::{compile_failure, invalid};
use crate::*;
use arrow_schema::{DataType, Field};
use novarocks_scalar_types::{
    CompilePhase, DecimalOverflowPolicy, PureCompileControl, ValueKind, ValueLogicalType,
};

/// Immutable identities used by plans. All corresponding definitions
/// use the standard checked installation and have hidden SQL visibility.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvNumericKernel {
    CountState,
    SumState,
    SumFinalize,
    SumDelta,
    SumApply,
    GroupCountApply,
    CountApply,
    DistinctRepairReceipt,
    RepairRowsReceipt,
    AvgDecimalState,
    AvgDecimalFinalize,
    AvgDecimalDelta,
    AvgDecimalApply,
    AvgBigintProve,
    AvgBigintPrevious,
    BoolAndState,
    BoolOrState,
    BoolAndFinalize,
    BoolOrFinalize,
    BoolApply,
}

impl MvNumericKernel {
    pub const fn function_id(self) -> &'static str {
        match self {
            Self::CountState => "builtin.aggregate/__mv_count_state/v1",
            Self::SumState => "builtin.aggregate/__mv_sum_state/v1",
            Self::SumFinalize => "builtin.scalar/__mv_sum_finish/v1",
            Self::SumDelta => "builtin.aggregate/__mv_sum_delta/v1",
            Self::SumApply => "builtin.scalar/__mv_sum_apply/v1",
            Self::GroupCountApply => "builtin.scalar/__mv_group_count_apply/v1",
            Self::CountApply => "builtin.scalar/__mv_count_apply/v1",
            Self::DistinctRepairReceipt => "builtin.scalar/__mv_distinct_repair_receipt/v1",
            Self::RepairRowsReceipt => "builtin.scalar/__mv_repair_rows_receipt/v1",
            Self::AvgDecimalState => "builtin.aggregate/__mv_avg_decimal_state/v1",
            Self::AvgDecimalFinalize => "builtin.scalar/__mv_avg_decimal_finish/v1",
            Self::AvgDecimalDelta => "builtin.aggregate/__mv_avg_decimal_delta/v1",
            Self::AvgDecimalApply => "builtin.scalar/__mv_avg_decimal_apply/v1",
            Self::AvgBigintProve => "builtin.scalar/__mv_avg_bigint_prove/v1",
            Self::AvgBigintPrevious => "builtin.scalar/__mv_avg_bigint_previous/v1",
            Self::BoolAndState => "builtin.aggregate/__mv_bool_and_state/v1",
            Self::BoolOrState => "builtin.aggregate/__mv_bool_or_state/v1",
            Self::BoolAndFinalize => "builtin.scalar/__mv_bool_and_finish/v1",
            Self::BoolOrFinalize => "builtin.scalar/__mv_bool_or_finish/v1",
            Self::BoolApply => "builtin.scalar/__mv_bool_apply/v1",
        }
    }

    pub(crate) fn aggregate_overload_id(self) -> &'static str {
        match self {
            Self::CountState => "builtin.aggregate/__mv_count_state/derived-v1",
            Self::SumState => "builtin.aggregate/__mv_sum_state/derived-v1",
            Self::SumDelta => "builtin.aggregate/__mv_sum_delta/derived-v1",
            Self::AvgDecimalState => "builtin.aggregate/__mv_avg_decimal_state/derived-v1",
            Self::AvgDecimalDelta => "builtin.aggregate/__mv_avg_decimal_delta/derived-v1",
            Self::BoolAndState => "builtin.aggregate/__mv_bool_and_state/derived-v1",
            Self::BoolOrState => "builtin.aggregate/__mv_bool_or_state/derived-v1",
            _ => unreachable!("only an aggregate has a fixed exchange overload"),
        }
    }

    pub const fn kind(self) -> FunctionKind {
        match self {
            Self::CountState
            | Self::SumState
            | Self::SumDelta
            | Self::AvgDecimalState
            | Self::AvgDecimalDelta
            | Self::BoolAndState
            | Self::BoolOrState => FunctionKind::Aggregate,
            _ => FunctionKind::Scalar,
        }
    }

    pub fn bind(
        self,
        catalog: &EngineFunctionCatalog,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        if self.kind() == FunctionKind::Scalar {
            return catalog.resolve_bound_trusted_by_id(
                &FunctionId::try_new(self.function_id()).expect("static maintenance identity"),
                FunctionKind::Scalar,
                request,
                control,
            );
        }
        catalog.resolve_bound_trusted_at_overload(
            &FunctionId::try_new(self.function_id()).expect("static MV numeric identity"),
            self.kind(),
            &FunctionOverloadId::try_new(self.aggregate_overload_id())
                .expect("static MV numeric overload"),
            request,
            control,
        )
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::CountState => "__mv_count_state",
            Self::SumState => "__mv_sum_state",
            Self::SumFinalize => "__mv_sum_finish",
            Self::SumDelta => "__mv_sum_delta",
            Self::SumApply => "__mv_sum_apply",
            Self::GroupCountApply => "__mv_group_count_apply",
            Self::CountApply => "__mv_count_apply",
            Self::DistinctRepairReceipt => "__mv_distinct_repair_receipt",
            Self::RepairRowsReceipt => "__mv_repair_rows_receipt",
            Self::AvgDecimalState => "__mv_avg_decimal_state",
            Self::AvgDecimalFinalize => "__mv_avg_decimal_finish",
            Self::AvgDecimalDelta => "__mv_avg_decimal_delta",
            Self::AvgDecimalApply => "__mv_avg_decimal_apply",
            Self::AvgBigintProve => "__mv_avg_bigint_prove",
            Self::AvgBigintPrevious => "__mv_avg_bigint_previous",
            Self::BoolAndState => "__mv_bool_and_state",
            Self::BoolOrState => "__mv_bool_or_state",
            Self::BoolAndFinalize => "__mv_bool_and_finish",
            Self::BoolOrFinalize => "__mv_bool_or_finish",
            Self::BoolApply => "__mv_bool_apply",
        }
    }

    pub(crate) fn exchange_format(self) -> Option<&'static str> {
        match self {
            Self::CountState => Some("novarocks/mv/count-build-exchange-v1"),
            Self::SumState => Some("novarocks/mv/sum-build-exchange-v1"),
            Self::SumDelta => Some("novarocks/mv/sum-signed-exchange-v1"),
            Self::AvgDecimalState => Some("novarocks/mv/avg-decimal-build-exchange-v1"),
            Self::AvgDecimalDelta => Some("novarocks/mv/avg-decimal-signed-exchange-v1"),
            Self::BoolAndState => Some("novarocks/mv/bool-and-build-exchange-v1"),
            Self::BoolOrState => Some("novarocks/mv/bool-or-build-exchange-v1"),
            _ => None,
        }
    }

    pub fn ordinary(self) -> Option<PersistentAggregateContract> {
        let (function, overload, state) = match self {
            Self::CountState => (
                "builtin.aggregate/count/v1",
                "builtin.aggregate/count/derived-v1",
                "novarocks/count/state-v1",
            ),
            Self::SumState | Self::SumFinalize | Self::SumDelta | Self::SumApply => (
                "builtin.aggregate/sum/v1",
                "builtin.aggregate/sum/derived-v1",
                "novarocks/sum/state-v2",
            ),
            Self::AvgDecimalState
            | Self::AvgDecimalFinalize
            | Self::AvgDecimalDelta
            | Self::AvgDecimalApply => (
                "builtin.aggregate/avg/v1",
                "builtin.aggregate/avg/derived-v1",
                "novarocks/avg/state-v1",
            ),
            Self::BoolAndState | Self::BoolAndFinalize => (
                "builtin.aggregate/bool_and/v1",
                "builtin.aggregate/bool_and/derived-v1",
                "novarocks/bool_and/state-v1",
            ),
            Self::BoolOrState | Self::BoolOrFinalize => (
                "builtin.aggregate/bool_or/v1",
                "builtin.aggregate/bool_or/derived-v1",
                "novarocks/bool_or/state-v1",
            ),
            Self::GroupCountApply
            | Self::CountApply
            | Self::DistinctRepairReceipt
            | Self::RepairRowsReceipt
            | Self::BoolApply
            | Self::AvgBigintProve
            | Self::AvgBigintPrevious => return None,
        };
        Some(PersistentAggregateContract {
            function: FunctionId::try_new(function).expect("static ordinary MV identity"),
            overload: FunctionOverloadId::try_new(overload).expect("static ordinary MV overload"),
            state_format: AggregateStateFormatIdentity::try_new(state)
                .expect("static ordinary MV exchange format"),
        })
    }
}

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

    pub(crate) fn aggregate_overload_id(self) -> &'static str {
        match self {
            Self::MinState => "builtin.aggregate/__mv_min_state/derived-v1",
            Self::MaxState => "builtin.aggregate/__mv_max_state/derived-v1",
            Self::MinDelta => "builtin.aggregate/__mv_min_delta/derived-v1",
            Self::MaxDelta => "builtin.aggregate/__mv_max_delta/derived-v1",
            _ => unreachable!("only an aggregate has a fixed exchange overload"),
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
        if self.kind() == FunctionKind::Scalar {
            return catalog.resolve_bound_trusted_by_id(
                &FunctionId::try_new(self.function_id()).expect("static maintenance identity"),
                FunctionKind::Scalar,
                request,
                control,
            );
        }
        catalog.resolve_bound_trusted_at_overload(
            &FunctionId::try_new(self.function_id()).expect("static MV extremum identity"),
            self.kind(),
            &FunctionOverloadId::try_new(self.aggregate_overload_id())
                .expect("static MV extremum overload"),
            request,
            control,
        )
    }

    pub(crate) fn names(self) -> (&'static str, &'static str, &'static str) {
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

    pub(crate) fn operation(self) -> ExtremaOperation {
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

    pub(crate) fn aggregate_overload_id(self) -> &'static str {
        match self {
            Self::TrinoBuild => "builtin.aggregate/__mv_trino_hll_build/derived-v2",
            Self::TrinoDelta => "builtin.aggregate/__mv_trino_hll_delta/derived-v2",
            Self::TrinoUnion => "builtin.aggregate/__mv_trino_hll_union/derived-v2",
            _ => unreachable!("only an aggregate has a fixed exchange overload"),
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

    pub fn ordinary_arguments<'a>(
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
    /// freezing the separate program call. The checked owner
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
        if self.kind() == FunctionKind::Scalar {
            return catalog.resolve_bound_trusted_by_id(
                &FunctionId::try_new(self.function_id()).expect("static maintenance identity"),
                FunctionKind::Scalar,
                request,
                control,
            );
        }
        catalog.resolve_bound_trusted_at_overload(
            &FunctionId::try_new(self.function_id()).expect("static MV sketch identity"),
            self.kind(),
            &FunctionOverloadId::try_new(self.aggregate_overload_id())
                .expect("static MV sketch overload"),
            request,
            control,
        )
    }
}

pub(crate) fn physical(value: &FunctionValueType, data_type: &DataType, nullable: bool) -> bool {
    value.data_type() == data_type
        && value.logical_type() == ValueLogicalType::Physical
        && value.nullable() == nullable
}

fn required_sketch(value: &FunctionValueType) -> bool {
    physical(value, &DataType::BinaryView, false)
}

pub(crate) fn signed_delta_type() -> FunctionValueType {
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

pub(crate) fn no_match() -> FunctionBindingError {
    FunctionBindingError::NoMatchingOverload
}

pub(crate) fn binding_failure(error: FunctionBindingError) -> KernelFailure {
    match error {
        FunctionBindingError::Control(error) => compile_failure(error),
        _ => invalid("MV sketch does not bind the exact installed aggregate"),
    }
}

pub(crate) fn ordinary_maintenance(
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

/// The aggregate exchange and its maintenance scalar must agree about both
/// the accumulator width and the final SQL domain, including LARGEINT.
pub struct MaintenanceSumInput {
    width: i32,
    result: DataType,
    logical: ValueLogicalType,
}

impl MaintenanceSumInput {
    pub fn average(ty: &FunctionValueType, complete_count_proof: bool) -> Option<Self> {
        if ty.logical_type() != ValueLogicalType::Physical {
            return None;
        }
        let DataType::Decimal128(precision, input_scale) = ty.data_type() else {
            return None;
        };
        let DataType::Decimal128(output_precision, output_scale) =
            novarocks_scalar_types::canonical_agg_decimal_type("avg", ty.data_type())?
        else {
            return None;
        };
        crate::aggregate_maintenance::decimal_average_exact_for_count(
            *precision,
            *input_scale,
            output_scale,
            if complete_count_proof { 1 } else { i64::MAX },
        )
        .then_some(Self {
            width: 32,
            result: DataType::Decimal128(output_precision, output_scale),
            logical: ValueLogicalType::Physical,
        })
    }

    pub fn for_type(ty: &FunctionValueType) -> Option<Self> {
        let logical = ty.logical_type();
        let (width, result) = match (logical, ty.data_type()) {
            (
                ValueLogicalType::Physical,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
            ) => (16, DataType::Int64),
            (ValueLogicalType::LargeInt, DataType::FixedSizeBinary(16)) => {
                (32, DataType::FixedSizeBinary(16))
            }
            (ValueLogicalType::Physical, DataType::Decimal128(_, scale)) => {
                (32, DataType::Decimal128(38, *scale))
            }
            _ => return None,
        };
        Some(Self {
            width,
            result,
            logical,
        })
    }

    pub fn width(&self) -> i32 {
        self.width
    }

    pub fn result_type(self) -> Result<FunctionValueType, KernelFailure> {
        FunctionValueType::try_with_logical_type(self.result, true, self.logical)
            .map_err(crate::kernel_control::type_failure)
    }
}

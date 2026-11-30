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

use super::mv_numeric_kernel::{MvNumericBuildKernel, MvNumericScalarKernel};
use crate::kernel_control::{compile_failure, invalid};
use crate::*;
use arrow_schema::{DataType, Field};
use novarocks_type_contract::{
    AggregateStateArgumentContract, ArgumentControl, CallEffects, CallProofScope,
    CompileCheckpoints, CompilePhase, FunctionEffectDeclaration, FunctionInstanceState,
    FunctionNullBehavior, ObservableEffects, PureCompileControl,
};
use std::{fmt::Display, sync::Arc};

/// Immutable identities used by native plans. All corresponding definitions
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

    pub const fn overload_id(self) -> &'static str {
        match self {
            Self::CountState => "builtin.aggregate/__mv_count_state/derived-v1",
            Self::SumState => "builtin.aggregate/__mv_sum_state/derived-v1",
            Self::SumFinalize => "builtin.scalar/__mv_sum_finish/derived-v1",
            Self::SumDelta => "builtin.aggregate/__mv_sum_delta/derived-v1",
            Self::SumApply => "builtin.scalar/__mv_sum_apply/derived-v1",
            Self::GroupCountApply => "builtin.scalar/__mv_group_count_apply/derived-v1",
            Self::CountApply => "builtin.scalar/__mv_count_apply/derived-v1",
            Self::DistinctRepairReceipt => "builtin.scalar/__mv_distinct_repair_receipt/derived-v1",
            Self::RepairRowsReceipt => "builtin.scalar/__mv_repair_rows_receipt/derived-v1",
            Self::AvgDecimalState => "builtin.aggregate/__mv_avg_decimal_state/derived-v1",
            Self::AvgDecimalFinalize => "builtin.scalar/__mv_avg_decimal_finish/derived-v1",
            Self::AvgDecimalDelta => "builtin.aggregate/__mv_avg_decimal_delta/derived-v1",
            Self::AvgDecimalApply => "builtin.scalar/__mv_avg_decimal_apply/derived-v1",
            Self::AvgBigintProve => "builtin.scalar/__mv_avg_bigint_prove/derived-v1",
            Self::AvgBigintPrevious => "builtin.scalar/__mv_avg_bigint_previous/derived-v1",
            Self::BoolAndState => "builtin.aggregate/__mv_bool_and_state/derived-v1",
            Self::BoolOrState => "builtin.aggregate/__mv_bool_or_state/derived-v1",
            Self::BoolAndFinalize => "builtin.scalar/__mv_bool_and_finish/derived-v1",
            Self::BoolOrFinalize => "builtin.scalar/__mv_bool_or_finish/derived-v1",
            Self::BoolApply => "builtin.scalar/__mv_bool_apply/derived-v1",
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
        catalog.resolve_bound_trusted_at_overload(
            &FunctionId::try_new(self.function_id()).expect("static MV numeric identity"),
            self.kind(),
            &FunctionOverloadId::try_new(self.overload_id()).expect("static MV numeric overload"),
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

    fn exchange_format(self) -> Option<&'static str> {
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

    fn ordinary(self) -> Option<PersistentAggregateContract> {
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

const MV_KERNELS: [MvNumericKernel; 20] = [
    MvNumericKernel::CountState,
    MvNumericKernel::SumState,
    MvNumericKernel::SumFinalize,
    MvNumericKernel::SumDelta,
    MvNumericKernel::SumApply,
    MvNumericKernel::GroupCountApply,
    MvNumericKernel::CountApply,
    MvNumericKernel::DistinctRepairReceipt,
    MvNumericKernel::RepairRowsReceipt,
    MvNumericKernel::AvgDecimalState,
    MvNumericKernel::AvgDecimalFinalize,
    MvNumericKernel::AvgDecimalDelta,
    MvNumericKernel::AvgDecimalApply,
    MvNumericKernel::AvgBigintProve,
    MvNumericKernel::AvgBigintPrevious,
    MvNumericKernel::BoolAndState,
    MvNumericKernel::BoolOrState,
    MvNumericKernel::BoolAndFinalize,
    MvNumericKernel::BoolOrFinalize,
    MvNumericKernel::BoolApply,
];

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    for family in MV_KERNELS {
        let owner = Arc::new(MvNumericOwner::new(family)?);
        let definition = if family.kind() == FunctionKind::Aggregate {
            FunctionDefinition::try_new_pure_aggregate(
                family.name(),
                FunctionVisibility::Hidden,
                owner,
            )
        } else {
            FunctionDefinition::try_new_pure_scalar(
                family.name(),
                FunctionVisibility::Hidden,
                owner,
            )
        };
        builder.register(definition.map_err(|error| registration_error(&error))?)?;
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

#[derive(Clone, Copy)]
enum SumInput {
    Integer,
    LargeInt,
    Decimal(i8),
    DecimalAverage { precision: u8, scale: i8 },
}

impl SumInput {
    fn average(ty: &FunctionValueType, complete_count_proof: bool) -> Option<Self> {
        if ty.logical_type() != ValueLogicalType::Physical {
            return None;
        }
        let DataType::Decimal128(precision, input_scale) = ty.data_type() else {
            return None;
        };
        let DataType::Decimal128(output_precision, output_scale) =
            novarocks_type_contract::canonical_agg_decimal_type("avg", ty.data_type())?
        else {
            return None;
        };
        crate::aggregate_maintenance::decimal_average_exact_for_count(
            *precision,
            *input_scale,
            output_scale,
            if complete_count_proof { 1 } else { i64::MAX },
        )
        .then_some(Self::DecimalAverage {
            precision: output_precision,
            scale: output_scale,
        })
    }

    fn for_type(ty: &FunctionValueType) -> Option<Self> {
        Some(match (ty.logical_type(), ty.data_type()) {
            (
                ValueLogicalType::Physical,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
            ) => Self::Integer,
            (ValueLogicalType::LargeInt, DataType::FixedSizeBinary(16)) => Self::LargeInt,
            (ValueLogicalType::Physical, DataType::Decimal128(_, scale)) => Self::Decimal(*scale),
            _ => return None,
        })
    }
    fn width(self) -> i32 {
        match self {
            Self::Integer => 16,
            Self::LargeInt | Self::Decimal(_) | Self::DecimalAverage { .. } => 32,
        }
    }
    fn result(self) -> (DataType, ValueLogicalType) {
        match self {
            Self::Integer => (DataType::Int64, ValueLogicalType::Physical),
            Self::LargeInt => (DataType::FixedSizeBinary(16), ValueLogicalType::LargeInt),
            Self::Decimal(scale) => (DataType::Decimal128(38, scale), ValueLogicalType::Physical),
            Self::DecimalAverage { precision, scale } => (
                DataType::Decimal128(precision, scale),
                ValueLogicalType::Physical,
            ),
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
    ordinary: Option<PersistentAggregateContract>,
    ordinary_count_result: FunctionValueType,
}

impl MvNumericOwner {
    fn new(family: MvNumericKernel) -> Result<Self, FunctionCatalogError> {
        let scope = family.kind();
        let effects = if scope == FunctionKind::Aggregate {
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
        let function =
            FunctionId::try_new(family.function_id()).map_err(|e| registration_error(&e))?;
        let overload = FunctionOverloadId::try_new(family.overload_id())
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
            MvNumericKernel::SumFinalize => (
                "(fixed-binary,i64,i64,integral|decimal)->scalar",
                "selected ordinary SUM result",
            ),
            MvNumericKernel::SumDelta => (
                "(integral|decimal, bigint)",
                "row(_sum, _insertions, _retractions)",
            ),
            MvNumericKernel::SumApply => (
                "(old state, signed delta, group rows, original type)",
                "row(_sum, _non_nulls)",
            ),
            MvNumericKernel::GroupCountApply => ("(old rows, insertions, retractions)", "bigint"),
            MvNumericKernel::CountApply => (
                "(old count, old rows, insertions, retractions, new rows)",
                "bigint",
            ),
            MvNumericKernel::DistinctRepairReceipt => (
                "(global, touched and repaired counts, expected rows, previous value, repair demand, repair rows and value)",
                "nullable bigint",
            ),
            MvNumericKernel::RepairRowsReceipt => (
                "(global, touched and repaired counts, expected rows, repair demand, repair rows)",
                "nullable bigint selection",
            ),
            MvNumericKernel::AvgDecimalState => (
                "(exact decimal AVG input)->row",
                "row(_sum fixed-binary(32), _non_nulls i64)",
            ),
            MvNumericKernel::AvgDecimalFinalize => (
                "(fixed-binary(32),i64,i64,exact decimal AVG input)->decimal",
                "selected ordinary AVG result",
            ),
            MvNumericKernel::AvgDecimalDelta => (
                "(exact decimal AVG input,bigint)->row",
                "row(_sum fixed-binary(32), _insertions i64, _retractions i64)",
            ),
            MvNumericKernel::AvgDecimalApply => (
                "(old state, signed delta, group rows, exact decimal AVG input)->row",
                "row(_sum fixed-binary(32), _non_nulls i64)",
            ),
            MvNumericKernel::AvgBigintProve => (
                "(original BIGINT AVG double,nonnull count i64,absolute sum decimal(38,0))->double",
                "reproducible original BIGINT AVG result",
            ),
            MvNumericKernel::AvgBigintPrevious => (
                "(global flag, old group rows, ordinary BIGINT AVG value)",
                "checked nullable double from the old group",
            ),
            MvNumericKernel::BoolAndState | MvNumericKernel::BoolOrState => {
                ("(boolean)->row", "row(_true_count i64, _false_count i64)")
            }
            MvNumericKernel::BoolAndFinalize | MvNumericKernel::BoolOrFinalize => (
                "(i64,i64,i64,boolean)->boolean",
                "selected ordinary boolean aggregate result",
            ),
            MvNumericKernel::BoolApply => (
                "(old true/false/rows, true additions/retractions, false additions/retractions, new rows)->row",
                "row(_true_count i64, _false_count i64)",
            ),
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
        .map_err(|e| registration_error(&e))?;
        let implementation = PureImplementationId::try_new(format!(
            "{}/{}/selected-v1",
            if scope == FunctionKind::Scalar {
                "builtin.scalar"
            } else {
                "builtin.aggregate"
            },
            family.name(),
        ))?;
        Ok(Self {
            family,
            declaration,
            implementations: [PureImplementationDeclaration {
                overload,
                implementation,
                abi: if scope == FunctionKind::Scalar {
                    PureKernelAbi::ScalarV1
                } else {
                    PureKernelAbi::AggregateV1
                },
            }],
            exchange_format,
            narrow: match family {
                MvNumericKernel::BoolAndState
                | MvNumericKernel::BoolOrState
                | MvNumericKernel::BoolApply => Shape::boolean(),
                MvNumericKernel::AvgDecimalState | MvNumericKernel::AvgDecimalApply => {
                    Shape::new(Some(32), false)
                }
                MvNumericKernel::AvgDecimalDelta => Shape::new(Some(32), true),
                _ => Shape::new(
                    (family != MvNumericKernel::CountState).then_some(16),
                    family == MvNumericKernel::SumDelta,
                ),
            },
            wide: matches!(
                family,
                MvNumericKernel::SumState | MvNumericKernel::SumApply | MvNumericKernel::SumDelta
            )
            .then(|| Shape::new(Some(32), family == MvNumericKernel::SumDelta)),
            ordinary: family.ordinary(),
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
                let sum = SumInput::for_type(input).ok_or_else(missing)?;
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
                SumInput::average(input, self.family == MvNumericKernel::AvgDecimalState)
                    .ok_or_else(missing)?;
                Ok(RequestShape::Build {
                    layout: &self.narrow,
                    input: Some(input),
                })
            }
            (MvNumericKernel::SumFinalize | MvNumericKernel::AvgDecimalFinalize, 4) => {
                let witness = raw(3)?;
                let sum = if self.family == MvNumericKernel::AvgDecimalFinalize {
                    SumInput::average(witness, true)
                } else {
                    SumInput::for_type(witness)
                }
                .ok_or_else(missing)?;
                if !required_physical(raw(0)?, &DataType::FixedSizeBinary(sum.width()))
                    || !required_physical(raw(1)?, &DataType::Int64)
                    || !required_physical(raw(2)?, &DataType::Int64)
                {
                    return Err(missing());
                }
                Ok(RequestShape::Finalize(sum))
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
            (MvNumericKernel::BoolAndFinalize | MvNumericKernel::BoolOrFinalize, 4) => {
                let witness = raw(3)?;
                if !required_physical(raw(0)?, &DataType::Int64)
                    || !required_physical(raw(1)?, &DataType::Int64)
                    || !required_physical(raw(2)?, &DataType::Int64)
                    || !physical(witness, &DataType::Boolean, witness.nullable())
                {
                    return Err(missing());
                }
                Ok(RequestShape::FinalizeBoolean)
            }
            (MvNumericKernel::AvgBigintPrevious, 3) => {
                if !required_physical(raw(0)?, &DataType::Boolean)
                    || !physical(raw(1)?, &DataType::Int64, true)
                    || !physical(raw(2)?, &DataType::Float64, true)
                {
                    return Err(missing());
                }
                Ok(RequestShape::BigintAverageValue)
            }
            (MvNumericKernel::AvgBigintProve, 3) => {
                if !physical(raw(0)?, &DataType::Float64, true)
                    || !required_physical(raw(1)?, &DataType::Int64)
                    || !physical(raw(2)?, &DataType::Decimal128(38, 0), true)
                {
                    return Err(missing());
                }
                Ok(RequestShape::BigintAverageValue)
            }
            (MvNumericKernel::SumApply | MvNumericKernel::AvgDecimalApply, 8) => {
                let witness = raw(7)?;
                let (sum, layout) = if self.family == MvNumericKernel::AvgDecimalApply {
                    (
                        SumInput::average(witness, false).ok_or_else(missing)?,
                        &self.narrow,
                    )
                } else {
                    let sum = SumInput::for_type(witness).ok_or_else(missing)?;
                    (sum, self.sum_layout(sum))
                };
                let wide = DataType::FixedSizeBinary(sum.width());
                if !physical(raw(0)?, &wide, true)
                    || !physical(raw(1)?, &DataType::Int64, true)
                    || !physical(raw(2)?, &DataType::Int64, true)
                    || !required_physical(raw(3)?, &wide)
                    || !required_physical(raw(4)?, &DataType::Int64)
                    || !required_physical(raw(5)?, &DataType::Int64)
                    || !required_physical(raw(6)?, &DataType::Int64)
                {
                    return Err(missing());
                }
                Ok(RequestShape::ApplySum { sum, layout })
            }
            (MvNumericKernel::GroupCountApply, 3) | (MvNumericKernel::CountApply, 5) => {
                let nullable = if self.family == MvNumericKernel::GroupCountApply {
                    1
                } else {
                    2
                };
                for ordinal in 0..request.arguments.len() {
                    if !physical(raw(ordinal)?, &DataType::Int64, ordinal < nullable) {
                        return Err(missing());
                    }
                }
                Ok(RequestShape::ApplyCount)
            }
            (MvNumericKernel::DistinctRepairReceipt, 8)
            | (MvNumericKernel::RepairRowsReceipt, 6) => {
                if !required_physical(raw(0)?, &DataType::Boolean) {
                    return Err(missing());
                }
                for ordinal in 1..request.arguments.len() {
                    if !physical(raw(ordinal)?, &DataType::Int64, ordinal >= 3) {
                        return Err(missing());
                    }
                }
                Ok(RequestShape::RepairReceipt)
            }
            (MvNumericKernel::BoolApply, 8) => {
                for ordinal in 0..8 {
                    if !physical(raw(ordinal)?, &DataType::Int64, ordinal < 3) {
                        return Err(missing());
                    }
                }
                Ok(RequestShape::ApplyBoolean(&self.narrow))
            }
            _ => Err(missing()),
        }
    }

    fn sum_layout(&self, domain: SumInput) -> &Shape {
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
        catalog: &EngineFunctionCatalog,
        control: &dyn PureCompileControl,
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
                    sum_result(SumInput::for_type(value).expect("checked sum input"))?,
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
                    sum_result(
                        SumInput::average(value, self.family == MvNumericKernel::AvgDecimalState)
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
            RequestShape::Finalize(sum) => (&input.request.arguments[3..], sum_result(sum)?),
            RequestShape::FinalizeBoolean => (
                &input.request.arguments[3..],
                FunctionValueType::new(DataType::Boolean, true),
            ),
            RequestShape::ApplySum { sum, .. } => (&input.request.arguments[7..], sum_result(sum)?),
            RequestShape::ApplyCount
            | RequestShape::RepairReceipt
            | RequestShape::ApplyBoolean(_)
            | RequestShape::BigintAverageValue => {
                return Err(invalid(
                    "MV scalar route does not read an aggregate maintenance state",
                ));
            }
        };
        let maintenance = AggregateMaintenanceContract::from_frozen(
            catalog,
            self.ordinary
                .as_ref()
                .ok_or_else(|| invalid("MV numeric route has no exact ordinary aggregate"))?,
            FunctionBindingRequest {
                arguments,
                logical_argument_count: arguments.len(),
                expected_result_type: None,
            },
            &result,
            false,
            input.decimal_overflow_policy,
            control,
        )
        .map_err(|error| match error {
            AggregateMaintenancePreparationError::Binding(source) => binding_kernel(source),
            _ => invalid("MV numeric recipe differs from the exact ordinary aggregate"),
        })?;
        let complete_count_proof = matches!(
            self.family,
            MvNumericKernel::AvgDecimalState | MvNumericKernel::AvgDecimalFinalize
        ) && maintenance.supports_complete_decimal_average_count_proof();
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
    Finalize(SumInput),
    FinalizeBoolean,
    BigintAverageValue,
    ApplySum {
        sum: SumInput,
        layout: &'owner Shape,
    },
    ApplyCount,
    RepairReceipt,
    ApplyBoolean(&'owner Shape),
}

fn sum_result(sum: SumInput) -> Result<FunctionValueType, KernelFailure> {
    let (data, logical) = sum.result();
    FunctionValueType::try_with_logical_type(data, true, logical)
        .map_err(crate::kernel_control::type_failure)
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
                RequestShape::Finalize(sum) => (
                    sum_result(sum).map_err(|_| FunctionBindingError::NoMatchingOverload)?,
                    None,
                ),
                RequestShape::FinalizeBoolean => {
                    (FunctionValueType::new(DataType::Boolean, true), None)
                }
                RequestShape::BigintAverageValue => {
                    (FunctionValueType::new(DataType::Float64, true), None)
                }
                RequestShape::ApplySum { layout, .. } => (layout.result.clone(), None),
                RequestShape::ApplyBoolean(layout) => (layout.result.clone(), None),
                RequestShape::ApplyCount => (self.ordinary_count_result.clone(), None),
                RequestShape::RepairReceipt => {
                    (FunctionValueType::new(DataType::Int64, true), None)
                }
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
                (RequestShape::Finalize(sum), None) => {
                    let (data, logical) = sum.result();
                    result.data_type() == &data
                        && result.logical_type() == logical
                        && result.value_type().temporal().is_none()
                        && result.nullable()
                }
                (RequestShape::FinalizeBoolean, None) => physical(result, &DataType::Boolean, true),
                (RequestShape::BigintAverageValue, None) => {
                    physical(result, &DataType::Float64, true)
                }
                (
                    RequestShape::ApplySum { layout, .. } | RequestShape::ApplyBoolean(layout),
                    None,
                ) => result
                    .exactly_equals_observed::<FunctionBindingError>(&layout.result, || {
                        work.step().map_err(Into::into)
                    })?,
                (RequestShape::ApplyCount, None) => required_physical(result, &DataType::Int64),
                (RequestShape::RepairReceipt, None) => physical(result, &DataType::Int64, true),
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
        FunctionBindingResolverOwner::borrowed_mv_numeric(self)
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
        control: &dyn PureCompileControl,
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
            let maintenance = self.maintenance(input, checked.catalog(), control)?;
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

impl PureScalarImplementation for MvNumericOwner {
    crate::register_checked_pure_preparation!(scalar, "mv-numeric-finalize-v1");

    fn prepare_scalar(
        &self,
        _input: CallEffectInput<'_>,
        _contract: Arc<ScalarCallContract>,
        _control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure> {
        Err(invalid(
            "MV numeric finalizer requires the sealed checked installation",
        ))
    }
    fn prepare_scalar_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &CheckedCallEffectInput<'_>,
        contract: Arc<ScalarCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, CheckedOwnerFailure<KernelFailure>> {
        let prepare = || {
            checked
                .require_binding_author(self, input)
                .map_err(binding_kernel)?;
            let maintenance = match self.family {
                MvNumericKernel::GroupCountApply
                | MvNumericKernel::CountApply
                | MvNumericKernel::DistinctRepairReceipt
                | MvNumericKernel::RepairRowsReceipt
                | MvNumericKernel::BoolApply
                | MvNumericKernel::AvgBigintProve
                | MvNumericKernel::AvgBigintPrevious => None,
                _ => Some(self.maintenance(input, checked.catalog(), control)?),
            };
            Ok(Arc::new(MvNumericScalarKernel {
                contract,
                maintenance,
                route: self.family,
            }) as Arc<dyn PreparedScalarKernel>)
        };
        prepare().map_err(CheckedOwnerFailure::Original)
    }
}

#[cfg(test)]
#[path = "mv_numeric_tests.rs"]
mod tests;

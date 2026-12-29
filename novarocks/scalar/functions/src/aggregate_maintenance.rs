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

//! Function-owned durable aggregate state for materialized view maintenance.
//! This state is independent of the ordinary aggregate exchange state. The
//! caller owns group placement, contribution grouping and resource admission.

use crate::{
    AggregateCallContract, AggregateStateFormatIdentity, EngineFunctionCatalog,
    EvaluationCheckpoints, FunctionArgument, FunctionArgumentType, FunctionBindingError,
    FunctionBindingRequest, FunctionBindingSelection, FunctionId, FunctionKind, FunctionResultType,
    FunctionValueType, KernelEvaluationControl, KernelFailure, PersistentAggregateContract,
    ResolvedFunctionBinding, ValueLogicalType,
};
use arrow_array::ArrayRef;
use arrow_schema::DataType;
use novarocks_scalar_types::{DecimalOverflowPolicy, PureCompileControl, TemporalType};
use std::{fmt, sync::Arc};

mod extrema;
mod numeric;
mod recompute;
pub use recompute::AggregateRecomputeDelta;
mod sketch;
pub use extrema::signed_extremum_integral_input;
pub use extrema::{AggregateExtremumDelta, AggregateExtremumState};
pub use numeric::{
    AggregateNumericDelta, AggregateNumericResult, AggregateNumericState, ExactSumI128V1,
    ExactSumI256V1,
};
pub use numeric::{
    PersistedSumDelta, apply_boolean_transition, apply_count_transition,
    apply_group_count_transition,
};
pub use sketch::{AggregateSketchProgram, AggregateSketchResult, AggregateSketchState};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AggregateMaintenanceKind {
    Reversible,
    Witness,
    Recompute,
}

/// A reproducibility obligation belongs to the exact definition and remains
/// distinct from the presence of an executable ordinary aggregate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AggregateMaintenanceAdmission {
    Supported,
    RequiresReproducibility(AggregateReproducibility),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AggregateReproducibility {
    FloatingAverageOrder,
    DecimalAverageOrdinarySum,
    ExtremumRepresentative,
}

impl fmt::Display for AggregateReproducibility {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::FloatingAverageOrder => {
                "the original AVG uses order-sensitive floating-point accumulation"
            }
            Self::DecimalAverageOrdinarySum => {
                "the original DECIMAL AVG needs a reproducible accumulator and rescale range"
            }
            Self::ExtremumRepresentative => {
                "equal extremum values can have different visible representations"
            }
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AggregateMaintenanceUnsupported {
    Overload,
    OrderedCall,
    DistinctCall,
    FloatingSumOrAverage,
    StateStorageDomain,
    ApproximateDistinctAccuracy,
}

impl fmt::Display for AggregateMaintenanceUnsupported {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Overload => "the selected aggregate overload has no materialized view state contract",
            Self::OrderedCall => "ordered aggregate calls have no materialized view state contract",
            Self::DistinctCall => "only single-argument COUNT(DISTINCT ...) has a materialized view state contract",
            Self::FloatingSumOrAverage => "floating-point SUM or AVG input cannot be maintained with reproducible results",
            Self::StateStorageDomain => "the selected aggregate state or result cannot be represented by the supported materialized view storage domain",
            Self::ApproximateDistinctAccuracy => "approx_distinct maintenance requires a fixed valid accuracy",
        })
    }
}

impl std::error::Error for AggregateMaintenanceUnsupported {}

#[derive(Debug)]
pub enum AggregateMaintenancePreparationError {
    Binding(FunctionBindingError),
    Unsupported(AggregateMaintenanceUnsupported),
    FrozenCallMismatch,
}

impl fmt::Display for AggregateMaintenancePreparationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Binding(error) => error.fmt(f),
            Self::Unsupported(error) => error.fmt(f),
            Self::FrozenCallMismatch => {
                f.write_str("aggregate maintenance selection differs from the frozen ordinary call")
            }
        }
    }
}

impl std::error::Error for AggregateMaintenancePreparationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Binding(error) => Some(error),
            Self::Unsupported(error) => Some(error),
            Self::FrozenCallMismatch => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AggregateMaintenanceRole {
    Count,
    ExactSum,
    NonNullCount,
    TrueCount,
    FalseCount,
    Extremum,
    ExtremumCount,
    Sketch,
    PreviousResult,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AggregateMaintenanceEncoding {
    IcebergValueV1,
    WideSumI128V1,
    WideSumI256V1 {
        scale: i8,
    },
    Sketch {
        precision: u8,
        /// The format identifies the fixed operation. The selected argument
        /// type and the sketch header also bind its exact per-type recipe.
        hash_identity: &'static str,
    },
}

impl AggregateMaintenanceEncoding {
    pub fn restore_sketch(precision: u8, hash_identity: &str) -> Option<Self> {
        let hash_identity = match (precision, hash_identity) {
            (4..=16, "no-contribution-v2") => "no-contribution-v2",
            (4..=16, "boolean-set-v2") => "boolean-set-v2",
            (4..=16, "trino-xxhash64-type-recipe-v2") => "trino-xxhash64-type-recipe-v2",
            _ => return None,
        };
        Some(Self::Sketch {
            precision,
            hash_identity,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AggregateMaintenanceComponent {
    pub role: AggregateMaintenanceRole,
    pub value_type: FunctionValueType,
    pub encoding: AggregateMaintenanceEncoding,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Operation {
    Count { all_rows: bool },
    IntegerSum,
    LargeIntSum,
    DecimalSum { scale: i8 },
    DecimalAverage { input_scale: i8, output_scale: i8 },
    Boolean { any: bool },
    Extremum { minimum: bool },
    ApproximateDistinct(AggregateMaintenanceEncoding),
    Recompute,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AggregateMaintenanceContract(Arc<MaintenanceDeclaration>);

#[derive(Debug, Eq, PartialEq)]
struct MaintenanceDeclaration {
    semantics: AggregateSemantics,
    ordinary: PersistentAggregateContract,
    format: AggregateStateFormatIdentity,
    input: Option<FunctionValueType>,
    arity: usize,
    result: FunctionValueType,
    components: Box<[AggregateMaintenanceComponent]>,
    operation: Operation,
    kind: AggregateMaintenanceKind,
    admission: AggregateMaintenanceAdmission,
    overflow: DecimalOverflowPolicy,
}

impl AggregateMaintenanceContract {
    /// Use the dependency already selected and admitted for the original witness.
    pub fn from_dependency(
        dependency: &crate::authoring::ResolvedDependency<'_>,
        arguments: &[FunctionArgument],
        result: &FunctionValueType,
        overflow: DecimalOverflowPolicy,
    ) -> Result<Self, AggregateMaintenancePreparationError> {
        let binding = &dependency.binding;
        let ordinary = PersistentAggregateContract::from_binding(binding)
            .ok_or(AggregateMaintenancePreparationError::FrozenCallMismatch)?;
        if !matches!(
            dependency.installation.implementation.abi,
            crate::PureKernelAbi::AggregateV1 | crate::PureKernelAbi::AggregateWindowV1
        ) || dependency.installation.aggregate_state_format.as_ref()
            != Some(&ordinary.state_format)
        {
            return Err(AggregateMaintenancePreparationError::FrozenCallMismatch);
        }
        Self::from_validated_binding(binding, &ordinary, arguments, result, false, overflow)
    }

    pub fn for_binding(
        binding: &ResolvedFunctionBinding,
        distinct: bool,
        overflow: DecimalOverflowPolicy,
        accuracy: Option<&FunctionArgument>,
    ) -> Result<Self, AggregateMaintenanceUnsupported> {
        if binding.kind != FunctionKind::Aggregate {
            return Err(AggregateMaintenanceUnsupported::Overload);
        }
        Self::for_selected(
            binding.aggregate_semantics(),
            &binding.function_id,
            &binding.selected,
            binding.logical_argument_count,
            distinct,
            overflow,
            accuracy,
        )
    }

    pub fn for_call(
        catalog: &EngineFunctionCatalog,
        call: &AggregateCallContract,
        accuracy: Option<&FunctionArgument>,
    ) -> Result<Self, AggregateMaintenanceUnsupported> {
        let ordinary = PersistentAggregateContract {
            function: call.call().function_id().clone(),
            overload: call.call().selected().overload.clone(),
            state_format: call
                .call()
                .selected()
                .aggregate
                .as_ref()
                .ok_or(AggregateMaintenanceUnsupported::OrderedCall)?
                .state_format
                .clone(),
        };
        let semantics = catalog
            .definition_by_id(&ordinary.function)
            .and_then(crate::FunctionDefinition::binding_declaration)
            .and_then(|declaration| declaration.aggregate_semantics(&ordinary.overload))
            .filter(|_| catalog.admits_persistent_aggregate(&ordinary));
        Self::for_selected(
            semantics,
            call.call().function_id(),
            call.call().selected(),
            call.call().logical_argument_count(),
            call.distinct(),
            call.call().decimal_overflow_policy(),
            accuracy,
        )
    }

    /// Reconstruct a maintenance owner from already frozen logical argument
    /// facts. The caller provides the original call's result and exchange
    /// identity, not the types of the durable state's physical columns.
    pub fn from_frozen(
        catalog: &EngineFunctionCatalog,
        original: &PersistentAggregateContract,
        request: FunctionBindingRequest<'_>,
        result: &FunctionValueType,
        distinct: bool,
        overflow: DecimalOverflowPolicy,
        control: &dyn PureCompileControl,
    ) -> Result<Self, AggregateMaintenancePreparationError> {
        use AggregateMaintenancePreparationError as Error;

        let binding = catalog
            .resolve_bound_trusted_at_overload(
                &original.function,
                FunctionKind::Aggregate,
                &original.overload,
                request,
                control,
            )
            .map_err(Error::Binding)?;
        catalog
            .validate_bound(&binding, request, control)
            .map_err(Error::Binding)?;
        Self::from_validated_binding(
            &binding,
            original,
            request.arguments,
            result,
            distinct,
            overflow,
        )
    }

    /// Verify durable facts after resolving the original aggregate in this catalogue.
    pub fn from_validated_binding(
        binding: &ResolvedFunctionBinding,
        original: &PersistentAggregateContract,
        arguments: &[FunctionArgument],
        result: &FunctionValueType,
        distinct: bool,
        overflow: DecimalOverflowPolicy,
    ) -> Result<Self, AggregateMaintenancePreparationError> {
        use AggregateMaintenancePreparationError as Error;
        let accuracy = (binding.logical_argument_count == 2)
            .then(|| arguments.get(1))
            .flatten();
        let contract =
            Self::for_binding(binding, distinct, overflow, accuracy).map_err(Error::Unsupported)?;
        if contract.ordinary() != original || contract.result() != result {
            return Err(Error::FrozenCallMismatch);
        }
        Ok(contract)
    }

    #[allow(clippy::too_many_arguments)]
    fn for_selected(
        meaning: Option<AggregateSemantics>,
        function: &FunctionId,
        selected: &FunctionBindingSelection,
        arity: usize,
        distinct: bool,
        overflow: DecimalOverflowPolicy,
        accuracy: Option<&FunctionArgument>,
    ) -> Result<Self, AggregateMaintenanceUnsupported> {
        use AggregateMaintenanceAdmission::{RequiresReproducibility, Supported};
        use AggregateMaintenanceKind::{Reversible, Witness};
        use AggregateMaintenanceUnsupported as Unsupported;
        use AggregateReproducibility::{DecimalAverageOrdinarySum, FloatingAverageOrder};
        use Operation::*;
        if selected.argument_types.len() != arity {
            return Err(Unsupported::OrderedCall);
        }
        let exchange = selected
            .aggregate
            .as_ref()
            .ok_or(Unsupported::OrderedCall)?;
        let FunctionResultType::Scalar(result) = &selected.result_type else {
            return Err(Unsupported::Overload);
        };
        let input = selected.argument_types.first().and_then(|arg| match arg {
            FunctionArgumentType::Value(input) => Some(input),
            FunctionArgumentType::CandidateGroup { .. } | FunctionArgumentType::Lambda { .. } => {
                None
            }
        });
        if arity != 0 && input.is_none() {
            return Err(Unsupported::Overload);
        }
        let data = input.map(FunctionValueType::data_type);
        let family = meaning.ok_or(Unsupported::Overload)?;
        let (operation, kind, admission, format) = match family {
            AggregateSemantics::Count | AggregateSemantics::DistinctCount
                if (distinct || family == AggregateSemantics::DistinctCount) && arity == 1 =>
            {
                (
                    Operation::Recompute,
                    AggregateMaintenanceKind::Recompute,
                    Supported,
                    "count-distinct-v1",
                )
            }
            _ if distinct => return Err(Unsupported::DistinctCall),
            AggregateSemantics::Count if arity <= 1 => (
                Count {
                    all_rows: arity == 0,
                },
                Reversible,
                Supported,
                if arity == 0 {
                    "count-rows-v1"
                } else {
                    "count-values-v1"
                },
            ),
            AggregateSemantics::Sum if arity == 1 => {
                let (operation, format) = match data {
                    Some(DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64) => {
                        (IntegerSum, "sum-int128-v1")
                    }
                    Some(DataType::FixedSizeBinary(16))
                        if input.is_some_and(|value| {
                            value.logical_type() == ValueLogicalType::LargeInt
                        }) =>
                    {
                        (LargeIntSum, "sum-largeint-v1")
                    }
                    Some(DataType::Decimal128(_, scale)) => {
                        (DecimalSum { scale: *scale }, "sum-decimal256-v1")
                    }
                    Some(DataType::Float32 | DataType::Float64) => {
                        return Err(Unsupported::FloatingSumOrAverage);
                    }
                    _ => return Err(Unsupported::StateStorageDomain),
                };
                (operation, Reversible, Supported, format)
            }
            AggregateSemantics::Average if arity == 1 => match (data, result.data_type()) {
                (
                    Some(DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64),
                    DataType::Float64,
                ) => (
                    Operation::Recompute,
                    AggregateMaintenanceKind::Recompute,
                    RequiresReproducibility(FloatingAverageOrder),
                    "avg-original-recompute-v1",
                ),
                (
                    Some(DataType::Decimal128(precision, input_scale)),
                    DataType::Decimal128(_, output_scale),
                ) => {
                    let exact_for_all_group_counts = decimal_average_exact_for_all_counts(
                        *precision,
                        *input_scale,
                        *output_scale,
                    );
                    (
                        DecimalAverage {
                            input_scale: *input_scale,
                            output_scale: *output_scale,
                        },
                        Reversible,
                        if exact_for_all_group_counts {
                            Supported
                        } else {
                            RequiresReproducibility(DecimalAverageOrdinarySum)
                        },
                        "avg-decimal256-v1",
                    )
                }
                (Some(DataType::Float32 | DataType::Float64), _) => {
                    return Err(Unsupported::FloatingSumOrAverage);
                }
                _ => return Err(Unsupported::StateStorageDomain),
            },
            AggregateSemantics::And | AggregateSemantics::Or
                if arity == 1 && data == Some(&DataType::Boolean) =>
            {
                (
                    Boolean {
                        any: family == AggregateSemantics::Or,
                    },
                    Reversible,
                    Supported,
                    if family == AggregateSemantics::Or {
                        "bool-or-counts-v1"
                    } else {
                        "bool-and-counts-v1"
                    },
                )
            }
            AggregateSemantics::Min | AggregateSemantics::Max if arity == 1 => {
                let input = input.expect("the selected unary call has a value argument");
                let admission = extremum_admission(input)?;
                let minimum = family == AggregateSemantics::Min;
                (
                    Extremum { minimum },
                    Witness,
                    admission,
                    if minimum {
                        "min-witness-v1"
                    } else {
                        "max-witness-v1"
                    },
                )
            }
            AggregateSemantics::ApproximateDistinct { explicit, input }
                if arity == 1 + usize::from(explicit) =>
            {
                if arity == 2
                    && !matches!(
                        (selected.argument_types.get(1), accuracy),
                        (Some(FunctionArgumentType::Value(selected)), Some(FunctionArgument::Value { value_type, .. }))
                            if value_type == selected
                    )
                {
                    return Err(Unsupported::ApproximateDistinctAccuracy);
                }
                let precision = crate::approx_distinct_fixed_precision(arity, accuracy)
                    .ok()
                    .flatten()
                    .ok_or(Unsupported::ApproximateDistinctAccuracy)?;
                let hash_identity = match (data, input) {
                    (Some(DataType::Null), SketchInput::Unknown) => "no-contribution-v2",
                    (Some(DataType::Boolean), SketchInput::Boolean) => "boolean-set-v2",
                    (Some(_), SketchInput::Hll) => "trino-xxhash64-type-recipe-v2",
                    _ => return Err(Unsupported::Overload),
                };
                let encoding =
                    AggregateMaintenanceEncoding::restore_sketch(precision, hash_identity)
                        .ok_or(Unsupported::Overload)?;
                (
                    ApproximateDistinct(encoding),
                    Witness,
                    Supported,
                    "approx-distinct-sketch-v1",
                )
            }
            _ => return Err(Unsupported::Overload),
        };
        Ok(Self(Arc::new(MaintenanceDeclaration {
            semantics: family,
            ordinary: PersistentAggregateContract {
                function: function.clone(),
                overload: selected.overload.clone(),
                state_format: exchange.state_format.clone(),
            },
            format: AggregateStateFormatIdentity::try_new(format!("novarocks/mv/{format}"))
                .expect("static maintenance format identity"),
            input: input.cloned(),
            arity,
            result: result.clone(),
            components: components(operation, result),
            operation,
            kind,
            admission,
            overflow,
        })))
    }

    pub fn semantics(&self) -> AggregateSemantics {
        self.0.semantics
    }

    pub fn ordinary(&self) -> &PersistentAggregateContract {
        &self.0.ordinary
    }

    pub fn format(&self) -> &AggregateStateFormatIdentity {
        &self.0.format
    }

    pub fn input(&self) -> Option<&FunctionValueType> {
        self.0.input.as_ref()
    }

    pub fn result(&self) -> &FunctionValueType {
        &self.0.result
    }

    pub fn components(&self) -> &[AggregateMaintenanceComponent] {
        &self.0.components
    }

    pub fn kind(&self) -> AggregateMaintenanceKind {
        self.0.kind
    }

    pub fn admission(&self) -> AggregateMaintenanceAdmission {
        self.0.admission
    }

    /// The complete builder can prove this conditional DECIMAL AVG
    /// with its exact non-null cardinality before publishing any state.
    /// The general maintenance admission and signed route stay conditional.
    pub fn supports_complete_decimal_average_count_proof(&self) -> bool {
        self.admission()
            == AggregateMaintenanceAdmission::RequiresReproducibility(
                AggregateReproducibility::DecimalAverageOrdinarySum,
            )
            && self.decimal_average_group_count_is_exact(1)
    }

    fn decimal_average_group_count_is_exact(&self, non_nulls: i64) -> bool {
        let (
            Operation::DecimalAverage {
                input_scale,
                output_scale,
            },
            Some(DataType::Decimal128(precision, _)),
        ) = (
            self.0.operation,
            self.input().map(FunctionValueType::data_type),
        )
        else {
            return false;
        };
        decimal_average_exact_for_count(*precision, input_scale, output_scale, non_nulls)
    }
}

/// Bounded state maintenance can defer a group to the original aggregate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AggregateMaintenanceUpdate<T> {
    Ready(T),
    NeedsRecompute,
}

/// A value already selected and owned by the caller's input or state scan.
#[derive(Clone, Copy)]
pub struct AggregateMaintenanceValue<'a> {
    array: &'a ArrayRef,
    row: usize,
}

impl fmt::Debug for AggregateMaintenanceValue<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AggregateMaintenanceValue")
            .field("data_type", self.array.data_type())
            .field("row", &self.row)
            .finish()
    }
}

impl<'a> AggregateMaintenanceValue<'a> {
    pub fn try_new(array: &'a ArrayRef, row: usize) -> Result<Self, KernelFailure> {
        if row >= array.len() {
            return Err(crate::kernel_control::invalid(
                "aggregate maintenance address is out of bounds",
            ));
        }
        Ok(Self { array, row })
    }

    pub fn array(self) -> &'a ArrayRef {
        self.array
    }

    pub fn row(self) -> usize {
        self.row
    }

    fn is_null(self) -> bool {
        self.array.data_type() == &DataType::Null || self.array.is_null(self.row)
    }
}

impl AggregateMaintenanceContract {
    fn checked_input<'a>(
        &self,
        input: Option<AggregateMaintenanceValue<'a>>,
    ) -> Result<Option<AggregateMaintenanceValue<'a>>, KernelFailure> {
        use crate::kernel_control::invalid;
        match (&self.0.input, input) {
            (None, None) => Ok(None),
            (Some(ty), Some(value)) if ty.data_type() == value.array.data_type() => {
                if value.is_null() {
                    if !ty.nullable() && ty.data_type() != &DataType::Null {
                        return Err(invalid(
                            "aggregate maintenance received NULL for a required argument",
                        ));
                    }
                    Ok(None)
                } else {
                    Ok(Some(value))
                }
            }
            _ => Err(invalid(
                "aggregate maintenance input differs from its bound argument",
            )),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AggregateStateInconsistency {
    InvalidGroupCount { old_rows: i64, new_rows: i64 },
    InvalidOldCount { count: i64, group_rows: i64 },
    InvalidNewCount { count: i128, group_rows: i64 },
    ExcessRetraction { required: i64, available: i64 },
    CountAllDisagreesWithGroup { count: i64, group_rows: i64 },
    DeltaCountOverflow,
    InvalidBooleanCounts,
    NonzeroEmptySum,
    ImpossibleExactSum,
    OrdinaryAverageSumOutOfRange,
    InvalidAverageEvidence,
    InvalidExtremaWitness,
    UnexpectedExtremumRetraction { rows: i64, non_nulls: i64 },
    UnexpectedExtremumRepair,
    RetractionBetterThanExtremum,
    UnexpectedSketchRetraction,
    IncompatibleSketch,
}

impl fmt::Display for AggregateStateInconsistency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidGroupCount { old_rows, new_rows } => write!(
                f,
                "negative aggregate group count ({old_rows} to {new_rows})"
            ),
            Self::InvalidOldCount { count, group_rows } => write!(
                f,
                "old aggregate count {count} is outside group cardinality {group_rows}"
            ),
            Self::InvalidNewCount { count, group_rows } => write!(
                f,
                "new aggregate count {count} is outside group cardinality {group_rows}"
            ),
            Self::ExcessRetraction {
                required,
                available,
            } => write!(
                f,
                "aggregate retraction requires {required} inputs but at most {available} exist"
            ),
            Self::CountAllDisagreesWithGroup { count, group_rows } => write!(
                f,
                "COUNT(*) state {count} differs from group cardinality {group_rows}"
            ),
            Self::DeltaCountOverflow => {
                f.write_str("aggregate input changes exceed the representable group count")
            }
            Self::InvalidBooleanCounts => {
                f.write_str("aggregate TRUE and FALSE counts exceed group cardinality")
            }
            Self::ImpossibleExactSum => f.write_str(
                "aggregate sum exceeds the bound of its recorded input count and domain",
            ),
            Self::NonzeroEmptySum => f.write_str("empty aggregate sum has a nonzero state"),
            Self::OrdinaryAverageSumOutOfRange => {
                f.write_str("aggregate AVG sum is outside its ordinary accumulator domain")
            }
            Self::InvalidAverageEvidence => {
                f.write_str("ordinary BIGINT AVG value contradicts its contribution evidence")
            }
            Self::UnexpectedExtremumRetraction { rows, non_nulls } => write!(
                f,
                "append-only extremum received retractions: group rows {rows}, non-NULL inputs {non_nulls}",
            ),
            Self::UnexpectedExtremumRepair => {
                f.write_str("append-only extremum could not prove its updated witness")
            }
            Self::InvalidExtremaWitness => {
                f.write_str("aggregate extremum witness contradicts its non-NULL group count")
            }
            Self::UnexpectedSketchRetraction => {
                f.write_str("append-only sketch received retractions")
            }
            Self::IncompatibleSketch => {
                f.write_str("aggregate state uses a foreign sketch encoding")
            }
            Self::RetractionBetterThanExtremum => {
                f.write_str("aggregate retraction is better than its recorded extremum")
            }
        }
    }
}

impl std::error::Error for AggregateStateInconsistency {}

/// The originating Functions assertion on a durable aggregate state.
pub const MV_AGGREGATE_STATE_INCONSISTENT: novarocks_failure_types::FailureReason =
    novarocks_failure_types::FailureReason::new(
        novarocks_failure_types::domain::KERNEL,
        std::num::NonZeroU16::new(610).unwrap(),
    );

impl novarocks_failure_types::FailureProjection for AggregateStateInconsistency {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureFact::new(
            novarocks_failure_types::FailureClass::Invariant,
            MV_AGGREGATE_STATE_INCONSISTENT,
        )
    }
}

impl novarocks_failure_types::OuterFailureProjection for AggregateStateInconsistency {}

pub const MV_BIGINT_AVERAGE_REPRODUCIBILITY_UNPROVEN: novarocks_failure_types::FailureReason =
    novarocks_failure_types::FailureReason::new(
        novarocks_failure_types::domain::KERNEL,
        std::num::NonZeroU16::new(611).unwrap(),
    );

#[derive(Debug)]
pub struct BigintAverageReproducibilityUnproven;

impl fmt::Display for BigintAverageReproducibilityUnproven {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ordinary BIGINT AVG has no exact result proof across legal execution orders")
    }
}

impl std::error::Error for BigintAverageReproducibilityUnproven {}

impl novarocks_failure_types::FailureProjection for BigintAverageReproducibilityUnproven {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureFact::new(
            novarocks_failure_types::FailureClass::Unsupported,
            MV_BIGINT_AVERAGE_REPRODUCIBILITY_UNPROVEN,
        )
    }
}

impl novarocks_failure_types::OuterFailureProjection for BigintAverageReproducibilityUnproven {}

pub const MV_DECIMAL_AVERAGE_REPRODUCIBILITY_UNPROVEN: novarocks_failure_types::FailureReason =
    novarocks_failure_types::FailureReason::new(
        novarocks_failure_types::domain::KERNEL,
        std::num::NonZeroU16::new(613).unwrap(),
    );

#[derive(Debug)]
struct DecimalAverageReproducibilityUnproven {
    non_nulls: i64,
}

impl fmt::Display for DecimalAverageReproducibilityUnproven {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ordinary DECIMAL AVG has no exact accumulator and rescale proof for {} non-null values",
            self.non_nulls
        )
    }
}

impl std::error::Error for DecimalAverageReproducibilityUnproven {}

impl novarocks_failure_types::FailureProjection for DecimalAverageReproducibilityUnproven {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureFact::new(
            novarocks_failure_types::FailureClass::Unsupported,
            MV_DECIMAL_AVERAGE_REPRODUCIBILITY_UNPROVEN,
        )
    }
}

impl novarocks_failure_types::OuterFailureProjection for DecimalAverageReproducibilityUnproven {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AggregateMaintenanceError {
    Inconsistent(AggregateStateInconsistency),
    Kernel(KernelFailure),
}

impl From<AggregateStateInconsistency> for AggregateMaintenanceError {
    fn from(error: AggregateStateInconsistency) -> Self {
        Self::Inconsistent(error)
    }
}

impl From<KernelFailure> for AggregateMaintenanceError {
    fn from(error: KernelFailure) -> Self {
        Self::Kernel(error)
    }
}

impl fmt::Display for AggregateMaintenanceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Inconsistent(error) => error.fmt(f),
            Self::Kernel(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for AggregateMaintenanceError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Inconsistent(error) => Some(error),
            Self::Kernel(error) => Some(error),
        }
    }
}

fn validate_group_counts(old_rows: i64, new_rows: i64) -> Result<(), AggregateMaintenanceError> {
    if old_rows < 0 || new_rows < 0 {
        return Err(AggregateStateInconsistency::InvalidGroupCount { old_rows, new_rows }.into());
    }
    Ok(())
}

fn observed<T>(
    control: &dyn KernelEvaluationControl,
    compute: impl FnOnce(&mut EvaluationCheckpoints<'_>) -> Result<T, AggregateMaintenanceError>,
) -> Result<T, AggregateMaintenanceError> {
    control.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(control);
    let result = compute(&mut work);
    if matches!(&result, Err(AggregateMaintenanceError::Kernel(error)) if error.is_interruption()) {
        return result;
    }
    work.finish()?;
    result
}

fn components(
    operation: Operation,
    result: &FunctionValueType,
) -> Box<[AggregateMaintenanceComponent]> {
    use AggregateMaintenanceEncoding::{IcebergValueV1, WideSumI128V1, WideSumI256V1};
    use AggregateMaintenanceRole::*;
    let stored = |role, value_type, encoding| AggregateMaintenanceComponent {
        role,
        value_type,
        encoding,
    };
    let count = |role| {
        stored(
            role,
            FunctionValueType::new(DataType::Int64, false),
            IcebergValueV1,
        )
    };
    let sum = |width, encoding| {
        stored(
            ExactSum,
            FunctionValueType::new(DataType::FixedSizeBinary(width), false),
            encoding,
        )
    };
    match operation {
        Operation::Count { .. } => Box::new([count(Count)]),
        Operation::IntegerSum => Box::new([sum(16, WideSumI128V1), count(NonNullCount)]),
        Operation::LargeIntSum => {
            Box::new([sum(32, WideSumI256V1 { scale: 0 }), count(NonNullCount)])
        }
        Operation::DecimalSum { scale }
        | Operation::DecimalAverage {
            input_scale: scale, ..
        } => Box::new([sum(32, WideSumI256V1 { scale }), count(NonNullCount)]),
        Operation::Boolean { .. } => Box::new([count(TrueCount), count(FalseCount)]),
        Operation::Extremum { .. } => Box::new([
            stored(Extremum, result.clone(), IcebergValueV1),
            count(ExtremumCount),
            count(NonNullCount),
        ]),
        Operation::ApproximateDistinct(encoding) => Box::new([stored(
            Sketch,
            FunctionValueType::new(DataType::BinaryView, false),
            encoding,
        )]),
        Operation::Recompute => Box::new([stored(PreviousResult, result.clone(), IcebergValueV1)]),
    }
}

pub fn extremum_admission(
    value: &FunctionValueType,
) -> Result<AggregateMaintenanceAdmission, AggregateMaintenanceUnsupported> {
    use AggregateMaintenanceAdmission::*;
    if matches!(
        value.value_type().temporal(),
        Some(TemporalType::TimeWithTimeZone(_) | TemporalType::TimestampWithTimeZone(_))
    ) || matches!(value.data_type(), DataType::Float32 | DataType::Float64)
    {
        return Ok(RequiresReproducibility(
            AggregateReproducibility::ExtremumRepresentative,
        ));
    }
    if value.value_type().temporal().is_some()
        || matches!(
            value.data_type(),
            DataType::Boolean
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Date32
                | DataType::Timestamp(..)
                | DataType::Decimal128(..)
                | DataType::Utf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::BinaryView
                | DataType::FixedSizeBinary(16)
        )
    {
        Ok(Supported)
    } else {
        Err(AggregateMaintenanceUnsupported::StateStorageDomain)
    }
}

/// The ordinary DECIMAL128 AVG owner accumulates in i128 and scales before
/// dividing. The group count is BIGINT. Check the worst legal same-sign sum
/// and its scaled magnitude so no partition or merge order can overflow it.
pub fn decimal_average_exact_for_all_counts(
    precision: u8,
    input_scale: i8,
    output_scale: i8,
) -> bool {
    decimal_average_exact_for_count(precision, input_scale, output_scale, i64::MAX)
}

pub fn decimal_average_exact_for_count(
    precision: u8,
    input_scale: i8,
    output_scale: i8,
    non_nulls: i64,
) -> bool {
    if non_nulls <= 0 {
        return non_nulls == 0;
    }
    let scale_delta = i32::from(output_scale) - i32::from(input_scale);
    // The ordinary rounding owner constructs the factor even when scaling
    // down, which never grows the magnitude.
    let Some(factor) = 10_i128.checked_pow(scale_delta.unsigned_abs()) else {
        return false;
    };
    let multiplier = if scale_delta > 0 { factor } else { 1 };
    10_i128
        .checked_pow(u32::from(precision))
        .and_then(|limit| (limit - 1).checked_mul(i128::from(non_nulls)))
        .and_then(|sum| sum.checked_mul(multiplier))
        .is_some()
}

/// Optimizer and maintenance meaning of a particular selected overload.
/// Lifecycle and state-format admission remain independent checks.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum AggregateSemantics {
    Count,
    DistinctCount,
    Sum,
    Average,
    And,
    Or,
    Min,
    Max,
    MinBy,
    MaxBy,
    ApproximateDistinct { input: SketchInput, explicit: bool },
    CountIf,
    Array,
    Map,
    MinTopN,
    MaxTopN,
    JsonGroupRepresentative,
    DistinctSum,
    DistinctAverage,
    VariantDistinctCount,
    BitwiseAnd,
    BitwiseOr,
    BitwiseXor,
    Checksum,
    Reduce,
    Histogram,
    MapUnion,
    Multimap,
    GeometricMean,
    Skewness,
    Kurtosis,
    RegressionSlope,
    RegressionIntercept,
    UnivariateMoment,
    BivariateMoment,
    ApproxSet,
    MergeHyperLogLog,
    QDigestAgg,
    MergeQDigest,
    NumericHistogram,
    TDigestAgg,
    MergeTDigest,
    MakeSetDigest,
    MergeSetDigest,
}

// Design: ADR-0364 (docs/adr/ADR-0364-preserve-grouping-before-pruning-aggregate-order.md)
impl AggregateSemantics {
    /// Whether the planner can discard validated argument ordering. This
    /// does not change window ordering, frame direction or DISTINCT keys.
    pub fn ignores_input_order(self) -> bool {
        matches!(
            self,
            Self::Count
                | Self::And
                | Self::Or
                | Self::Min
                | Self::Max
                | Self::MinBy
                | Self::MaxBy
                | Self::CountIf
                | Self::DistinctCount
                | Self::VariantDistinctCount
                | Self::BitwiseAnd
                | Self::BitwiseOr
                | Self::BitwiseXor
                | Self::Checksum
                | Self::Reduce
                | Self::Histogram
                | Self::MapUnion
                | Self::GeometricMean
                | Self::Skewness
                | Self::Kurtosis
                | Self::RegressionSlope
                | Self::RegressionIntercept
                | Self::UnivariateMoment
                | Self::BivariateMoment
                | Self::ApproxSet
                | Self::MergeHyperLogLog
                | Self::NumericHistogram
                | Self::TDigestAgg
                | Self::MergeTDigest
                | Self::MakeSetDigest
                | Self::MergeSetDigest
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum SketchInput {
    Unknown,
    Boolean,
    Hll,
}

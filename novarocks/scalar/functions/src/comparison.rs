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

//! Immutable six-operator comparison for already-materialized value domains with explicit logical identity.
//! This primitive has no instance state, registry lookup, coercion or memory grant.

use arrow_array::{types::*, *};
use arrow_schema::{DataType, IntervalUnit, TimeUnit};
use novarocks_scalar_types::{
    CharacterKind, CompileCheckpoints, CompileControlError, CompilePhase, ExpressionEffectContext,
    ExpressionEffects, FunctionValueType, NumberRef, PureCompileControl, ValueKind,
    ValueLogicalType, arrow_data_types_exact_observed,
};
use std::{cmp::Ordering, error::Error, fmt};

use crate::aggregate_scalar::ExtremaDirection;
use crate::arithmetic::SignedWidth;
use crate::kernel_control::{internal, invalid};
use crate::kernel_input::{EvaluationCheckpoints, validate_type_observed};
use crate::{EvaluatedArgument, KernelEvaluationControl, KernelFailure, ScopedExpressionEffects};

pub use novarocks_scalar_types::ComparisonOperator;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ComparisonPrepareError {
    Control(CompileControlError),
    Kernel(KernelFailure),
    Unsupported,
    TypeMismatch,
}
impl ComparisonPrepareError {
    pub fn control_error(&self) -> Option<CompileControlError> {
        match self {
            Self::Control(cause) | Self::Kernel(KernelFailure::CompileControl(cause)) => {
                Some(cause.clone())
            }
            Self::Kernel(KernelFailure::Cancelled) => Some(CompileControlError::Cancelled),
            Self::Kernel(KernelFailure::DeadlineExceeded) => {
                Some(CompileControlError::DeadlineExceeded)
            }
            Self::Kernel(KernelFailure::ResourceExhausted) => {
                Some(CompileControlError::ResourceExhausted)
            }
            _ => None,
        }
    }
}
impl fmt::Display for ComparisonPrepareError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Control(error) => error.fmt(f),
            Self::Kernel(error) => error.fmt(f),
            Self::Unsupported => {
                f.write_str("comparison requires an installed recipe for its exact logical domains")
            }
            Self::TypeMismatch => {
                f.write_str("comparison arguments differ in their frozen value domain")
            }
        }
    }
}
impl Error for ComparisonPrepareError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Control(error) => Some(error),
            Self::Kernel(error) => Some(error),
            _ => None,
        }
    }
}
impl From<CompileControlError> for ComparisonPrepareError {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}
impl From<novarocks_scalar_types::ValueTypeError> for ComparisonPrepareError {
    fn from(error: novarocks_scalar_types::ValueTypeError) -> Self {
        Self::Kernel(error.into())
    }
}

/// Ordinary scalar Arrow comparison, including floating-point total ordering
/// and bit equality. Authored UUID has the original unsigned 16-byte order;
/// authored LARGEINT uses signed i128 order decoded from big-endian bytes. Neither
/// identity is inferred from a carrier. Array equality is installed for one
/// layer of signed integer elements, including SQL UNKNOWN elements. Other
/// nested comparisons require their own admitted recipes.
/// The compiler retains this checked recipe against the actual expression use.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreparedComparisonRecipe {
    operator: ComparisonOperator,
    ieee_float_equality: bool,
    left: FunctionValueType,
    right: FunctionValueType,
    algorithm: Algorithm,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Algorithm {
    Flat(FlatLeaf),
    Number,
    IntegerArray {
        left: IntegerItem,
        right: IntegerItem,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct IntegerItem {
    width: Option<SignedWidth>,
    nullable: bool,
}

impl IntegerItem {
    fn prepare(array: &FunctionValueType) -> Option<Self> {
        let DataType::List(field) = array.data_type() else {
            return None;
        };
        let child = array.value_type().child_type_at(0)?;
        if array.logical_type() != ValueLogicalType::Physical
            || !matches!(child.kind(), ValueKind::Scalar(_))
        {
            return None;
        }
        let width = match field.data_type() {
            DataType::Null => None,
            carrier => Some(SignedWidth::from_carrier(carrier)?),
        };
        Some(Self {
            width,
            nullable: child.nullable(),
        })
    }

    fn read(self, array: &dyn Array, row: usize) -> Result<Option<i64>, KernelFailure> {
        match self.width {
            None => {
                cast::<NullArray>(array)?;
                Ok(None)
            }
            Some(_) if array.is_null(row) => {
                if !self.nullable {
                    return Err(invalid("non-null ARRAY item contains a reachable NULL"));
                }
                Ok(None)
            }
            Some(width) => width.read(array, row).map(Some),
        }
    }

    fn nullable(self) -> bool {
        self.nullable || self.width.is_none()
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FlatLeaf {
    Temporal(novarocks_scalar_types::TemporalType),
    Null,
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float16,
    Float32,
    Float64,
    Decimal32,
    Decimal64,
    Decimal128,
    Decimal256,
    Date32,
    Date64,
    Time32Second,
    Time32Millisecond,
    Time64Microsecond,
    Time64Nanosecond,
    TimestampSecond,
    TimestampMillisecond,
    TimestampMicrosecond,
    TimestampNanosecond,
    DurationSecond,
    DurationMillisecond,
    DurationMicrosecond,
    DurationNanosecond,
    IntervalYearMonth,
    IntervalDayTime,
    IntervalMonthDayNano,
    Utf8,
    Utf8View,
    Char,
    CharView,
    LargeUtf8,
    Binary,
    BinaryView,
    LargeBinary,
    FixedSizeBinary,
    LargeInt,
}
impl FlatLeaf {
    fn from_type(ty: &DataType) -> Option<Self> {
        Some(match ty {
            DataType::Null => Self::Null,
            DataType::Boolean => Self::Boolean,
            DataType::Int8 => Self::Int8,
            DataType::Int16 => Self::Int16,
            DataType::Int32 => Self::Int32,
            DataType::Int64 => Self::Int64,
            DataType::UInt8 => Self::UInt8,
            DataType::UInt16 => Self::UInt16,
            DataType::UInt32 => Self::UInt32,
            DataType::UInt64 => Self::UInt64,
            DataType::Float16 => Self::Float16,
            DataType::Float32 => Self::Float32,
            DataType::Float64 => Self::Float64,
            DataType::Decimal32(..) => Self::Decimal32,
            DataType::Decimal64(..) => Self::Decimal64,
            DataType::Decimal128(..) => Self::Decimal128,
            DataType::Decimal256(..) => Self::Decimal256,
            DataType::Date32 => Self::Date32,
            DataType::Date64 => Self::Date64,
            DataType::Time32(TimeUnit::Second) => Self::Time32Second,
            DataType::Time32(TimeUnit::Millisecond) => Self::Time32Millisecond,
            DataType::Time64(TimeUnit::Microsecond) => Self::Time64Microsecond,
            DataType::Time64(TimeUnit::Nanosecond) => Self::Time64Nanosecond,
            DataType::Timestamp(unit, _) => match unit {
                TimeUnit::Second => Self::TimestampSecond,
                TimeUnit::Millisecond => Self::TimestampMillisecond,
                TimeUnit::Microsecond => Self::TimestampMicrosecond,
                TimeUnit::Nanosecond => Self::TimestampNanosecond,
            },
            DataType::Duration(unit) => match unit {
                TimeUnit::Second => Self::DurationSecond,
                TimeUnit::Millisecond => Self::DurationMillisecond,
                TimeUnit::Microsecond => Self::DurationMicrosecond,
                TimeUnit::Nanosecond => Self::DurationNanosecond,
            },
            DataType::Interval(IntervalUnit::YearMonth) => Self::IntervalYearMonth,
            DataType::Interval(IntervalUnit::DayTime) => Self::IntervalDayTime,
            DataType::Interval(IntervalUnit::MonthDayNano) => Self::IntervalMonthDayNano,
            DataType::Utf8 => Self::Utf8,
            DataType::Utf8View => Self::Utf8View,
            DataType::LargeUtf8 => Self::LargeUtf8,
            DataType::Binary => Self::Binary,
            DataType::BinaryView => Self::BinaryView,
            DataType::LargeBinary => Self::LargeBinary,
            DataType::FixedSizeBinary(_) => Self::FixedSizeBinary,
            _ => return None,
        })
    }
}
impl PreparedComparisonRecipe {
    /// Whether this complete type can supply an operand to signed ARRAY equality.
    pub fn supports_array_equality_operand(value: &FunctionValueType) -> bool {
        IntegerItem::prepare(value).is_some()
    }

    pub fn try_new(
        operator: ComparisonOperator,
        left: &FunctionValueType,
        right: &FunctionValueType,
        control: &dyn PureCompileControl,
    ) -> Result<Self, ComparisonPrepareError> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
        let result = (|| {
            validate_type_observed(left, &mut work).map_err(ComparisonPrepareError::Kernel)?;
            validate_type_observed(right, &mut work).map_err(ComparisonPrepareError::Kernel)?;
            if left.logical_type() != right.logical_type() {
                return Err(ComparisonPrepareError::TypeMismatch);
            }
            let allowed = match left.logical_type() {
                ValueLogicalType::Physical => true,
                ValueLogicalType::Number => {
                    left.data_type() == &DataType::LargeBinary
                        && right.data_type() == &DataType::LargeBinary
                }
                ValueLogicalType::LargeInt | ValueLogicalType::Uuid => {
                    left.data_type() == &DataType::FixedSizeBinary(16)
                        && right.data_type() == &DataType::FixedSizeBinary(16)
                }
                _ => false,
            };
            if !allowed {
                return Err(ComparisonPrepareError::Unsupported);
            }
            if matches!(operator, ComparisonOperator::Eq | ComparisonOperator::Ne)
                && matches!(left.data_type(), DataType::List(_))
                && matches!(right.data_type(), DataType::List(_))
            {
                let left_item =
                    IntegerItem::prepare(left).ok_or(ComparisonPrepareError::Unsupported)?;
                let right_item =
                    IntegerItem::prepare(right).ok_or(ComparisonPrepareError::Unsupported)?;
                work.step()?;
                return Ok(Self {
                    operator,
                    ieee_float_equality: false,
                    left: left.clone(),
                    right: right.clone(),
                    algorithm: Algorithm::IntegerArray {
                        left: left_item,
                        right: right_item,
                    },
                });
            }
            let temporal = left.value_type().temporal();
            if temporal != right.value_type().temporal() {
                return Err(ComparisonPrepareError::TypeMismatch);
            }
            let character = char_declaration(left);
            if character != char_declaration(right) {
                return Err(ComparisonPrepareError::TypeMismatch);
            }
            let leaf = if let Some(declaration) = temporal {
                FlatLeaf::Temporal(declaration)
            } else if character.is_some() {
                match left.data_type() {
                    DataType::Utf8 => FlatLeaf::Char,
                    DataType::Utf8View => FlatLeaf::CharView,
                    _ => return Err(ComparisonPrepareError::Unsupported),
                }
            } else if left.logical_type() == ValueLogicalType::LargeInt {
                FlatLeaf::LargeInt
            } else {
                FlatLeaf::from_type(left.data_type()).ok_or(ComparisonPrepareError::Unsupported)?
            };
            if !arrow_data_types_exact_observed::<ComparisonPrepareError>(
                left.data_type(),
                right.data_type(),
                || work.step().map_err(Into::into),
            )? {
                return Err(ComparisonPrepareError::TypeMismatch);
            }
            work.step()?;
            // Only flat types remain; timestamp timezone backing is Arc-shared.
            work.flush()?;
            let prepared = Self {
                operator,
                ieee_float_equality: false,
                left: left.clone(),
                right: right.clone(),
                algorithm: if left.logical_type() == ValueLogicalType::Number {
                    Algorithm::Number
                } else {
                    Algorithm::Flat(leaf)
                },
            };
            work.step()?;
            Ok(prepared)
        })();
        if result
            .as_ref()
            .err()
            .is_some_and(|error| error.control_error().is_some())
        {
            return result;
        }
        work.finish()?;
        result
    }
    pub fn try_new_ieee_float_equality(
        left: &FunctionValueType,
        right: &FunctionValueType,
        control: &dyn PureCompileControl,
    ) -> Result<Self, ComparisonPrepareError> {
        let mut recipe = Self::try_new(ComparisonOperator::Eq, left, right, control)?;
        if left.logical_type() != ValueLogicalType::Physical
            || !matches!(
                recipe.algorithm,
                Algorithm::Flat(FlatLeaf::Float32 | FlatLeaf::Float64)
            )
        {
            return Err(ComparisonPrepareError::Unsupported);
        }
        recipe.ieee_float_equality = true;
        Ok(recipe)
    }

    pub fn operator(&self) -> ComparisonOperator {
        self.operator
    }
    pub fn left_type(&self) -> &FunctionValueType {
        &self.left
    }
    pub fn right_type(&self) -> &FunctionValueType {
        &self.right
    }
    pub fn nullable_result(&self) -> bool {
        self.left.nullable()
            || self.right.nullable()
            || match self.algorithm {
                Algorithm::Flat(leaf) => leaf == FlatLeaf::Null,
                Algorithm::Number => false,
                Algorithm::IntegerArray { left, right } => left.nullable() || right.nullable(),
            }
    }
    /// Only an admitted ordinary comparison recipe supplies its own pure summary.
    pub fn own_effects(&self, context: ExpressionEffectContext) -> ScopedExpressionEffects {
        ScopedExpressionEffects::primitive(context, self.static_own_effects())
    }

    pub fn static_own_effects(&self) -> ExpressionEffects {
        ExpressionEffects::PURE_VALUE
    }

    /// The host supplies an actual required row and excludes inherited errors.
    /// This verifies only these two addresses, never scans a whole Selection.
    /// The caller flushes its own pending work before entering this scope.
    pub fn compare_rows(
        &self,
        left: EvaluatedArgument<'_>,
        left_ordinal: usize,
        left_batch_row: usize,
        right: EvaluatedArgument<'_>,
        right_ordinal: usize,
        right_batch_row: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Option<bool>, KernelFailure> {
        control.checkpoint(0)?;
        let mut work = EvaluationCheckpoints::new(control);
        let result = (|| {
            let l = checked_row(left, left_ordinal, left_batch_row, &self.left, &mut work)?;
            let r = checked_row(
                right,
                right_ordinal,
                right_batch_row,
                &self.right,
                &mut work,
            )?;
            let la = left.array();
            let ra = right.array();
            // Check both operands before a successful SQL NULL can short-circuit.
            if self.algorithm != Algorithm::Flat(FlatLeaf::Null)
                && (la.is_null(l) && !self.left.nullable()
                    || ra.is_null(r) && !self.right.nullable())
            {
                return Err(invalid(
                    "non-null comparison argument contains a selected NULL",
                ));
            }
            work.step()?;
            self.compare_values(la.as_ref(), l, ra.as_ref(), r, &mut work)
        })();
        if result.as_ref().is_err_and(KernelFailure::is_interruption) {
            return result;
        }
        work.finish()?;
        result
    }

    fn compare_values(
        &self,
        left: &dyn Array,
        l: usize,
        right: &dyn Array,
        r: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Option<bool>, KernelFailure> {
        let leaf = match self.algorithm {
            Algorithm::Flat(leaf) => leaf,
            Algorithm::Number => {
                return compare_number(self.operator, left, l, right, r, work);
            }
            Algorithm::IntegerArray {
                left: left_item,
                right: right_item,
            } => {
                let left = cast::<ListArray>(left)?;
                let right = cast::<ListArray>(right)?;
                if left.is_null(l) || right.is_null(r) {
                    return Ok(None);
                }
                let left_offsets = left.value_offsets();
                let right_offsets = right.value_offsets();
                let left_range = left_offsets[l] as usize..left_offsets[l + 1] as usize;
                let right_range = right_offsets[r] as usize..right_offsets[r + 1] as usize;
                let equal = self.operator == ComparisonOperator::Eq;
                if left_range.len() != right_range.len() {
                    return Ok(Some(!equal));
                }
                let mut unknown = false;
                for (l, r) in left_range.zip(right_range) {
                    work.step()?;
                    match (
                        left_item.read(left.values().as_ref(), l)?,
                        right_item.read(right.values().as_ref(), r)?,
                    ) {
                        (Some(left), Some(right)) if left != right => return Ok(Some(!equal)),
                        (Some(_), Some(_)) => {}
                        _ => unknown = true,
                    }
                }
                return Ok((!unknown).then_some(equal));
            }
        };
        if let (true, FlatLeaf::Float32 | FlatLeaf::Float64) = (self.ieee_float_equality, leaf) {
            return if leaf == FlatLeaf::Float32 {
                ieee_float_eq::<Float32Type>(left, l, right, r, work)
            } else {
                ieee_float_eq::<Float64Type>(left, l, right, r, work)
            };
        }
        compare_flat(
            leaf,
            (left, l),
            (right, r),
            (self.left.nullable(), self.right.nullable()),
            FlatOrderPolicy::Operator(self.operator),
            work,
        )
        .map(|order| order.map(|order| self.operator.apply(order)))
    }
}

#[derive(Clone, Copy)]
enum FlatOrderPolicy {
    Operator(ComparisonOperator),
    Extrema(ExtremaDirection),
}

impl FlatOrderPolicy {
    fn compare_float<T: ArrowNativeTypeOp>(
        self,
        left: T,
        right: T,
        as_f64: impl Fn(T) -> f64,
    ) -> Ordering {
        match self {
            Self::Operator(_) => left.compare(right),
            Self::Extrema(direction) => direction.compare_float(as_f64(left), as_f64(right)),
        }
    }
}

fn compare_flat(
    leaf: FlatLeaf,
    (left, l): (&dyn Array, usize),
    (right, r): (&dyn Array, usize),
    nullable: (bool, bool),
    policy: FlatOrderPolicy,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Option<Ordering>, KernelFailure> {
    macro_rules! p {
        ($ty:ty) => {
            primitive_order::<$ty>(left, l, right, r, |left, right| left.compare(right), work)
        };
    }
    macro_rules! b {
        ($ty:ty, $bytes:expr) => {{
            let left = cast::<$ty>(left)?;
            let right = cast::<$ty>(right)?;
            if left.is_null(l) || right.is_null(r) {
                Ok(None)
            } else {
                let bytes: fn(&$ty, usize) -> &[u8] = $bytes;
                let left = bytes(left, l);
                let right = bytes(right, r);
                let order =
                    if matches!(policy, FlatOrderPolicy::Operator(op) if !op.is_ordering()) && left.len() != right.len() {
                        work.step()?;
                        left.len().cmp(&right.len())
                    } else {
                        byte_order(left, right, matches!(leaf, FlatLeaf::Char | FlatLeaf::CharView), work)?
                    };
                Ok(Some(order))
            }
        }};
    }
    match leaf {
        FlatLeaf::Temporal(declaration) => {
            use novarocks_value_arrays::decode::PreparedTemporalArray;
            let left = PreparedTemporalArray::bind(declaration, left, nullable.0)
                .and_then(|values| values.relation_key(l))
                .map_err(|error| internal(&error.to_string()))?;
            let right = PreparedTemporalArray::bind(declaration, right, nullable.1)
                .and_then(|values| values.relation_key(r))
                .map_err(|error| internal(&error.to_string()))?;
            work.step()?;
            Ok(left.zip(right).map(|(left, right)| left.cmp(&right)))
        }
        FlatLeaf::Null => {
            cast::<NullArray>(left)?;
            cast::<NullArray>(right)?;
            Ok(None)
        }
        FlatLeaf::Boolean => {
            let left = cast::<BooleanArray>(left)?;
            let right = cast::<BooleanArray>(right)?;
            if left.is_null(l) || right.is_null(r) {
                Ok(None)
            } else {
                let order = left.value(l).cmp(&right.value(r));
                work.step()?;
                Ok(Some(order))
            }
        }
        FlatLeaf::Int8 => p!(Int8Type),
        FlatLeaf::Int16 => p!(Int16Type),
        FlatLeaf::Int32 => p!(Int32Type),
        FlatLeaf::Int64 => p!(Int64Type),
        FlatLeaf::UInt8 => p!(UInt8Type),
        FlatLeaf::UInt16 => p!(UInt16Type),
        FlatLeaf::UInt32 => p!(UInt32Type),
        FlatLeaf::UInt64 => p!(UInt64Type),
        FlatLeaf::Float16 => primitive_order::<Float16Type>(
            left,
            l,
            right,
            r,
            |left, right| policy.compare_float(left, right, |value| value.to_f64()),
            work,
        ),
        FlatLeaf::Float32 => primitive_order::<Float32Type>(
            left,
            l,
            right,
            r,
            |left, right| policy.compare_float(left, right, f64::from),
            work,
        ),
        FlatLeaf::Float64 => primitive_order::<Float64Type>(
            left,
            l,
            right,
            r,
            |left, right| policy.compare_float(left, right, |value| value),
            work,
        ),
        FlatLeaf::Decimal32 => p!(Decimal32Type),
        FlatLeaf::Decimal64 => p!(Decimal64Type),
        FlatLeaf::Decimal128 => p!(Decimal128Type),
        FlatLeaf::Decimal256 => p!(Decimal256Type),
        FlatLeaf::Date32 => p!(Date32Type),
        FlatLeaf::Date64 => p!(Date64Type),
        FlatLeaf::Time32Second => p!(Time32SecondType),
        FlatLeaf::Time32Millisecond => p!(Time32MillisecondType),
        FlatLeaf::Time64Microsecond => p!(Time64MicrosecondType),
        FlatLeaf::Time64Nanosecond => p!(Time64NanosecondType),
        FlatLeaf::TimestampSecond => p!(TimestampSecondType),
        FlatLeaf::TimestampMillisecond => p!(TimestampMillisecondType),
        FlatLeaf::TimestampMicrosecond => p!(TimestampMicrosecondType),
        FlatLeaf::TimestampNanosecond => p!(TimestampNanosecondType),
        FlatLeaf::DurationSecond => p!(DurationSecondType),
        FlatLeaf::DurationMillisecond => p!(DurationMillisecondType),
        FlatLeaf::DurationMicrosecond => p!(DurationMicrosecondType),
        FlatLeaf::DurationNanosecond => p!(DurationNanosecondType),
        FlatLeaf::IntervalYearMonth => p!(IntervalYearMonthType),
        FlatLeaf::IntervalDayTime => p!(IntervalDayTimeType),
        FlatLeaf::IntervalMonthDayNano => p!(IntervalMonthDayNanoType),
        FlatLeaf::Utf8 | FlatLeaf::Char => b!(StringArray, |a, i| a.value(i).as_bytes()),
        FlatLeaf::Utf8View | FlatLeaf::CharView => {
            b!(StringViewArray, |a, i| a.value(i).as_bytes())
        }
        FlatLeaf::LargeUtf8 => b!(LargeStringArray, |a, i| a.value(i).as_bytes()),
        FlatLeaf::Binary => b!(BinaryArray, |a, i| a.value(i)),
        FlatLeaf::BinaryView => b!(BinaryViewArray, |a, i| a.value(i)),
        FlatLeaf::LargeBinary => b!(LargeBinaryArray, |a, i| a.value(i)),
        FlatLeaf::FixedSizeBinary => b!(FixedSizeBinaryArray, |a, i| a.value(i)),
        FlatLeaf::LargeInt => {
            let left = cast::<FixedSizeBinaryArray>(left)?;
            let right = cast::<FixedSizeBinaryArray>(right)?;
            if left.is_null(l) || right.is_null(r) {
                Ok(None)
            } else {
                let l = i128::from_be_bytes(
                    left.value(l)
                        .try_into()
                        .map_err(|_| internal("LARGEINT comparison value is not sixteen bytes"))?,
                );
                let r = i128::from_be_bytes(
                    right
                        .value(r)
                        .try_into()
                        .map_err(|_| internal("LARGEINT comparison value is not sixteen bytes"))?,
                );
                let result = l.cmp(&r);
                work.step()?;
                Ok(Some(result))
            }
        }
    }
}

fn compare_number(
    operator: ComparisonOperator,
    left: &dyn Array,
    l: usize,
    right: &dyn Array,
    r: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Option<bool>, KernelFailure> {
    let left = cast::<LargeBinaryArray>(left)?;
    let right = cast::<LargeBinaryArray>(right)?;
    if left.is_null(l) || right.is_null(r) {
        return Ok(None);
    }
    let left = NumberRef::decode(left.value(l)).map_err(|cause| internal(&cause.to_string()))?;
    let right = NumberRef::decode(right.value(r)).map_err(|cause| internal(&cause.to_string()))?;
    work.step()?;
    let success = match operator {
        ComparisonOperator::Eq => left.sql_equal(right),
        ComparisonOperator::Ne => !left.sql_equal(right),
        ordering => left
            .sql_compare(right)
            .is_some_and(|actual| ordering.apply(actual)),
    };
    Ok(Some(success))
}

fn cast<T: Array + 'static>(array: &dyn Array) -> Result<&T, KernelFailure> {
    array
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| internal("exact comparison carrier cannot be downcast"))
}
fn primitive_order<T: ArrowPrimitiveType>(
    left: &dyn Array,
    l: usize,
    right: &dyn Array,
    r: usize,
    compare: impl FnOnce(T::Native, T::Native) -> Ordering,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Option<Ordering>, KernelFailure> {
    let left = cast::<PrimitiveArray<T>>(left)?;
    let right = cast::<PrimitiveArray<T>>(right)?;
    if left.is_null(l) || right.is_null(r) {
        return Ok(None);
    }
    let order = compare(left.value(l), right.value(r));
    work.step()?;
    Ok(Some(order))
}
pub(crate) fn ieee_float_comparison<T: PartialOrd>(
    operator: ComparisonOperator,
    left: T,
    right: T,
) -> bool {
    left.partial_cmp(&right)
        .map_or(operator == ComparisonOperator::Ne, |ordering| {
            operator.apply(ordering)
        })
}

fn ieee_float_eq<T: ArrowPrimitiveType>(
    left: &dyn Array,
    l: usize,
    right: &dyn Array,
    r: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Option<bool>, KernelFailure>
where
    T::Native: PartialOrd,
{
    let left = cast::<PrimitiveArray<T>>(left)?;
    let right = cast::<PrimitiveArray<T>>(right)?;
    if left.is_null(l) || right.is_null(r) {
        return Ok(None);
    }
    let matches = ieee_float_comparison(ComparisonOperator::Eq, left.value(l), right.value(r));
    work.step()?;
    Ok(Some(matches))
}

fn equal_bytes(
    left: &[u8],
    right: &[u8],
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<bool, KernelFailure> {
    compare_bytes(ComparisonOperator::Eq, left, right, false, work)
}
fn compare_bytes(
    operator: ComparisonOperator,
    left: &[u8],
    right: &[u8],
    pad_char: bool,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<bool, KernelFailure> {
    if !operator.is_ordering() && left.len() != right.len() {
        work.step()?;
        return Ok(operator == ComparisonOperator::Ne);
    }
    byte_order(left, right, pad_char, work).map(|order| operator.apply(order))
}

fn byte_order(
    left: &[u8],
    right: &[u8],
    pad_char: bool,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Ordering, KernelFailure> {
    byte_order_with(left, right, pad_char, || work.step())
}

fn byte_order_with(
    left: &[u8],
    right: &[u8],
    pad_char: bool,
    mut step: impl FnMut() -> Result<(), KernelFailure>,
) -> Result<Ordering, KernelFailure> {
    for (left, right) in left.iter().zip(right) {
        let ordering = left.cmp(right);
        step()?;
        if ordering != Ordering::Equal {
            return Ok(ordering);
        }
    }
    let length_order = left.len().cmp(&right.len());
    if pad_char && length_order != Ordering::Equal {
        let (shorter, longer) = if length_order == Ordering::Less {
            (left, right)
        } else {
            (right, left)
        };
        for &byte in &longer[shorter.len()..] {
            let ordering = b' '.cmp(&byte);
            step()?;
            if ordering != Ordering::Equal {
                return Ok(if length_order == Ordering::Less {
                    ordering
                } else {
                    ordering.reverse()
                });
            }
        }
        return Ok(Ordering::Equal);
    }
    step()?;
    Ok(length_order)
}

fn char_declaration(ty: &FunctionValueType) -> Option<novarocks_scalar_types::CharacterType> {
    match ty.value_type().kind() {
        ValueKind::BoundedCharacter(ty) if ty.kind() == CharacterKind::Char => Some(*ty),
        _ => None,
    }
}

fn flat_type_matches(
    expected: &DataType,
    actual: &DataType,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<bool, KernelFailure> {
    // Timezone labels are bounded by the preparation owner but still observed
    // byte by byte when their Arc backing is not shared.
    if let (DataType::Timestamp(eu, ez), DataType::Timestamp(au, az)) = (expected, actual) {
        if eu != au {
            work.step()?;
            return Ok(false);
        }
        match (ez, az) {
            (None, None) => Ok(true),
            (Some(e), Some(a)) => equal_bytes(e.as_bytes(), a.as_bytes(), work),
            _ => Ok(false),
        }
    } else {
        let same = expected == actual;
        work.step()?;
        Ok(same)
    }
}
fn checked_row(
    argument: EvaluatedArgument<'_>,
    ordinal: usize,
    batch_row: usize,
    expected: &FunctionValueType,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<usize, KernelFailure> {
    check_carrier(argument, expected, work)?;
    checked_address(argument, ordinal, batch_row, work)
}

fn check_carrier(
    argument: EvaluatedArgument<'_>,
    expected: &FunctionValueType,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    if let Some(value) = argument.constant_value() {
        let ty = value.value_type();
        if ty.logical_type() != expected.logical_type() || (ty.nullable() && !expected.nullable()) {
            return Err(invalid(
                "comparison constant differs from its frozen value type",
            ));
        }
    }
    if !flat_type_matches(expected.data_type(), argument.array().data_type(), work)? {
        return Err(invalid(
            "comparison argument differs from its frozen flat carrier",
        ));
    }
    Ok(())
}

fn checked_address(
    argument: EvaluatedArgument<'_>,
    ordinal: usize,
    batch_row: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<usize, KernelFailure> {
    match argument {
        EvaluatedArgument::Scalar(array) if array.len() != 1 => {
            return Err(invalid("comparison scalar has invalid cardinality"));
        }
        EvaluatedArgument::ConstantView(value) if !value.has_original_shape() => {
            return Err(invalid(
                "comparison canonical constant has a foreign scalar address",
            ));
        }
        EvaluatedArgument::SelectedColumn(values)
            if values.selection().row(ordinal) != Some(batch_row) =>
        {
            return Err(invalid(
                "comparison compact address differs from its actual selection",
            ));
        }
        _ => {}
    }
    let row = argument.value_row(ordinal, batch_row);
    if row >= argument.array().len() {
        return Err(invalid("comparison selected address is outside its array"));
    }
    work.step()?;
    Ok(row)
}

mod composite;
pub use composite::{
    ComparisonAllocator, ComparisonKeyScope, CompositeComparisonResult,
    PreparedCompositeComparisonRecipe,
};

mod nullsafe;
pub use nullsafe::PreparedNullSafeComparisonRecipe;

mod extrema;
pub use extrema::ExtremaOrder;

mod operator;
pub use operator::PreparedOperatorComparison;
pub(crate) use operator::{BoundOperatorComparison, comparison_recipe};

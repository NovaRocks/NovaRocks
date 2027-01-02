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

//! Immutable selected casts for exact Physical numeric and unzoned timestamp domains.
//! The caller retains original policies and full types; this recipe performs no
//! registry lookup, coercion or memory admission. Temporal Arrow casts retain
//! the original allocation body, bounded to one already selected row.

use crate::kernel_control::{internal, invalid};
use crate::kernel_input::{EvaluationCheckpoints, logical_is_null, validate_type_observed};
use crate::{
    EvaluatedArgument, KernelEvaluationControl, KernelFailure, RowDataError,
    ScopedExpressionEffects,
};
use arrow_array::{
    Array, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Decimal256Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow_cast::cast::{cast_num_to_bool, num_cast};
use arrow_schema::{DataType, TimeUnit};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, DecimalOverflowPolicy,
    ExpressionEffectContext, ExpressionEffects, FunctionValueType, PureCompileControl,
    TrinoCastMode, ValueLogicalType,
};
use std::{error::Error, fmt};

#[path = "cast_calendar.rs"]
mod calendar;

mod f3_scalar;
pub(crate) use f3_scalar::decimal_integral_coefficient;

mod f3_array;
mod ip_address;

pub(crate) mod array_json;
mod array_mode;
mod array_text;
mod json_input;
mod json_mode;
mod layout;
mod number;

/// Cast the actual typed scalar reached by a SQL/JSON value operation.
/// The caller owns ON ERROR, so ordinary cast Data is returned separately.
pub(crate) fn json_path_fixed_cast(
    value: crate::json_value::Scalar<'_>,
    target: &FunctionValueType,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Option<CastRowResult>, KernelFailure> {
    use json_mode::Target;
    let target = match target.value_type().kind() {
        novarocks_scalar_types::ValueKind::Scalar(DataType::Boolean) => Target::Boolean,
        novarocks_scalar_types::ValueKind::Scalar(DataType::Date32) => Target::Date,
        novarocks_scalar_types::ValueKind::Temporal(
            novarocks_scalar_types::TemporalType::Time(precision),
        ) => Target::Time(*precision),
        kind => match trino::Numeric::from_kind(kind) {
            Some(number) => Target::Numeric(number),
            None => return Err(internal("SQL/JSON VALUE selected a foreign cast target")),
        },
    };
    match json_mode::fixed_value(value, target, work) {
        Ok(value) => Ok(Some(value)),
        Err(trino::ConversionFailure::Outer(error)) => Err(error),
        Err(_) => Ok(None),
    }
}

pub(crate) mod map_mode;
mod round_cast_text;
mod row_mode;
#[path = "cast/selected.rs"]
mod selected;
mod trino;
pub(crate) use trino::{json_path_double_text, parse_double_text};
pub use trino::{parse_java_double, parse_java_real};
mod trino_array_leaf;
mod trino_float_text;
mod trino_temporal;
mod variant_mode;
pub use trino_array_leaf::{
    FloatWidth as TrinoFloatWidth, decimal_to_float_bits as trino_decimal_to_float_bits,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CastOperation {
    Carrier,
    Time,
    TimeFromDatetime,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CastPrepareError {
    Control(CompileControlError),
    Kernel(KernelFailure),
    Unsupported,
    Illegal,
    TypeMismatch,
}
impl CastPrepareError {
    pub fn control_error(&self) -> Option<CompileControlError> {
        match self {
            Self::Control(error) | Self::Kernel(KernelFailure::CompileControl(error)) => {
                Some(error.clone())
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
impl From<CompileControlError> for CastPrepareError {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}
impl fmt::Display for CastPrepareError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Control(error) => error.fmt(f),
            Self::Kernel(error) => error.fmt(f),
            Self::Unsupported => {
                f.write_str("cast requires an implemented exact Physical scalar domain")
            }
            Self::Illegal => f.write_str("source and target have no legal Trino conversion"),
            Self::TypeMismatch => {
                f.write_str("cast result violates its frozen successful-NULL contract")
            }
        }
    }
}
impl Error for CastPrepareError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Control(error) => Some(error),
            Self::Kernel(error) => Some(error),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
enum SignedWidth {
    I8,
    I16,
    I32,
    I64,
}
impl SignedWidth {
    fn from_type(ty: &DataType) -> Option<Self> {
        match ty {
            DataType::Int8 => Some(Self::I8),
            DataType::Int16 => Some(Self::I16),
            DataType::Int32 => Some(Self::I32),
            DataType::Int64 => Some(Self::I64),
            _ => None,
        }
    }
    fn validate(self, array: &dyn Array) -> bool {
        match self {
            Self::I8 => array.as_any().is::<Int8Array>(),
            Self::I16 => array.as_any().is::<Int16Array>(),
            Self::I32 => array.as_any().is::<Int32Array>(),
            Self::I64 => array.as_any().is::<Int64Array>(),
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
enum UnsignedWidth {
    U8,
    U16,
    U32,
    U64,
}
impl UnsignedWidth {
    fn from_type(ty: &DataType) -> Option<Self> {
        match ty {
            DataType::UInt8 => Some(Self::U8),
            DataType::UInt16 => Some(Self::U16),
            DataType::UInt32 => Some(Self::U32),
            DataType::UInt64 => Some(Self::U64),
            _ => None,
        }
    }
    fn validate(self, array: &dyn Array) -> bool {
        match self {
            Self::U8 => array.as_any().is::<UInt8Array>(),
            Self::U16 => array.as_any().is::<UInt16Array>(),
            Self::U32 => array.as_any().is::<UInt32Array>(),
            Self::U64 => array.as_any().is::<UInt64Array>(),
        }
    }
}

/// Whether an exact primitive signed integer cast can return successful NULL.
/// This policy-independent fact covers only signed narrowing; false outside
/// that domain does not declare a cast supported or safe from other failures.
pub fn signed_integer_cast_can_produce_null(source: &DataType, target: &DataType) -> bool {
    match (
        SignedWidth::from_type(source),
        SignedWidth::from_type(target),
    ) {
        (Some(source), Some(target)) => target < source,
        _ => false,
    }
}

/// Successful-NULL obligations of exact primitive carrier casts. This is a
/// static semantic fact, not an installed runtime capability whitelist.
pub fn carrier_cast_can_produce_null(source: &DataType, target: &DataType, allow: bool) -> bool {
    if let Some(body) = f3_scalar::profile(source, target) {
        return body.can_produce_null(source, DecimalOverflowPolicy::OutputNull, allow);
    }
    if source != target && f3_array::arrow_profile(source, target) {
        return f3_array::can_produce_null(source, target);
    }
    if matches!(
        source,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) && target == &DataType::Time64(TimeUnit::Microsecond)
    {
        return true;
    }
    if target == &DataType::Time64(TimeUnit::Microsecond)
        && crate::time_calendar_cast::can_produce_null(source)
    {
        return true;
    }
    if target == &DataType::Float32
        && matches!(source, DataType::Decimal128(_, scale) if *scale < 0)
    {
        return true;
    }
    if matches!(source, DataType::Float32 | DataType::Float64)
        && matches!(target, DataType::Decimal128(..))
    {
        return true;
    }
    if source == &DataType::Binary && target == &DataType::Utf8 {
        return true;
    }
    // These original arena branches reject invalid/nonfinite literals even with false ALLOW.
    if target == &DataType::Date32 && matches!(source, DataType::Float32 | DataType::Float64) {
        return false;
    }
    if matches!(target, DataType::Date32 | DataType::Timestamp(_, None))
        && !matches!(source, DataType::Date32 | DataType::Timestamp(_, _))
        && Source::from_type(source).is_some()
    {
        return true;
    }
    if source == &DataType::Utf8
        && (SignedWidth::from_type(target).is_some() || target == &DataType::Boolean)
    {
        return true;
    }
    let integer = |ty: &DataType| match ty {
        DataType::Int8 => Some((true, 8)),
        DataType::Int16 => Some((true, 16)),
        DataType::Int32 => Some((true, 32)),
        DataType::Int64 => Some((true, 64)),
        DataType::UInt8 => Some((false, 8)),
        DataType::UInt16 => Some((false, 16)),
        DataType::UInt32 => Some((false, 32)),
        DataType::UInt64 => Some((false, 64)),
        _ => None,
    };
    if let (DataType::Timestamp(source, None), DataType::Timestamp(target, None)) = (source, target)
    {
        return matches!(
            (source, target),
            (
                TimeUnit::Second,
                TimeUnit::Millisecond | TimeUnit::Microsecond | TimeUnit::Nanosecond
            ) | (
                TimeUnit::Millisecond,
                TimeUnit::Microsecond | TimeUnit::Nanosecond
            )
        );
    }
    match (integer(source), integer(target)) {
        (Some((true, _)), Some((true, _))) => signed_integer_cast_can_produce_null(source, target),
        (Some((true, _)), Some((false, _))) => true,
        (Some((false, source)), Some((true, target))) => target <= source,
        (Some((_, source)), Some((_, target))) => target < source,
        (_, Some(_)) if matches!(source, DataType::Float32 | DataType::Float64) => !allow,
        _ => false,
    }
}

/// Exact successful-NULL fact with the original frozen Decimal overflow policy.
/// Other cast domains retain their original existing author unchanged.
pub fn carrier_cast_can_produce_null_with_policy(
    source: &DataType,
    target: &DataType,
    policy: DecimalOverflowPolicy,
    allow: bool,
) -> bool {
    if let Some(body) = f3_scalar::profile(source, target) {
        return body.can_produce_null(source, policy, allow);
    }
    if source != target && f3_array::arrow_profile(source, target) {
        return f3_array::can_produce_null(source, target);
    }
    if matches!(
        source,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    ) && matches!(target, DataType::Decimal128(..))
    {
        return crate::integral_decimal128::can_produce_null(source, target, policy);
    }
    if matches!(source, DataType::Decimal128(..)) && matches!(target, DataType::Decimal128(..)) {
        return crate::decimal128_rescale::can_produce_null(policy, allow);
    }
    carrier_cast_can_produce_null(source, target, allow)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Source {
    Date32,
    Utf8,
    Boolean,
    Signed(SignedWidth),
    Unsigned(UnsignedWidth),
    F32,
    F64,
    Timestamp(TimeUnit),
}
impl Source {
    fn from_type(ty: &DataType) -> Option<Self> {
        SignedWidth::from_type(ty)
            .map(Self::Signed)
            .or_else(|| UnsignedWidth::from_type(ty).map(Self::Unsigned))
            .or(match ty {
                DataType::Date32 => Some(Self::Date32),
                DataType::Utf8 => Some(Self::Utf8),
                DataType::Boolean => Some(Self::Boolean),
                DataType::Float32 => Some(Self::F32),
                DataType::Float64 => Some(Self::F64),
                DataType::Timestamp(unit, None) => Some(Self::Timestamp(*unit)),
                _ => None,
            })
    }
    fn validate(self, array: &dyn Array) -> bool {
        match self {
            Self::Date32 => array.as_any().is::<Date32Array>(),
            Self::Utf8 => array.as_any().is::<StringArray>(),
            Self::Boolean => array.as_any().is::<BooleanArray>(),
            Self::Signed(width) => width.validate(array),
            Self::Unsigned(width) => width.validate(array),
            Self::F32 => array.as_any().is::<Float32Array>(),
            Self::F64 => array.as_any().is::<Float64Array>(),
            Self::Timestamp(unit) => match unit {
                TimeUnit::Second => array.as_any().is::<TimestampSecondArray>(),
                TimeUnit::Millisecond => array.as_any().is::<TimestampMillisecondArray>(),
                TimeUnit::Microsecond => array.as_any().is::<TimestampMicrosecondArray>(),
                TimeUnit::Nanosecond => array.as_any().is::<TimestampNanosecondArray>(),
            },
        }
    }
    const fn is_float(self) -> bool {
        matches!(self, Self::F32 | Self::F64)
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Target {
    Boolean,
    Signed(SignedWidth),
    Unsigned(UnsignedWidth),
    F32,
    F64,
    Timestamp(TimeUnit),
}
impl Target {
    fn from_type(ty: &DataType) -> Option<Self> {
        SignedWidth::from_type(ty)
            .map(Self::Signed)
            .or_else(|| UnsignedWidth::from_type(ty).map(Self::Unsigned))
            .or(match ty {
                DataType::Boolean => Some(Self::Boolean),
                DataType::Float32 => Some(Self::F32),
                DataType::Float64 => Some(Self::F64),
                DataType::Timestamp(unit, None) => Some(Self::Timestamp(*unit)),
                _ => None,
            })
    }
}

/// Integer range failures are successful NULLs. Floating-to-integer failures
/// use the original ALLOW policy independently of the decimal overflow policy.
#[derive(Clone, Debug, PartialEq)]
pub enum CastRowResult {
    Null,
    Boolean(bool),
    Signed(i64),
    Unsigned(u64),
    Float32(f32),
    Float64(f64),
    Decimal128(i128),
    Timestamp(i64),
    Text(String),
    Bytes16([u8; 16]),
    VariantFixed([u8; 14], u8),
    RowError(RowDataError),
}

/// Exact decimal carrier admission, independent from general carrier conversions.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DecimalTextSource {
    Decimal128,
    Decimal256,
}
impl DecimalTextSource {
    fn validate(self, array: &dyn Array) -> bool {
        match self {
            Self::Decimal128 => array.as_any().is::<Decimal128Array>(),
            Self::Decimal256 => array.as_any().is::<Decimal256Array>(),
        }
    }
}

/// Admission envelope for the original scalar VARCHAR conversion. Text and
/// JSON CAST may copy the actual input bytes. numeric/temporal text,
/// UUIDs, and JSON numeric normalization retain only bounded formatting scratch.
pub(crate) fn varchar_row_temporary_extent(
    source: &arrow_array::ArrayRef,
    row: usize,
) -> Result<usize, KernelFailure> {
    const FIXED_FORMATTING_SCRATCH: usize = 1024;
    let variable = source
        .as_any()
        .downcast_ref::<StringArray>()
        .map(|text| text.value_length(row) as usize)
        .or_else(|| {
            source
                .as_any()
                .downcast_ref::<arrow_array::StringViewArray>()
                .map(|text| text.value(row).len())
        })
        .unwrap_or(0);
    variable
        .checked_add(FIXED_FORMATTING_SCRATCH)
        .ok_or(KernelFailure::ResourceExhausted)
}

/// What a prepared cast does to a value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastBody {
    ExplicitArray,
    ExplicitMap,
    ExplicitRow {
        may_raise: bool,
    },
    ArrayNull,
    ArrayLeaf(trino_array_leaf::Leaf),
    ArrayText,
    ArrayDateText,
    JsonValue(json_mode::Operation),
    Number(number::Operation),
    Variant(variant_mode::Operation),
    JsonStructure,
    Trino(trino::Scalar),
    ExtendedScalar(f3_scalar::Body),
    SelectedArray(f3_array::Body),
    /// Original List retag/null-child computation on an exact selected domain.
    Collection,
    IntegralDecimal {
        precision: u8,
        scale: i8,
    },
    DecimalRescale {
        precision: u8,
        scale: i8,
    },
    FloatDecimal {
        precision: u8,
        scale: i8,
    },
    TimeCalendar,
    TimeText {
        mode: crate::time_text_cast::TimeTextParseMode,
    },
    /// Original Arrow safe Binary-to-Utf8 conversion, including invalid -> NULL.
    BinaryText,
    LargeIntText,
    DateFloat {
        target: Target,
    },
    DecimalText {
        source: DecimalTextSource,
        scale: i8,
    },
    DecimalFloat {
        source: DecimalTextSource,
        scale: i8,
        target: Target,
    },
    TemporalCarrier {
        source: Source,
    },
    TemporalWiden(crate::value_conversion_temporal::LosslessTemporalWiden),
    TemporalText(crate::value_conversion_temporal::TemporalTextCast),
    Text {
        source: Source,
    },
    FloatDate {
        source: Source,
    },
    Calendar {
        source: Source,
        unit: Option<TimeUnit>,
    },
    /// A primitive carrier conversion with a row operation.
    Carrier {
        source: Source,
        target: Target,
    },
    /// Same carrier and logical type; only nullability may widen. The value
    /// passes unchanged, so no row can fail or become NULL.
    Identity,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreparedCastRecipe {
    operation: CastOperation,
    array_failure_mode: Option<novarocks_scalar_types::ArrayCastFailureMode>,
    source: FunctionValueType,
    result: FunctionValueType,
    body: CastBody,
    children: CastChildren,
    trino_mode: Option<TrinoCastMode>,
    decimal_overflow_policy: DecimalOverflowPolicy,
    allow_throw_exception: bool,
}
#[derive(Clone, Debug, Eq, PartialEq)]
enum CastChildren {
    None,
    Array(Box<PreparedCastRecipe>),
    Map(Box<[PreparedCastRecipe; 2]>),
    Row(Box<[PreparedCastRecipe]>),
}
impl PreparedCastRecipe {
    /// Prepare the strict conversion authored by an ARRAY common-type binding.
    /// The actual conversion overload freezes this context; ordinary scalar
    /// CAST(None) never reaches this preparation entry.
    pub(crate) fn prepare_array_common_coercion(
        source: &FunctionValueType,
        result: &FunctionValueType,
        control: &dyn PureCompileControl,
    ) -> Result<Self, CastPrepareError> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
        let outcome = (|| {
            for value in [source, result] {
                validate_type_observed(value, &mut work).map_err(CastPrepareError::Kernel)?;
            }
            array_mode::prepare_common(source, result, &mut work)
        })();
        if outcome
            .as_ref()
            .is_err_and(|error| error.control_error().is_some())
        {
            return outcome;
        }
        work.finish()?;
        outcome
    }

    /// Actual owned child Boxes and fresh fixed layout-projection holders.
    /// Original shared semantic/Arrow backing remains with its creator.
    pub(crate) fn retained_heap_bytes_observed(
        &self,
        mut observe: impl FnMut() -> Result<(), KernelFailure>,
    ) -> Result<usize, KernelFailure> {
        self.retained_children_bytes(&mut observe)
    }

    fn retained_children_bytes(
        &self,
        observe: &mut dyn FnMut() -> Result<(), KernelFailure>,
    ) -> Result<usize, KernelFailure> {
        let children = match &self.children {
            CastChildren::None => return Ok(0),
            CastChildren::Array(child) => std::slice::from_ref(child.as_ref()),
            CastChildren::Map(children) => children.as_slice(),
            CastChildren::Row(children) => children.as_ref(),
        };
        let mut bytes = 0_usize;
        for (index, child) in children.iter().enumerate() {
            observe()?;
            bytes = bytes
                .checked_add(std::mem::size_of::<Self>())
                .ok_or(KernelFailure::ResourceExhausted)?;
            for ty in [&self.source, &self.result] {
                observe()?;
                if ty
                    .typed_binding()
                    .layout()
                    .materialized_child_at(index)
                    .is_none()
                {
                    let layout = novarocks_scalar_types::ValueLayout::storage_allocation_layout()
                        .map_err(|_| KernelFailure::ResourceExhausted)?;
                    bytes = bytes
                        .checked_add(layout.size())
                        .ok_or(KernelFailure::ResourceExhausted)?;
                }
            }
            bytes = bytes
                .checked_add(child.retained_children_bytes(observe)?)
                .ok_or(KernelFailure::ResourceExhausted)?;
        }
        Ok(bytes)
    }

    /// Prepare the authored SQL conversion against complete source and result
    /// declarations. The original CAST entry is reserved for legacy callers
    /// during contract migration.
    pub fn try_new_trino(
        source: &FunctionValueType,
        result: &FunctionValueType,
        mode: TrinoCastMode,
        control: &dyn PureCompileControl,
    ) -> Result<Self, CastPrepareError> {
        trino::prepare(source, result, mode, control, true)
    }

    pub fn cast_mode(&self) -> Option<TrinoCastMode> {
        self.trino_mode
    }

    /// Determine successful SQL NULL from the actual admitted value recipe.
    /// A caller may use the unadjusted target declaration to query this fact.
    pub fn trino_result_nullable(
        source: &FunctionValueType,
        result: &FunctionValueType,
        mode: TrinoCastMode,
        control: &dyn PureCompileControl,
    ) -> Result<bool, CastPrepareError> {
        Ok(trino::prepare(source, result, mode, control, false)?.trino_can_return_null())
    }

    fn trino_can_return_null(&self) -> bool {
        self.source.nullable()
            || matches!(
                self.body,
                CastBody::JsonValue(json_mode::Operation::From(_))
                    | CastBody::Number(number::Operation::FromJson)
                    | CastBody::JsonStructure
                    | CastBody::Variant(
                        variant_mode::Operation::From(_) | variant_mode::Operation::Structure
                    )
            )
            || (self.trino_mode == Some(TrinoCastMode::Try) && self.conversion_may_raise())
    }

    pub fn try_new(
        operation: CastOperation,
        source: &FunctionValueType,
        result: &FunctionValueType,
        policy: DecimalOverflowPolicy,
        allow_throw_exception: bool,
        array_failure_mode: Option<novarocks_scalar_types::ArrayCastFailureMode>,
        control: &dyn PureCompileControl,
    ) -> Result<Self, CastPrepareError> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
        let outcome = (|| {
            for ty in [source, result] {
                validate_type_observed(ty, &mut work).map_err(CastPrepareError::Kernel)?;
            }
            if let Some(mode) = array_failure_mode {
                if operation != CastOperation::Carrier
                    || !novarocks_scalar_types::array_cast_mode_types_valid(source, result, mode)
                {
                    return Err(CastPrepareError::TypeMismatch);
                }
                return array_mode::prepare(
                    source,
                    result,
                    policy,
                    allow_throw_exception,
                    mode,
                    &mut work,
                );
            }
            if operation == CastOperation::Carrier
                && source.logical_type() == ValueLogicalType::Physical
                && result.logical_type() == ValueLogicalType::Physical
            {
                // The original Arrow path only admits DATE's Int32/Int64 epoch
                // projection. Do not prepare a row operation for narrower ints.
                if source.data_type() == &DataType::Date32
                    && matches!(result.data_type(), DataType::Int8 | DataType::Int16)
                {
                    return Err(CastPrepareError::Unsupported);
                }
                if let Some(body) = f3_scalar::profile(source.data_type(), result.data_type()) {
                    if (source.nullable()
                        || body.can_produce_null(source.data_type(), policy, allow_throw_exception))
                        && !result.nullable()
                    {
                        return Err(CastPrepareError::TypeMismatch);
                    }
                    work.step()?;
                    return Ok(Self {
                        operation,
                        array_failure_mode,
                        source: source.clone(),
                        result: result.clone(),
                        body: CastBody::ExtendedScalar(body),
                        children: CastChildren::None,
                        trino_mode: None,
                        decimal_overflow_policy: policy,
                        allow_throw_exception,
                    });
                }
            }
            if operation == CastOperation::Carrier
                && source.logical_type() == ValueLogicalType::Physical
                && result.logical_type() == ValueLogicalType::Physical
                && matches!(source.data_type(), DataType::Float32 | DataType::Float64)
                && let DataType::Decimal128(precision, scale) = result.data_type()
            {
                // Original successful NULLs occur for nonfinite/overflow input
                // under every policy/ALLOW mode, even with a non-null source.
                if !result.nullable() {
                    return Err(CastPrepareError::TypeMismatch);
                }
                work.step()?;
                return Ok(Self {
                    operation,
                    array_failure_mode,
                    source: source.clone(),
                    result: result.clone(),
                    body: CastBody::FloatDecimal {
                        precision: *precision,
                        scale: *scale,
                    },
                    children: CastChildren::None,
                    trino_mode: None,
                    decimal_overflow_policy: policy,
                    allow_throw_exception,
                });
            }
            if operation == CastOperation::Carrier
                && source.logical_type() == ValueLogicalType::Physical
                && result.logical_type() == ValueLogicalType::Physical
                && matches!(
                    source.data_type(),
                    DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
                )
                && let DataType::Decimal128(precision, scale) = result.data_type()
            {
                if !crate::integral_decimal128::selected_shape_supported(
                    source.data_type(),
                    result.data_type(),
                ) {
                    return Err(CastPrepareError::Unsupported);
                }
                if (source.nullable()
                    || crate::integral_decimal128::can_produce_null(
                        source.data_type(),
                        result.data_type(),
                        policy,
                    ))
                    && !result.nullable()
                {
                    return Err(CastPrepareError::TypeMismatch);
                }
                work.step()?;
                return Ok(Self {
                    operation,
                    array_failure_mode,
                    source: source.clone(),
                    result: result.clone(),
                    body: CastBody::IntegralDecimal {
                        precision: *precision,
                        scale: *scale,
                    },
                    children: CastChildren::None,
                    trino_mode: None,
                    decimal_overflow_policy: policy,
                    allow_throw_exception,
                });
            }
            // Decimal128's original same-metadata path enforces actual precision.
            // It is not an identity, even when only nullability differs.
            if operation == CastOperation::Carrier
                && source.logical_type() == ValueLogicalType::Physical
                && result.logical_type() == ValueLogicalType::Physical
                && matches!(source.data_type(), DataType::Decimal128(..))
                && let DataType::Decimal128(precision, scale) = result.data_type()
            {
                if (source.nullable()
                    || crate::decimal128_rescale::can_produce_null(policy, allow_throw_exception))
                    && !result.nullable()
                {
                    return Err(CastPrepareError::TypeMismatch);
                }
                work.step()?;
                return Ok(Self {
                    operation,
                    array_failure_mode,
                    source: source.clone(),
                    result: result.clone(),
                    body: CastBody::DecimalRescale {
                        precision: *precision,
                        scale: *scale,
                    },
                    children: CastChildren::None,
                    trino_mode: None,
                    decimal_overflow_policy: policy,
                    allow_throw_exception,
                });
            }
            // A Physical carrier with no primitive conversion kernel is still
            // exactly castable to itself: the value passes unchanged and only
            // the frozen nullability may widen. The exact nominal LARGEINT
            // domain also has this identity; no nominal domain is inferred from
            // its FixedSizeBinary carrier.
            let identity = operation == CastOperation::Carrier
                && source.data_type() == result.data_type()
                && source
                    .same_value_domain_observed::<KernelFailure>(result, || {
                        work.step().map_err(crate::kernel_control::compile_failure)
                    })
                    .map_err(CastPrepareError::Kernel)?
                && ((source.logical_type() == ValueLogicalType::Physical
                    && result.logical_type() == ValueLogicalType::Physical)
                    || (source.logical_type() == ValueLogicalType::LargeInt
                        && result.logical_type() == ValueLogicalType::LargeInt
                        && source.data_type() == &DataType::FixedSizeBinary(16)))
                && (Source::from_type(source.data_type()).is_none()
                    || Target::from_type(result.data_type()).is_none());
            work.step()?;
            if identity {
                if source.nullable() && !result.nullable() {
                    return Err(CastPrepareError::TypeMismatch);
                }
                return Ok(Self {
                    operation,
                    array_failure_mode,
                    source: source.clone(),
                    result: result.clone(),
                    body: CastBody::Identity,
                    children: CastChildren::None,
                    trino_mode: None,
                    decimal_overflow_policy: policy,
                    allow_throw_exception,
                });
            }
            let physical = source.logical_type() == ValueLogicalType::Physical
                && result.logical_type() == ValueLogicalType::Physical;
            work.step()?;
            if operation == CastOperation::Carrier
                && crate::list_cast_selected::profile(source, result)
            {
                if source.nullable() && !result.nullable() {
                    return Err(CastPrepareError::TypeMismatch);
                }
                return Ok(Self {
                    operation,
                    array_failure_mode,
                    source: source.clone(),
                    result: result.clone(),
                    body: CastBody::Collection,
                    children: CastChildren::None,
                    trino_mode: None,
                    decimal_overflow_policy: policy,
                    allow_throw_exception,
                });
            }
            if physical
                && matches!(
                    source.data_type(),
                    DataType::Date32 | DataType::Timestamp(_, _)
                )
                && result.data_type() == &DataType::Time64(TimeUnit::Microsecond)
            {
                if (source.nullable()
                    || crate::time_calendar_cast::can_produce_null(source.data_type()))
                    && !result.nullable()
                {
                    return Err(CastPrepareError::TypeMismatch);
                }
                return Ok(Self {
                    operation,
                    array_failure_mode,
                    source: source.clone(),
                    result: result.clone(),
                    body: CastBody::TimeCalendar,
                    children: CastChildren::None,
                    trino_mode: None,
                    decimal_overflow_policy: policy,
                    allow_throw_exception,
                });
            }
            if physical
                && matches!(
                    source.data_type(),
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                )
                && result.data_type() == &DataType::Time64(TimeUnit::Microsecond)
            {
                if !result.nullable() {
                    return Err(CastPrepareError::TypeMismatch);
                }
                let mode = match operation {
                    CastOperation::Carrier | CastOperation::Time => {
                        crate::time_text_cast::TimeTextParseMode::Duration
                    }
                    CastOperation::TimeFromDatetime => {
                        crate::time_text_cast::TimeTextParseMode::Datetime
                    }
                };
                return Ok(Self {
                    operation,
                    array_failure_mode,
                    source: source.clone(),
                    result: result.clone(),
                    body: CastBody::TimeText { mode },
                    children: CastChildren::None,
                    trino_mode: None,
                    decimal_overflow_policy: policy,
                    allow_throw_exception,
                });
            }
            if operation != CastOperation::Carrier || !physical {
                return Err(CastPrepareError::Unsupported);
            }
            if source.data_type() == &DataType::Binary && result.data_type() == &DataType::Utf8 {
                work.step()?;
                if !result.nullable() {
                    return Err(CastPrepareError::TypeMismatch);
                }
                return Ok(Self {
                    operation,
                    array_failure_mode,
                    source: source.clone(),
                    result: result.clone(),
                    body: CastBody::BinaryText,
                    children: CastChildren::None,
                    trino_mode: None,
                    decimal_overflow_policy: policy,
                    allow_throw_exception,
                });
            }
            if result.data_type() == &DataType::Utf8
                && matches!(
                    source.data_type(),
                    DataType::Decimal128(..) | DataType::Decimal256(..)
                )
            {
                let decimal = match source.data_type() {
                    DataType::Decimal128(_, scale) => Some((DecimalTextSource::Decimal128, scale)),
                    DataType::Decimal256(_, scale) => Some((DecimalTextSource::Decimal256, scale)),
                    _ => None,
                };
                work.step()?;
                if let Some((decimal, scale)) = decimal {
                    if source.nullable() && !result.nullable() {
                        return Err(CastPrepareError::TypeMismatch);
                    }
                    return Ok(Self {
                        operation,
                        array_failure_mode,
                        source: source.clone(),
                        result: result.clone(),
                        body: CastBody::DecimalText {
                            source: decimal,
                            scale: *scale,
                        },
                        children: CastChildren::None,
                        trino_mode: None,
                        decimal_overflow_policy: policy,
                        allow_throw_exception,
                    });
                }
            }
            if matches!(result.data_type(), DataType::Float32 | DataType::Float64)
                && matches!(
                    source.data_type(),
                    DataType::Decimal128(..) | DataType::Decimal256(..)
                )
            {
                let decimal = match source.data_type() {
                    DataType::Decimal128(_, scale) => Some((DecimalTextSource::Decimal128, scale)),
                    DataType::Decimal256(_, scale) => Some((DecimalTextSource::Decimal256, scale)),
                    _ => None,
                };
                work.step()?;
                if let Some((decimal, scale)) = decimal {
                    if !result.nullable()
                        && (source.nullable()
                            || carrier_cast_can_produce_null(
                                source.data_type(),
                                result.data_type(),
                                allow_throw_exception,
                            ))
                    {
                        return Err(CastPrepareError::TypeMismatch);
                    }
                    return Ok(Self {
                        operation,
                        array_failure_mode,
                        source: source.clone(),
                        result: result.clone(),
                        body: CastBody::DecimalFloat {
                            source: decimal,
                            scale: *scale,
                            target: if result.data_type() == &DataType::Float32 {
                                Target::F32
                            } else {
                                Target::F64
                            },
                        },
                        children: CastChildren::None,
                        trino_mode: None,
                        decimal_overflow_policy: policy,
                        allow_throw_exception,
                    });
                }
            }
            if source.data_type() == &DataType::FixedSizeBinary(16)
                && result.data_type() == &DataType::Utf8
            {
                work.step()?;
                if source.nullable() && !result.nullable() {
                    return Err(CastPrepareError::TypeMismatch);
                }
                return Ok(Self {
                    operation,
                    array_failure_mode,
                    source: source.clone(),
                    result: result.clone(),
                    body: CastBody::LargeIntText,
                    children: CastChildren::None,
                    trino_mode: None,
                    decimal_overflow_policy: policy,
                    allow_throw_exception,
                });
            }
            if let Some(body) = f3_array::prepare(source, result, &mut work)? {
                return Ok(Self {
                    operation,
                    array_failure_mode,
                    source: source.clone(),
                    result: result.clone(),
                    body: CastBody::SelectedArray(body),
                    children: CastChildren::None,
                    trino_mode: None,
                    decimal_overflow_policy: policy,
                    allow_throw_exception,
                });
            }
            let source_kind =
                Source::from_type(source.data_type()).ok_or(CastPrepareError::Unsupported)?;
            if source_kind == Source::Date32
                && matches!(result.data_type(), DataType::Float32 | DataType::Float64)
            {
                if source.nullable() && !result.nullable() {
                    return Err(CastPrepareError::TypeMismatch);
                }
                let target = if result.data_type() == &DataType::Float32 {
                    Target::F32
                } else {
                    Target::F64
                };
                return Ok(Self {
                    operation,
                    array_failure_mode,
                    source: source.clone(),
                    result: result.clone(),
                    body: CastBody::DateFloat { target },
                    children: CastChildren::None,
                    trino_mode: None,
                    decimal_overflow_policy: policy,
                    allow_throw_exception,
                });
            }
            if crate::temporal_carrier::supports(source.data_type(), result.data_type()) {
                if source.nullable() && !result.nullable() {
                    return Err(CastPrepareError::TypeMismatch);
                }
                return Ok(Self {
                    operation,
                    array_failure_mode,
                    source: source.clone(),
                    result: result.clone(),
                    body: CastBody::TemporalCarrier {
                        source: source_kind,
                    },
                    children: CastChildren::None,
                    trino_mode: None,
                    decimal_overflow_policy: policy,
                    allow_throw_exception,
                });
            }
            if result.data_type() == &DataType::Utf8 && source_kind != Source::Utf8 {
                if source.nullable() && !result.nullable() {
                    return Err(CastPrepareError::TypeMismatch);
                }
                return Ok(Self {
                    operation,
                    array_failure_mode,
                    source: source.clone(),
                    result: result.clone(),
                    body: CastBody::Text {
                        source: source_kind,
                    },
                    children: CastChildren::None,
                    trino_mode: None,
                    decimal_overflow_policy: policy,
                    allow_throw_exception,
                });
            }
            if source_kind.is_float() && result.data_type() == &DataType::Date32 {
                if source.nullable() && !result.nullable() {
                    return Err(CastPrepareError::TypeMismatch);
                }
                return Ok(Self {
                    operation,
                    array_failure_mode,
                    source: source.clone(),
                    result: result.clone(),
                    body: CastBody::FloatDate {
                        source: source_kind,
                    },
                    children: CastChildren::None,
                    trino_mode: None,
                    decimal_overflow_policy: policy,
                    allow_throw_exception,
                });
            }
            if !matches!(source_kind, Source::Timestamp(_))
                && matches!(
                    result.data_type(),
                    DataType::Date32 | DataType::Timestamp(_, None)
                )
            {
                if !result.nullable() {
                    return Err(CastPrepareError::TypeMismatch);
                }
                let unit = match result.data_type() {
                    DataType::Timestamp(unit, None) => Some(unit),
                    _ => None,
                };
                return Ok(Self {
                    operation,
                    array_failure_mode,
                    source: source.clone(),
                    result: result.clone(),
                    body: CastBody::Calendar {
                        source: source_kind,
                        unit: unit.copied(),
                    },
                    children: CastChildren::None,
                    trino_mode: None,
                    decimal_overflow_policy: policy,
                    allow_throw_exception,
                });
            }
            let target =
                Target::from_type(result.data_type()).ok_or(CastPrepareError::Unsupported)?;
            if source_kind == Source::Utf8 && !matches!(target, Target::Signed(_) | Target::Boolean)
            {
                return Err(CastPrepareError::Unsupported);
            }
            let source_timestamp = matches!(source_kind, Source::Timestamp(_));
            let target_timestamp = matches!(target, Target::Timestamp(_));
            work.step()?;
            if source_timestamp != target_timestamp {
                return Err(CastPrepareError::Unsupported);
            }
            let successful_null = carrier_cast_can_produce_null(
                source.data_type(),
                result.data_type(),
                allow_throw_exception,
            );
            let valid_nullable = result.nullable() || (!source.nullable() && !successful_null);
            work.step()?;
            if !valid_nullable {
                return Err(CastPrepareError::TypeMismatch);
            }
            // Admitted timestamp zones are None; scalar types retain no owned graph.
            let recipe = Self {
                operation,
                array_failure_mode,
                source: source.clone(),
                result: result.clone(),
                body: CastBody::Carrier {
                    source: source_kind,
                    target,
                },
                children: CastChildren::None,
                trino_mode: None,
                decimal_overflow_policy: policy,
                allow_throw_exception,
            };
            work.step()?;
            Ok(recipe)
        })();
        if outcome
            .as_ref()
            .err()
            .is_some_and(|error| error.control_error().is_some())
        {
            return outcome;
        }
        work.finish()?;
        outcome
    }
    pub fn array_failure_mode(&self) -> Option<novarocks_scalar_types::ArrayCastFailureMode> {
        self.array_failure_mode
    }
    pub fn operation(&self) -> CastOperation {
        self.operation
    }
    pub fn source_type(&self) -> &FunctionValueType {
        &self.source
    }
    pub fn result_type(&self) -> &FunctionValueType {
        &self.result
    }
    pub fn decimal_overflow_policy(&self) -> DecimalOverflowPolicy {
        self.decimal_overflow_policy
    }
    pub fn policy(&self) -> DecimalOverflowPolicy {
        self.decimal_overflow_policy
    }
    pub fn allow_throw_exception(&self) -> bool {
        self.allow_throw_exception
    }
    /// An identity cast has no row operation: its value passes unchanged.
    pub fn is_identity(&self) -> bool {
        self.body == CastBody::Identity
    }
    /// The selected controller delegates this exact body as one invocation.
    pub fn is_collection(&self) -> bool {
        self.body == CastBody::Collection
    }
    pub fn evaluate_collection<'a>(
        &self,
        argument: EvaluatedArgument<'_>,
        selection: crate::Selection<'a>,
        inherited: &[RowDataError],
        control: &dyn KernelEvaluationControl,
    ) -> Result<crate::SelectedValues<'a>, KernelFailure> {
        if !self.is_collection() {
            return Err(invalid(
                "collection invocation requires a prepared List CAST",
            ));
        }
        crate::list_cast_selected::evaluate(
            &self.source,
            &self.result,
            argument,
            selection,
            inherited,
            control,
        )
    }
    /// Exact array-valued cast bodies use the selected invocation port instead
    /// of forcing nested/byte/wide-decimal values through a scalar result enum.
    pub fn uses_selected_array(&self) -> bool {
        if let CastBody::Variant(operation) = self.body {
            return operation.uses_selected_output()
                || operation == variant_mode::Operation::Structure;
        }
        matches!(
            self.body,
            CastBody::Collection
                | CastBody::SelectedArray(_)
                | CastBody::ExplicitArray
                | CastBody::ExplicitMap
                | CastBody::ExplicitRow { .. }
                | CastBody::JsonStructure
                | CastBody::ArrayNull
                | CastBody::Number(_)
                | CastBody::TemporalWiden(_)
                | CastBody::JsonValue(
                    json_mode::Operation::To
                        | json_mode::Operation::From(json_mode::Target::Varchar(_))
                )
        )
    }
    pub fn evaluate_selected_array<'a>(
        &self,
        argument: EvaluatedArgument<'_>,
        selection: crate::Selection<'a>,
        inherited: &[RowDataError],
        control: &dyn KernelEvaluationControl,
    ) -> Result<crate::SelectedValues<'a>, KernelFailure> {
        self.evaluate_selected_array_scoped(argument, selection, inherited, control, None)
    }

    fn evaluate_selected_array_scoped<'a>(
        &self,
        argument: EvaluatedArgument<'_>,
        selection: crate::Selection<'a>,
        inherited: &[RowDataError],
        control: &dyn KernelEvaluationControl,
        allocator: Option<&std::sync::Arc<dyn crate::AggregateStateAllocator>>,
    ) -> Result<crate::SelectedValues<'a>, KernelFailure> {
        match self.body {
            CastBody::ExplicitArray
            | CastBody::ExplicitMap
            | CastBody::ExplicitRow { .. }
            | CastBody::JsonStructure
            | CastBody::Variant(variant_mode::Operation::Structure)
            | CastBody::ArrayNull
            | CastBody::TemporalWiden(_) => {
                array_mode::evaluate(self, argument, selection, inherited, control, allocator)
            }
            CastBody::Variant(operation) => variant_mode::evaluate_variable(
                self, operation, argument, selection, inherited, control, allocator,
            ),
            CastBody::Number(operation) => number::evaluate(
                self, operation, argument, selection, inherited, control, allocator,
            ),
            CastBody::JsonValue(operation) => json_mode::evaluate_variable(
                self, operation, argument, selection, inherited, control, allocator,
            ),
            CastBody::Collection => {
                self.evaluate_collection(argument, selection, inherited, control)
            }
            CastBody::SelectedArray(body) => f3_array::evaluate(
                body, self, argument, selection, inherited, control, allocator,
            ),
            _ => Err(invalid(
                "selected array invocation requires its prepared CAST body",
            )),
        }
    }
    /// Evaluate the actual selected input through this recipe's result author.
    /// Identity edges remain with the caller's original materialization path.
    /// Inherited errors must come from the same selected argument, unchanged.
    pub fn evaluate_selected<'a>(
        &self,
        argument: EvaluatedArgument<'_>,
        selection: crate::Selection<'a>,
        inherited: &[RowDataError],
        control: &dyn KernelEvaluationControl,
    ) -> Result<crate::SelectedValues<'a>, KernelFailure> {
        self.evaluate_selected_scoped(argument, selection, inherited, control, None)
    }

    /// Evaluate with the original expression-frame allocator when this exact CAST
    /// recipe owns variable JSON value values or text.
    pub fn evaluate_selected_scoped<'a>(
        &self,
        argument: EvaluatedArgument<'_>,
        selection: crate::Selection<'a>,
        inherited: &[RowDataError],
        control: &dyn KernelEvaluationControl,
        allocator: Option<&std::sync::Arc<dyn crate::AggregateStateAllocator>>,
    ) -> Result<crate::SelectedValues<'a>, KernelFailure> {
        if self.is_identity() {
            array_mode::evaluate(self, argument, selection, inherited, control, allocator)
        } else if self.uses_selected_array() {
            self.evaluate_selected_array_scoped(argument, selection, inherited, control, allocator)
        } else {
            selected::evaluate(self, argument, selection, inherited, control, allocator)
        }
    }
    pub fn own_effects(&self, context: ExpressionEffectContext) -> ScopedExpressionEffects {
        ScopedExpressionEffects::primitive(context, self.static_own_effects())
    }

    pub fn static_own_effects(&self) -> ExpressionEffects {
        ExpressionEffects {
            may_raise_row_error: self.trino_mode != Some(TrinoCastMode::Try)
                && self.conversion_may_raise(),
            ..ExpressionEffects::PURE_VALUE
        }
    }

    fn projects_layout(&self) -> bool {
        match &self.children {
            CastChildren::None => matches!(
                self.body,
                CastBody::SelectedArray(f3_array::Body::ByteLayout)
            ),
            CastChildren::Array(child) => {
                matches!(
                    (self.source.data_type(), self.result.data_type()),
                    (DataType::List(_), DataType::LargeList(_))
                        | (DataType::LargeList(_), DataType::List(_))
                ) || child.projects_layout()
            }
            CastChildren::Map(children) => children.iter().any(Self::projects_layout),
            CastChildren::Row(children) => children.iter().any(Self::projects_layout),
        }
    }

    fn requires_hosted_value_conversion(&self) -> bool {
        match &self.children {
            CastChildren::None => {
                matches!(
                    self.body,
                    CastBody::JsonValue(_)
                        | CastBody::JsonStructure
                        | CastBody::Variant(_)
                        | CastBody::Number(_)
                )
            }
            CastChildren::Array(child) => child.requires_hosted_value_conversion(),
            CastChildren::Map(children) => {
                children.iter().any(Self::requires_hosted_value_conversion)
            }
            CastChildren::Row(children) => {
                children.iter().any(Self::requires_hosted_value_conversion)
            }
        }
    }

    fn conversion_may_raise(&self) -> bool {
        match self.body {
            CastBody::ExplicitArray => {
                (self.trino_mode.is_some()
                    || self.array_failure_mode
                        == Some(novarocks_scalar_types::ArrayCastFailureMode::ReportError))
                    && matches!(&self.children, CastChildren::Array(child) if child.conversion_may_raise())
            }
            CastBody::ExplicitMap => true,
            CastBody::ExplicitRow { may_raise } => may_raise,
            CastBody::ArrayNull => false,
            CastBody::JsonValue(operation) => operation.may_raise(&self.source),
            CastBody::Number(operation) => operation.may_raise(),
            CastBody::Variant(_) => true,
            CastBody::ArrayLeaf(leaf) => leaf.may_fail(),
            CastBody::ArrayText | CastBody::ArrayDateText | CastBody::JsonStructure => true,
            CastBody::SelectedArray(f3_array::Body::ArrowScalar) => self.trino_mode.is_none(),
            CastBody::SelectedArray(
                f3_array::Body::Structure
                | f3_array::Body::ByteLayout
                | f3_array::Body::TrinoCharBinary(_),
            ) => false,
            CastBody::Trino(trino::Scalar::Render { .. })
                if self.source.data_type() == &DataType::Date32 =>
            {
                true
            }
            CastBody::Trino(body) => body.may_raise(self.source.data_type()),
            CastBody::ExtendedScalar(body) => body.may_raise(
                self.source.data_type(),
                self.decimal_overflow_policy,
                self.allow_throw_exception,
            ),
            CastBody::IntegralDecimal { .. } => crate::integral_decimal128::may_raise(
                self.source.data_type(),
                self.result.data_type(),
                self.decimal_overflow_policy,
            ),
            CastBody::DecimalRescale { scale, .. } => {
                let DataType::Decimal128(_, source_scale) = self.source.data_type() else {
                    unreachable!("prepared exact Decimal128 source")
                };
                crate::decimal128_rescale::may_raise(
                    *source_scale,
                    scale,
                    self.decimal_overflow_policy,
                    self.allow_throw_exception,
                )
            }
            // Preserve original signed MIN abs and -128 negation panics; static
            // factor errors also retain their real selected row attribution.
            CastBody::FloatDecimal { .. } => true,
            // Raw Date32 admits invalid days. Checked calendar conversion
            // retains their row-data errors under every build profile.
            CastBody::DateFloat { .. } => true,
            // Conservatively retain failure awareness for the original i128 MIN
            // positive-scale abs bug; do not translate its panic into a row error.
            CastBody::DecimalText {
                source: DecimalTextSource::Decimal128,
                scale,
            } => scale > 0,
            CastBody::DecimalText {
                source: DecimalTextSource::Decimal256,
                ..
            } => false,
            // Decimal float authors admit every signed scale. Float32 narrowing
            // retains the separate carrier NULL projection without a row error.
            CastBody::DecimalFloat { .. } => false,
            CastBody::TemporalCarrier { .. } => {
                matches!(
                    self.result.data_type(),
                    DataType::Date32
                        | DataType::Utf8
                        | DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, None)
                )
            }
            CastBody::FloatDate { .. } => true,
            CastBody::Calendar { unit, .. } => unit == Some(TimeUnit::Nanosecond),
            CastBody::Collection
            | CastBody::TimeCalendar
            | CastBody::TimeText { .. }
            | CastBody::BinaryText
            | CastBody::LargeIntText
            | CastBody::TemporalWiden(_)
            | CastBody::TemporalText(_)
            | CastBody::Identity
            | CastBody::Text { .. } => false,
            CastBody::Carrier { source, target } => {
                (source.is_float()
                    && matches!(target, Target::Signed(_) | Target::Unsigned(_))
                    && self.allow_throw_exception)
                    || matches!(
                        (source, target),
                        (
                            Source::Timestamp(TimeUnit::Microsecond),
                            Target::Timestamp(TimeUnit::Nanosecond)
                        )
                    )
            }
        }
    }
    /// Consume an already selected child at its actual column address. Keep
    /// the selected-mode workspace alive until the callback has copied text.
    pub(crate) fn with_element_text<T>(
        &self,
        argument: EvaluatedArgument<'_>,
        item: usize,
        work: &mut crate::json_sql_selected::RowWork<'_, '_>,
        emit: impl FnOnce(&str) -> Result<T, KernelFailure>,
    ) -> Result<Option<T>, crate::json_sql_selected::RowFailure> {
        if let CastBody::Variant(
            op @ variant_mode::Operation::From(variant_mode::Target::VarChar(_)),
        ) = self.body
        {
            let Some(bytes) = variant_mode::variable_row(self, op, argument, 0, item, work)? else {
                return Ok(None);
            };
            let text = std::str::from_utf8(&bytes)
                .map_err(|_| invalid("invalid text from selected VARCHAR conversion"))?;
            work.work.flush()?;
            return Ok(Some(emit(text)?));
        }
        self.with_json_varchar_row(argument, 0, item, work, |part, steps| {
            steps.work.flush()?;
            emit(part)
        })
    }

    /// Write one prepared JSON-to-VARCHAR row directly into the caller's
    /// already admitted output. JSON null and row errors remain distinct.
    pub(crate) fn with_json_varchar_row<T>(
        &self,
        argument: EvaluatedArgument<'_>,
        ordinal: usize,
        logical_row: usize,
        work: &mut crate::json_sql_selected::RowWork<'_, '_>,
        emit: impl FnOnce(
            &str,
            &mut crate::json_sql_selected::RowWork<'_, '_>,
        ) -> Result<T, KernelFailure>,
    ) -> Result<Option<T>, crate::json_sql_selected::RowFailure> {
        let CastBody::JsonValue(json_mode::Operation::From(json_mode::Target::Varchar(max))) =
            self.body
        else {
            return Err(invalid("JSON VARCHAR row requires its prepared CAST body").into());
        };
        json_mode::with_varchar_row(self, argument, ordinal, logical_row, max, work, emit)
    }

    /// The host excludes inherited errors before this selected-row operation.
    /// Both the actual address and concrete scalar carrier are checked before NULL.
    pub fn evaluate_row(
        &self,
        argument: EvaluatedArgument<'_>,
        ordinal: usize,
        logical_row: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<CastRowResult, KernelFailure> {
        control.checkpoint(0)?;
        let mut work = EvaluationCheckpoints::new(control);
        let outcome = (|| {
            if let CastBody::Number(number::Operation::ToVarchar(width)) = self.body {
                return number::evaluate_varchar_scalar(
                    self,
                    argument,
                    ordinal,
                    logical_row,
                    width,
                    &mut work,
                );
            }
            if self.uses_selected_array() {
                return Err(invalid(
                    "array CAST requires its actual selected invocation",
                ));
            }
            if let CastBody::Variant(variant_mode::Operation::From(target)) = self.body {
                return variant_mode::evaluate_fixed(
                    self,
                    target,
                    argument,
                    ordinal,
                    logical_row,
                    &mut work,
                );
            }
            if let CastBody::JsonValue(json_mode::Operation::From(target)) = self.body {
                return json_mode::evaluate_fixed(
                    self,
                    target,
                    argument,
                    ordinal,
                    logical_row,
                    &mut work,
                );
            }
            if self.body == CastBody::ArrayText {
                return array_text::evaluate_row(self, argument, ordinal, logical_row, &mut work);
            }
            if let CastBody::ArrayLeaf(leaf) = self.body {
                return array_mode::evaluate_leaf(
                    self,
                    leaf,
                    argument,
                    ordinal,
                    logical_row,
                    &mut work,
                );
            }
            if let CastBody::TemporalText(cast) = self.body {
                let row = self.checked_row_with_shape(
                    argument,
                    ordinal,
                    logical_row,
                    &mut work,
                    |array| array.as_any().is::<TimestampMicrosecondArray>(),
                )?;
                let text = cast.evaluate(
                    argument.array().as_ref(),
                    row,
                    self.source.nullable(),
                    &mut work,
                )?;
                return Ok(text.map_or(CastRowResult::Null, CastRowResult::Text));
            }
            if let CastBody::Trino(body) = self.body {
                return trino::evaluate_scalar(
                    self,
                    body,
                    argument,
                    ordinal,
                    logical_row,
                    &mut work,
                );
            }
            if let CastBody::ExtendedScalar(body) = self.body {
                return body.evaluate(self, argument, ordinal, logical_row, &mut work);
            }
            if let CastBody::FloatDecimal { precision, scale } = self.body {
                let row = self.checked_row_with_shape(
                    argument,
                    ordinal,
                    logical_row,
                    &mut work,
                    |array| match self.source.data_type() {
                        DataType::Float32 => array.as_any().is::<Float32Array>(),
                        DataType::Float64 => array.as_any().is::<Float64Array>(),
                        _ => false,
                    },
                )?;
                // Static factors precede NULL masking exactly as the original
                // Types array conversion. No value is validated during prepare.
                work.flush()?;
                let factors = match crate::float_decimal128::Factors::try_new(precision, scale) {
                    Ok(factors) => factors,
                    Err(recipe) => {
                        let message = format!(
                            "CAST failed: from {:?} to {:?}: {recipe}",
                            self.source.data_type(),
                            self.result.data_type(),
                        );
                        return Ok(CastRowResult::RowError(RowDataError::new(
                            ordinal, &message,
                        )));
                    }
                };
                work.flush()?;
                if logical_is_null(argument.array().as_ref(), row, 1, &mut work)? {
                    return if self.source.nullable() {
                        Ok(CastRowResult::Null)
                    } else {
                        Err(invalid(
                            "non-null float Decimal cast argument contains a selected NULL",
                        ))
                    };
                }
                let value = match self.source.data_type() {
                    DataType::Float32 => f64::from(
                        argument
                            .array()
                            .as_any()
                            .downcast_ref::<Float32Array>()
                            .ok_or_else(|| internal("float Decimal source has a foreign carrier"))?
                            .value(row),
                    ),
                    DataType::Float64 => argument
                        .array()
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .ok_or_else(|| internal("float Decimal source has a foreign carrier"))?
                        .value(row),
                    _ => return Err(internal("float Decimal source lost its frozen carrier")),
                };
                work.step()?;
                return Ok(
                    match factors.expr_value(value, precision, self.decimal_overflow_policy) {
                        crate::float_decimal128::ExprValue::Value(value) => {
                            CastRowResult::Decimal128(value)
                        }
                        crate::float_decimal128::ExprValue::Null => CastRowResult::Null,
                        crate::float_decimal128::ExprValue::Overflow => {
                            CastRowResult::RowError(RowDataError::new(
                                ordinal,
                                "Expr evaluate meet error: The numeric type cast involving decimal overflows",
                            ))
                        }
                    },
                );
            }
            if let CastBody::IntegralDecimal { precision, scale } = self.body {
                let source_kind = Source::from_type(self.source.data_type()).ok_or_else(|| {
                    internal("integral Decimal source lost its exact signed carrier")
                })?;
                let row =
                    self.checked_row(source_kind, argument, ordinal, logical_row, &mut work)?;
                if logical_is_null(argument.array().as_ref(), row, 1, &mut work)? {
                    return if self.source.nullable() {
                        Ok(CastRowResult::Null)
                    } else {
                        Err(invalid(
                            "non-null integral Decimal cast argument contains a selected NULL",
                        ))
                    };
                }
                work.flush()?;
                let selected = argument.array().slice(row, 1);
                work.flush()?;
                let mut observe = |event| match event {
                    crate::decimal128_rescale::DecimalRescaleObservation::Step => work.step(),
                    crate::decimal128_rescale::DecimalRescaleObservation::OpaqueBoundary => {
                        work.flush()
                    }
                };
                let output = match crate::integral_decimal128::evaluate_observed(
                    &selected,
                    precision,
                    scale,
                    self.decimal_overflow_policy,
                    self.allow_throw_exception,
                    &mut observe,
                ) {
                    Ok(output) => output,
                    Err(crate::decimal128_rescale::DecimalRescaleError::Host(cause)) => {
                        return Err(cause);
                    }
                    Err(crate::decimal128_rescale::DecimalRescaleError::Domain(cause)) => {
                        use crate::decimal128_rescale::ClassifiedDecimalCastFailure;
                        match cause.classify() {
                            ClassifiedDecimalCastFailure::Value(cause) => {
                                return Ok(CastRowResult::RowError(RowDataError::with_reason(
                                    ordinal,
                                    cause.reason(),
                                    &cause.to_string(),
                                )));
                            }
                            ClassifiedDecimalCastFailure::Outer(cause) => {
                                return Err(KernelFailure::from_domain(cause));
                            }
                        }
                    }
                };
                work.flush()?;
                let output = output
                    .as_any()
                    .downcast_ref::<Decimal128Array>()
                    .ok_or_else(|| {
                        internal("integral Decimal core returned a foreign frozen carrier")
                    })?;
                return Ok(if output.is_null(0) {
                    CastRowResult::Null
                } else {
                    CastRowResult::Decimal128(output.value(0))
                });
            }
            if let CastBody::DecimalRescale { precision, scale } = self.body {
                let row = self.checked_row_with_shape(
                    argument,
                    ordinal,
                    logical_row,
                    &mut work,
                    |array| array.as_any().is::<Decimal128Array>(),
                )?;
                if logical_is_null(argument.array().as_ref(), row, 1, &mut work)? {
                    return if self.source.nullable() {
                        Ok(CastRowResult::Null)
                    } else {
                        Err(invalid(
                            "non-null Decimal128 cast argument contains a selected NULL",
                        ))
                    };
                }
                work.flush()?;
                let selected = argument.array().slice(row, 1);
                work.flush()?;
                let mut observe = |event| match event {
                    crate::decimal128_rescale::DecimalRescaleObservation::Step => work.step(),
                    crate::decimal128_rescale::DecimalRescaleObservation::OpaqueBoundary => {
                        work.flush()
                    }
                };
                let output = match crate::decimal128_rescale::evaluate_observed(
                    &selected,
                    precision,
                    scale,
                    self.decimal_overflow_policy,
                    self.allow_throw_exception,
                    &mut observe,
                ) {
                    Ok(output) => output,
                    Err(crate::decimal128_rescale::DecimalRescaleError::Host(cause)) => {
                        return Err(cause);
                    }
                    Err(crate::decimal128_rescale::DecimalRescaleError::Domain(cause)) => {
                        use crate::decimal128_rescale::ClassifiedDecimalCastFailure;
                        match cause.classify() {
                            ClassifiedDecimalCastFailure::Value(cause) => {
                                return Ok(CastRowResult::RowError(RowDataError::with_reason(
                                    ordinal,
                                    cause.reason(),
                                    &cause.to_string(),
                                )));
                            }
                            ClassifiedDecimalCastFailure::Outer(cause) => {
                                return Err(KernelFailure::from_domain(cause));
                            }
                        }
                    }
                };
                work.flush()?;
                let output = output
                    .as_any()
                    .downcast_ref::<Decimal128Array>()
                    .ok_or_else(|| {
                        internal("Decimal128 rescale core returned a foreign frozen carrier")
                    })?;
                return Ok(if output.is_null(0) {
                    CastRowResult::Null
                } else {
                    CastRowResult::Decimal128(output.value(0))
                });
            }
            if self.body == CastBody::TimeCalendar {
                let row = self.checked_row_with_shape(
                    argument,
                    ordinal,
                    logical_row,
                    &mut work,
                    |array| match self.source.data_type() {
                        DataType::Date32 => array.as_any().is::<Date32Array>(),
                        DataType::Timestamp(TimeUnit::Second, _) => {
                            array.as_any().is::<TimestampSecondArray>()
                        }
                        DataType::Timestamp(TimeUnit::Millisecond, _) => {
                            array.as_any().is::<TimestampMillisecondArray>()
                        }
                        DataType::Timestamp(TimeUnit::Microsecond, _) => {
                            array.as_any().is::<TimestampMicrosecondArray>()
                        }
                        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                            array.as_any().is::<TimestampNanosecondArray>()
                        }
                        _ => false,
                    },
                )?;
                if logical_is_null(argument.array().as_ref(), row, 1, &mut work)? {
                    return if self.source.nullable() {
                        Ok(CastRowResult::Null)
                    } else {
                        Err(invalid(
                            "non-null calendar TIME argument contains a selected NULL",
                        ))
                    };
                }
                work.flush()?;
                let selected = argument.array().slice(row, 1);
                work.flush()?;
                let mut observe = |event| match event {
                    crate::time_text_cast::TimeTextObservation::Step => work.step(),
                    crate::time_text_cast::TimeTextObservation::OpaqueBoundary => work.flush(),
                };
                let output = crate::time_calendar_cast::evaluate_arrays_observed(
                    &selected,
                    self.result.data_type(),
                    Some(&mut observe),
                )?;
                let output = match output {
                    Ok(output) => output,
                    Err(cause) => return temporal_row_failure(cause, ordinal),
                };
                work.flush()?;
                let output = output
                    .as_any()
                    .downcast_ref::<arrow_array::Time64MicrosecondArray>()
                    .ok_or_else(|| {
                        internal("calendar TIME core returned a different frozen carrier")
                    })?;
                return Ok(if output.is_null(0) {
                    CastRowResult::Null
                } else {
                    CastRowResult::Signed(output.value(0))
                });
            }
            if let CastBody::TimeText { mode } = self.body {
                let row = self.checked_row_with_shape(
                    argument,
                    ordinal,
                    logical_row,
                    &mut work,
                    |array| match self.source.data_type() {
                        DataType::Utf8 => array.as_any().is::<StringArray>(),
                        DataType::LargeUtf8 => array.as_any().is::<arrow_array::LargeStringArray>(),
                        DataType::Utf8View => array.as_any().is::<arrow_array::StringViewArray>(),
                        _ => false,
                    },
                )?;
                if logical_is_null(argument.array().as_ref(), row, 1, &mut work)? {
                    return if self.source.nullable() {
                        Ok(CastRowResult::Null)
                    } else {
                        Err(invalid(
                            "non-null TIME cast argument contains a selected NULL",
                        ))
                    };
                }
                work.flush()?;
                let selected = argument.array().slice(row, 1);
                work.flush()?;
                let mut observe = |event| match event {
                    crate::time_text_cast::TimeTextObservation::Step => work.step(),
                    crate::time_text_cast::TimeTextObservation::OpaqueBoundary => work.flush(),
                };
                let output = crate::time_text_cast::evaluate_arrays_observed(
                    &selected,
                    self.result.data_type(),
                    mode,
                    Some(&mut observe),
                )?;
                let output = match output {
                    Ok(output) => output,
                    Err(cause) => {
                        return temporal_row_failure(cause, ordinal);
                    }
                };
                work.flush()?;
                let output = output
                    .as_any()
                    .downcast_ref::<arrow_array::Time64MicrosecondArray>()
                    .ok_or_else(|| internal("TIME core returned a different frozen carrier"))?;
                return Ok(if output.is_null(0) {
                    CastRowResult::Null
                } else {
                    CastRowResult::Signed(output.value(0))
                });
            }
            if self.body == CastBody::BinaryText {
                let row = self.checked_row_with_shape(
                    argument,
                    ordinal,
                    logical_row,
                    &mut work,
                    |array| array.as_any().is::<BinaryArray>(),
                )?;
                if logical_is_null(argument.array().as_ref(), row, 1, &mut work)? {
                    return if self.source.nullable() {
                        Ok(CastRowResult::Null)
                    } else {
                        Err(invalid("non-null cast argument contains a selected NULL"))
                    };
                }
                let input = argument
                    .array()
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .ok_or_else(|| internal("checked binary text has a foreign carrier"))?;
                // Observe the actual selected byte extent without decoding it twice.
                // The Arrow validation and owned result copy remain opaque work.
                for _ in input.value(row) {
                    work.step()?;
                }
                work.flush()?;
                let text = crate::binary_text::value_text(argument.array(), row)
                    .map_err(KernelFailure::from_domain)?;
                work.flush()?;
                return Ok(text.map(CastRowResult::Text).unwrap_or(CastRowResult::Null));
            }
            if self.body == CastBody::LargeIntText {
                let row = self.checked_row_with_shape(
                    argument,
                    ordinal,
                    logical_row,
                    &mut work,
                    |array| array.as_any().is::<FixedSizeBinaryArray>(),
                )?;
                if logical_is_null(argument.array().as_ref(), row, 1, &mut work)? {
                    return if self.source.nullable() {
                        Ok(CastRowResult::Null)
                    } else {
                        Err(invalid("non-null cast argument contains a selected NULL"))
                    };
                }
                let source = argument
                    .array()
                    .as_any()
                    .downcast_ref::<FixedSizeBinaryArray>()
                    .ok_or_else(|| internal("checked LARGEINT text has a foreign carrier"))?;
                work.flush()?;
                let text = crate::largeint_text::value_text(source, row)
                    .map_err(KernelFailure::from_domain)?;
                work.flush()?;
                return Ok(CastRowResult::Text(text));
            }
            if let CastBody::DecimalText { source, scale } = self.body {
                let row = self.checked_row_with_shape(
                    argument,
                    ordinal,
                    logical_row,
                    &mut work,
                    |array| source.validate(array),
                )?;
                if logical_is_null(argument.array().as_ref(), row, 1, &mut work)? {
                    return if self.source.nullable() {
                        Ok(CastRowResult::Null)
                    } else {
                        Err(invalid("non-null cast argument contains a selected NULL"))
                    };
                }
                work.flush()?;
                let text = match source {
                    DecimalTextSource::Decimal128 => {
                        crate::decimal_text::format_decimal_with_scale(
                            argument
                                .array()
                                .as_any()
                                .downcast_ref::<Decimal128Array>()
                                .ok_or_else(|| {
                                    internal("checked decimal text has a foreign carrier")
                                })?
                                .value(row),
                            scale,
                        )
                    }
                    DecimalTextSource::Decimal256 => {
                        crate::decimal_text::format_decimal256_with_scale(
                            argument
                                .array()
                                .as_any()
                                .downcast_ref::<Decimal256Array>()
                                .ok_or_else(|| {
                                    internal("checked decimal text has a foreign carrier")
                                })?
                                .value(row),
                            scale,
                        )
                    }
                };
                work.flush()?;
                return Ok(CastRowResult::Text(text));
            }
            if let CastBody::DecimalFloat {
                source,
                scale,
                target,
            } = self.body
            {
                let row = self.checked_row_with_shape(
                    argument,
                    ordinal,
                    logical_row,
                    &mut work,
                    |array| source.validate(array),
                )?;
                if logical_is_null(argument.array().as_ref(), row, 1, &mut work)? {
                    return if self.source.nullable() {
                        Ok(CastRowResult::Null)
                    } else {
                        Err(invalid("non-null cast argument contains a selected NULL"))
                    };
                }
                work.flush()?;
                let value = match target {
                    Target::F64 => CastRowResult::Float64(match source {
                        DecimalTextSource::Decimal128 => {
                            crate::decimal_float_cast::decimal128_to_f64(
                                argument
                                    .array()
                                    .as_any()
                                    .downcast_ref::<Decimal128Array>()
                                    .ok_or_else(|| {
                                        internal("checked decimal float has a foreign carrier")
                                    })?
                                    .value(row),
                                scale,
                            )
                        }
                        DecimalTextSource::Decimal256 => {
                            crate::decimal_float_cast::decimal256_to_f64(
                                argument
                                    .array()
                                    .as_any()
                                    .downcast_ref::<Decimal256Array>()
                                    .ok_or_else(|| {
                                        internal("checked decimal float has a foreign carrier")
                                    })?
                                    .value(row),
                                scale,
                            )
                        }
                    }),
                    Target::F32 => match source {
                        DecimalTextSource::Decimal128 => {
                            let narrowed = crate::decimal_float_cast::decimal128_to_f32(
                                argument
                                    .array()
                                    .as_any()
                                    .downcast_ref::<Decimal128Array>()
                                    .ok_or_else(|| {
                                        internal("checked decimal float has a foreign carrier")
                                    })?
                                    .value(row),
                                scale,
                            );
                            crate::decimal_float_cast::finite_f32_value(narrowed)
                                .map(CastRowResult::Float32)
                                .unwrap_or(CastRowResult::Null)
                        }
                        DecimalTextSource::Decimal256 => {
                            CastRowResult::Float32(crate::decimal_float_cast::decimal256_to_f32(
                                argument
                                    .array()
                                    .as_any()
                                    .downcast_ref::<Decimal256Array>()
                                    .ok_or_else(|| {
                                        internal("checked decimal float has a foreign carrier")
                                    })?
                                    .value(row),
                                scale,
                            ))
                        }
                    },
                    _ => return Err(internal("decimal float has a foreign frozen target")),
                };
                work.flush()?;
                return Ok(value);
            }
            if let CastBody::DateFloat { target } = self.body {
                let row =
                    self.checked_row(Source::Date32, argument, ordinal, logical_row, &mut work)?;
                if logical_is_null(argument.array().as_ref(), row, 1, &mut work)? {
                    return if self.source.nullable() {
                        Ok(CastRowResult::Null)
                    } else {
                        Err(invalid("non-null cast argument contains a selected NULL"))
                    };
                }
                let days = argument
                    .array()
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .ok_or_else(|| internal("checked date float has a foreign carrier"))?
                    .value(row);
                work.flush()?;
                let converted = match target {
                    Target::F32 => {
                        crate::date_float_cast::value_f32(days).map(CastRowResult::Float32)
                    }
                    Target::F64 => {
                        crate::date_float_cast::value_f64(days).map(CastRowResult::Float64)
                    }
                    _ => return Err(internal("date float has a foreign frozen target")),
                };
                work.flush()?;
                return Ok(match converted {
                    Ok(value) => value,
                    Err(message) => CastRowResult::RowError(RowDataError::with_reason(
                        ordinal,
                        crate::DataFailureReason::NumericOutOfRange,
                        &format!(
                            "CAST failed: from {:?} to {:?}: {message}",
                            self.source.data_type(),
                            self.result.data_type()
                        ),
                    )),
                });
            }
            if let CastBody::TemporalCarrier { source } = self.body {
                let row = self.checked_row(source, argument, ordinal, logical_row, &mut work)?;
                let is_null = logical_is_null(argument.array().as_ref(), row, 1, &mut work)?;
                if is_null && !self.source.nullable() {
                    return Err(invalid("non-null cast argument contains a selected NULL"));
                }
                // The temporal owner checks active Date32 values and preserves
                // the NULL mask without interpreting hidden physical payload.
                work.flush()?;
                let selected = argument.array().slice(row, 1);
                let converted =
                    match crate::temporal_carrier::cast(selected.as_ref(), self.result.data_type())
                    {
                        Ok(array) => {
                            work.flush()?;
                            array
                        }
                        Err(cause) => {
                            use crate::temporal_carrier::ClassifiedTemporalCastFailure;
                            match cause.classify() {
                                ClassifiedTemporalCastFailure::Value(cause) => {
                                    work.flush()?;
                                    return Ok(CastRowResult::RowError(RowDataError::with_reason(
                                        ordinal,
                                        cause.reason(),
                                        &cause.to_string(),
                                    )));
                                }
                                ClassifiedTemporalCastFailure::Outer(cause) => {
                                    return Err(KernelFailure::from_domain(cause));
                                }
                            }
                        }
                    };
                if converted.is_null(0) {
                    return if self.result.nullable() {
                        Ok(CastRowResult::Null)
                    } else {
                        Err(internal("temporal cast NULL contradicts its exact result"))
                    };
                }
                macro_rules! value {
                    ($array:ty) => {
                        converted
                            .as_any()
                            .downcast_ref::<$array>()
                            .ok_or_else(|| internal("temporal cast returned a foreign carrier"))?
                            .value(0)
                    };
                }
                return Ok(match self.result.data_type() {
                    DataType::Date32 => CastRowResult::Signed(i64::from(value!(Date32Array))),
                    DataType::Utf8 => CastRowResult::Text(value!(StringArray).to_owned()),
                    DataType::Timestamp(TimeUnit::Second, None) => {
                        CastRowResult::Timestamp(value!(TimestampSecondArray))
                    }
                    DataType::Timestamp(TimeUnit::Millisecond, None) => {
                        CastRowResult::Timestamp(value!(TimestampMillisecondArray))
                    }
                    DataType::Timestamp(TimeUnit::Microsecond, None) => {
                        CastRowResult::Timestamp(value!(TimestampMicrosecondArray))
                    }
                    DataType::Timestamp(TimeUnit::Nanosecond, None) => {
                        CastRowResult::Timestamp(value!(TimestampNanosecondArray))
                    }
                    _ => return Err(internal("temporal cast has a foreign frozen result")),
                });
            }
            if self.body == CastBody::ArrayDateText {
                let row = self.checked_row_with_shape(
                    argument,
                    ordinal,
                    logical_row,
                    &mut work,
                    trino::is_text_array,
                )?;
                if logical_is_null(argument.array().as_ref(), row, 1, &mut work)? {
                    return if self.source.nullable() {
                        Ok(CastRowResult::Null)
                    } else {
                        Err(invalid(
                            "non-null DATE text argument contains a selected NULL",
                        ))
                    };
                }
                let text = trino::read_text(argument.array().as_ref(), row)?;
                return calendar::evaluate_trino_array_date(text, ordinal, &mut work);
            }
            if let CastBody::Text { source } = self.body {
                let row = self.checked_row(source, argument, ordinal, logical_row, &mut work)?;
                if logical_is_null(argument.array().as_ref(), row, 1, &mut work)? {
                    return if self.source.nullable() {
                        Ok(CastRowResult::Null)
                    } else {
                        Err(invalid("non-null cast argument contains a selected NULL"))
                    };
                }
                work.flush()?;
                let text = crate::carrier_text::render(argument.array().as_ref(), row)
                    .map_err(KernelFailure::from_domain)?;
                work.flush()?;
                return Ok(CastRowResult::Text(text));
            }
            if let CastBody::FloatDate { source } = self.body {
                let row = self.checked_row(source, argument, ordinal, logical_row, &mut work)?;
                if logical_is_null(argument.array().as_ref(), row, 1, &mut work)? {
                    return if self.source.nullable() {
                        Ok(CastRowResult::Null)
                    } else {
                        Err(invalid("non-null cast argument contains a selected NULL"))
                    };
                }
                work.flush()?;
                let converted = match source {
                    Source::F32 => crate::float_date_cast::value_f32(
                        argument
                            .array()
                            .as_any()
                            .downcast_ref::<Float32Array>()
                            .ok_or_else(|| internal("checked float DATE has a foreign carrier"))?
                            .value(row),
                    ),
                    Source::F64 => crate::float_date_cast::value_f64(
                        argument
                            .array()
                            .as_any()
                            .downcast_ref::<Float64Array>()
                            .ok_or_else(|| internal("checked float DATE has a foreign carrier"))?
                            .value(row),
                    ),
                    _ => return Err(internal("float DATE has a foreign frozen source")),
                };
                work.flush()?;
                return Ok(match converted {
                    Ok(value) => CastRowResult::Signed(i64::from(value)),
                    Err(message) => CastRowResult::RowError(RowDataError::new(
                        ordinal,
                        &format!(
                            "CAST failed: from {:?} to Date32: {message}",
                            self.source.data_type()
                        ),
                    )),
                });
            }
            if let CastBody::Calendar { source, unit } = self.body {
                let row = self.checked_row(source, argument, ordinal, logical_row, &mut work)?;
                if logical_is_null(argument.array().as_ref(), row, 1, &mut work)? {
                    return if self.source.nullable() {
                        Ok(CastRowResult::Null)
                    } else {
                        Err(invalid("non-null cast argument contains a selected NULL"))
                    };
                }
                return calendar::evaluate(
                    source,
                    argument.array().as_ref(),
                    row,
                    ordinal,
                    unit,
                    &mut work,
                );
            }
            let CastBody::Carrier {
                source: source_kind,
                target: carrier_target,
            } = self.body
            else {
                return Err(invalid(
                    "an identity cast has no row operation; its value passes unchanged",
                ));
            };
            let row = self.checked_row(source_kind, argument, ordinal, logical_row, &mut work)?;
            if logical_is_null(argument.array().as_ref(), row, 1, &mut work)? {
                return if self.source.nullable() {
                    Ok(CastRowResult::Null)
                } else {
                    Err(invalid("non-null cast argument contains a selected NULL"))
                };
            }
            if source_kind == Source::Utf8 {
                let text = argument
                    .array()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| internal("cast carrier has a foreign array implementation"))?
                    .value(row);
                let value = match carrier_target {
                    Target::Signed(width) => {
                        let parsed = round_cast_text::parse_i64(text, &mut work)?;
                        parsed
                            .and_then(|number| match width {
                                SignedWidth::I8 => i8::try_from(number).ok().map(i64::from),
                                SignedWidth::I16 => i16::try_from(number).ok().map(i64::from),
                                SignedWidth::I32 => i32::try_from(number).ok().map(i64::from),
                                SignedWidth::I64 => Some(number),
                            })
                            .map(CastRowResult::Signed)
                    }
                    Target::Boolean => {
                        // Observe trimming before the borrowed standard-library operation.
                        for _ in text.chars() {
                            work.step()?;
                        }
                        let trimmed = text.trim();
                        let integer = round_cast_text::parse_i64(trimmed, &mut work)?
                            .and_then(|value| i32::try_from(value).ok());
                        integer
                            .map(|value| value != 0)
                            .or_else(|| {
                                if trimmed.eq_ignore_ascii_case("true") {
                                    Some(true)
                                } else if trimmed.eq_ignore_ascii_case("false") {
                                    Some(false)
                                } else {
                                    None
                                }
                            })
                            .map(CastRowResult::Boolean)
                    }
                    _ => return Err(internal("text cast contains a foreign frozen target")),
                };
                work.step()?;
                return Ok(value.unwrap_or(CastRowResult::Null));
            }
            if let Source::Timestamp(unit) = source_kind {
                let Target::Timestamp(target) = carrier_target else {
                    return Err(internal("timestamp cast contains a foreign frozen target"));
                };
                macro_rules! read_timestamp {
                    ($array:ty) => {
                        argument
                            .array()
                            .as_any()
                            .downcast_ref::<$array>()
                            .ok_or_else(|| {
                                internal("cast carrier has a foreign array implementation")
                            })?
                            .value(row)
                    };
                }
                let value = match unit {
                    TimeUnit::Second => read_timestamp!(TimestampSecondArray),
                    TimeUnit::Millisecond => read_timestamp!(TimestampMillisecondArray),
                    TimeUnit::Microsecond => read_timestamp!(TimestampMicrosecondArray),
                    TimeUnit::Nanosecond => read_timestamp!(TimestampNanosecondArray),
                };
                work.step()?;
                let factor = |unit| match unit {
                    TimeUnit::Second => 1_i64,
                    TimeUnit::Millisecond => 1_000,
                    TimeUnit::Microsecond => 1_000_000,
                    TimeUnit::Nanosecond => 1_000_000_000,
                };
                let source_factor = factor(unit);
                let target_factor = factor(target);
                // This exact scalar arithmetic is the original Arrow unit conversion.
                // Narrowing divides toward zero; it is not calendar decomposition.
                let converted = if source_factor >= target_factor {
                    Some(value / (source_factor / target_factor))
                } else {
                    value.checked_mul(target_factor / source_factor)
                };
                work.step()?;
                return match converted {
                    Some(value) => Ok(CastRowResult::Timestamp(value)),
                    None if unit == TimeUnit::Microsecond && target == TimeUnit::Nanosecond => {
                        work.flush()?;
                        // Formatting and diagnostic ownership are finite opaque work.
                        // The original special error precedes ALLOW handling.
                        let message = format!(
                            "CAST failed: from {:?} to {:?}: CAST timestamp microsecond->nanosecond overflow: value {} cannot be represented as nanoseconds in i64",
                            self.source.data_type(),
                            self.result.data_type(),
                            value,
                        );
                        let error = RowDataError::with_reason(
                            ordinal,
                            crate::DataFailureReason::NumericOutOfRange,
                            &message,
                        );
                        work.flush()?;
                        Ok(CastRowResult::RowError(error))
                    }
                    None => Ok(CastRowResult::Null),
                };
            }
            macro_rules! convert {
                ($array:ty, $native:ty) => {{
                    let source = argument
                        .array()
                        .as_any()
                        .downcast_ref::<$array>()
                        .ok_or_else(|| internal("cast carrier has a foreign array implementation"))?
                        .value(row);
                    let output = match carrier_target {
                        Target::Boolean => Some(CastRowResult::Boolean(cast_num_to_bool(source))),
                        Target::Signed(SignedWidth::I8) => num_cast::<$native, i8>(source)
                            .map(|v| CastRowResult::Signed(i64::from(v))),
                        Target::Signed(SignedWidth::I16) => num_cast::<$native, i16>(source)
                            .map(|v| CastRowResult::Signed(i64::from(v))),
                        Target::Signed(SignedWidth::I32) => num_cast::<$native, i32>(source)
                            .map(|v| CastRowResult::Signed(i64::from(v))),
                        Target::Signed(SignedWidth::I64) => {
                            num_cast::<$native, i64>(source).map(CastRowResult::Signed)
                        }
                        Target::Unsigned(UnsignedWidth::U8) => num_cast::<$native, u8>(source)
                            .map(|v| CastRowResult::Unsigned(u64::from(v))),
                        Target::Unsigned(UnsignedWidth::U16) => num_cast::<$native, u16>(source)
                            .map(|v| CastRowResult::Unsigned(u64::from(v))),
                        Target::Unsigned(UnsignedWidth::U32) => num_cast::<$native, u32>(source)
                            .map(|v| CastRowResult::Unsigned(u64::from(v))),
                        Target::Unsigned(UnsignedWidth::U64) => {
                            num_cast::<$native, u64>(source).map(CastRowResult::Unsigned)
                        }
                        Target::F32 => num_cast::<$native, f32>(source).map(CastRowResult::Float32),
                        Target::F64 => num_cast::<$native, f64>(source).map(CastRowResult::Float64),
                        Target::Timestamp(_) => {
                            return Err(internal("numeric cast contains a foreign frozen target"));
                        }
                    };
                    work.step()?;
                    output.unwrap_or(CastRowResult::Null)
                }};
            }
            macro_rules! convert_float {
                ($array:ty, $native:ty, $f32:expr, $f64:expr) => {{
                    let source = argument.array().as_any().downcast_ref::<$array>()
                        .ok_or_else(|| internal("cast carrier has a foreign array implementation"))?
                        .value(row);
                    let converted = match carrier_target {
                        Target::Boolean => {
                            let value = cast_num_to_bool(source);
                            work.step()?;
                            return Ok(CastRowResult::Boolean(value));
                        }
                        Target::Signed(SignedWidth::I8) => num_cast::<$native, i8>(source).map(|v| CastRowResult::Signed(i64::from(v))),
                        Target::Signed(SignedWidth::I16) => num_cast::<$native, i16>(source).map(|v| CastRowResult::Signed(i64::from(v))),
                        Target::Signed(SignedWidth::I32) => num_cast::<$native, i32>(source).map(|v| CastRowResult::Signed(i64::from(v))),
                        Target::Signed(SignedWidth::I64) => num_cast::<$native, i64>(source).map(CastRowResult::Signed),
                        Target::Unsigned(UnsignedWidth::U8) => num_cast::<$native, u8>(source).map(|v| CastRowResult::Unsigned(u64::from(v))),
                        Target::Unsigned(UnsignedWidth::U16) => num_cast::<$native, u16>(source).map(|v| CastRowResult::Unsigned(u64::from(v))),
                        Target::Unsigned(UnsignedWidth::U32) => num_cast::<$native, u32>(source).map(|v| CastRowResult::Unsigned(u64::from(v))),
                        Target::Unsigned(UnsignedWidth::U64) => num_cast::<$native, u64>(source).map(CastRowResult::Unsigned),

                        Target::F32 => {
                            // Same-width identity must not quiet a signaling NaN
                            // by routing it through a different floating width.
                            let value = ($f32)(source);
                            work.step()?;
                            return Ok(CastRowResult::Float32(value));
                        }
                        Target::F64 => {
                            let value = ($f64)(source);
                            work.step()?;
                            return Ok(CastRowResult::Float64(value));
                        }
                        Target::Timestamp(_) => return Err(internal("floating cast contains a foreign frozen target")),
                    };
                    work.step()?;
                    match converted {
                        Some(value) => value,
                        None if !self.allow_throw_exception => CastRowResult::Null,
                        None => {
                            let name = match carrier_target {
                                Target::Signed(SignedWidth::I8) => "TINYINT",
                                Target::Signed(SignedWidth::I16) => "SMALLINT",
                                Target::Signed(SignedWidth::I32) => "INT",
                                Target::Signed(SignedWidth::I64) => "BIGINT",
                                Target::Unsigned(UnsignedWidth::U8) => "TINYINT UNSIGNED",
                                Target::Unsigned(UnsignedWidth::U16) => "SMALLINT UNSIGNED",
                                Target::Unsigned(UnsignedWidth::U32) => "INT UNSIGNED",
                                Target::Unsigned(UnsignedWidth::U64) => "BIGINT UNSIGNED",
                                _ => return Err(internal("floating cast contains a foreign frozen target")),
                            };
                            work.step()?;
                            work.flush()?;
                            // The frozen scalar types and one f64 bound the diagnostic.
                            // String allocation/formatting internals are opaque, not a
                            // formal host memory grant or an internal work proof.
                            let message = format!(
                                "Expr evaluate meet error: CAST failed: from {:?} to {:?}: {} conflict with range of {}",
                                self.source.data_type(), self.result.data_type(), source as f64, name,
                            );
                            let error = RowDataError::with_reason(
                            ordinal,
                            crate::DataFailureReason::NumericOutOfRange,
                            &message,
                        );
                            work.flush()?;
                            CastRowResult::RowError(error)
                        }
                    }
                }};
            }
            Ok(match source_kind {
                Source::Date32 => return Err(internal("date cast escaped its checked operation")),
                Source::Utf8 => return Err(internal("text cast escaped its checked operation")),
                Source::Timestamp(_) => {
                    return Err(internal("timestamp cast escaped its checked operation"));
                }
                Source::Boolean => {
                    let value = argument
                        .array()
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .ok_or_else(|| internal("cast carrier has a foreign array implementation"))?
                        .value(row);
                    let result = match carrier_target {
                        Target::Boolean => CastRowResult::Boolean(value),
                        Target::Signed(_) => CastRowResult::Signed(i64::from(value)),
                        Target::Unsigned(_) => CastRowResult::Unsigned(u64::from(value)),
                        Target::F32 => CastRowResult::Float32(f32::from(u8::from(value))),
                        Target::F64 => CastRowResult::Float64(f64::from(u8::from(value))),
                        Target::Timestamp(_) => {
                            return Err(internal("boolean cast contains a foreign frozen target"));
                        }
                    };
                    work.step()?;
                    result
                }
                Source::Signed(SignedWidth::I8) => convert!(Int8Array, i8),
                Source::Signed(SignedWidth::I16) => convert!(Int16Array, i16),
                Source::Signed(SignedWidth::I32) => convert!(Int32Array, i32),
                Source::Signed(SignedWidth::I64) => convert!(Int64Array, i64),
                Source::Unsigned(UnsignedWidth::U8) => convert!(UInt8Array, u8),
                Source::Unsigned(UnsignedWidth::U16) => convert!(UInt16Array, u16),
                Source::Unsigned(UnsignedWidth::U32) => convert!(UInt32Array, u32),
                Source::Unsigned(UnsignedWidth::U64) => convert!(UInt64Array, u64),
                Source::F32 => {
                    convert_float!(Float32Array, f32, |value: f32| value, |value: f32| value
                        as f64)
                }
                Source::F64 => convert_float!(
                    Float64Array,
                    f64,
                    |value: f64| value as f32,
                    |value: f64| value
                ),
            })
        })();
        // The same work latch returns any original callback cause without replay.
        work.finish()?;
        if self.trino_mode == Some(TrinoCastMode::Try)
            && matches!(&outcome, Ok(CastRowResult::RowError(_)))
        {
            return Ok(CastRowResult::Null);
        }
        outcome
    }
    fn checked_row(
        &self,
        source_kind: Source,
        argument: EvaluatedArgument<'_>,
        ordinal: usize,
        logical_row: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<usize, KernelFailure> {
        self.checked_row_with_shape(argument, ordinal, logical_row, work, |array| {
            source_kind.validate(array)
        })
    }
    fn checked_row_with_shape(
        &self,
        argument: EvaluatedArgument<'_>,
        ordinal: usize,
        logical_row: usize,
        work: &mut EvaluationCheckpoints<'_>,
        concrete_shape: impl FnOnce(&dyn Array) -> bool,
    ) -> Result<usize, KernelFailure> {
        if let Some(value) = argument.constant_value() {
            let actual = value.value_type();
            let matches = actual.fits_value_type_observed(&self.source, || work.step())?;
            work.step()?;
            if !matches {
                return Err(invalid("cast constant differs from its frozen value type"));
            }
        }
        let array = argument.array();
        let matches = array.data_type() == self.source.data_type();
        work.step()?;
        if !matches {
            return Err(invalid(
                "cast argument differs from its frozen numeric carrier",
            ));
        }
        let shape = match argument {
            EvaluatedArgument::Scalar(array) => array.len() == 1,
            EvaluatedArgument::ConstantView(value) => value.has_original_shape(),
            EvaluatedArgument::SelectedColumn(values) => {
                values.selection().row(ordinal) == Some(logical_row)
            }
            _ => true,
        };
        work.step()?;
        if !shape {
            return Err(invalid(
                "cast argument has a foreign scalar or compact address",
            ));
        }
        if let EvaluatedArgument::SelectedColumn(values) = argument {
            let (mut start, mut end) = (0, values.errors().len());
            while start < end {
                let middle = start + (end - start) / 2;
                let actual = values.errors()[middle].selected_ordinal();
                work.step()?;
                match actual.cmp(&ordinal) {
                    std::cmp::Ordering::Less => start = middle + 1,
                    std::cmp::Ordering::Greater => end = middle,
                    std::cmp::Ordering::Equal => {
                        return Err(invalid(
                            "cast argument contains an unresolved selected row error",
                        ));
                    }
                }
            }
        }
        let row = argument.value_row(ordinal, logical_row);
        let in_bounds = row < array.len();
        work.step()?;
        if !in_bounds {
            return Err(invalid("cast selected address is outside its array"));
        }
        let concrete = concrete_shape(array.as_ref());
        work.step()?;
        if !concrete {
            return Err(internal("cast carrier has a foreign array implementation"));
        }
        Ok(row)
    }
}

fn temporal_row_failure(
    cause: crate::temporal_carrier::TemporalCastFailure,
    ordinal: usize,
) -> Result<CastRowResult, KernelFailure> {
    use crate::temporal_carrier::ClassifiedTemporalCastFailure;
    match cause.classify() {
        ClassifiedTemporalCastFailure::Value(cause) => Ok(CastRowResult::RowError(
            RowDataError::with_reason(ordinal, cause.reason(), &cause.to_string()),
        )),
        ClassifiedTemporalCastFailure::Outer(cause) => Err(KernelFailure::from_domain(cause)),
    }
}

#[cfg(test)]
#[path = "cast/selected_tests.rs"]
mod selected_tests;

#[cfg(test)]
mod array_mode_tests;

#[cfg(test)]
mod tests;

impl PreparedCastRecipe {
    // A widening VARCHAR retag may change the declared domain even though
    // the authorized conversion copies the original bytes unchanged.
    pub(crate) fn copies_nested_bytes(&self) -> bool {
        matches!(
            self.body,
            CastBody::Identity | CastBody::SelectedArray(f3_array::Body::ByteLayout)
        ) && f3_array::same_byte_layout_family(self.source.data_type(), self.result.data_type())
    }

    pub(crate) fn into_nested_children(self) -> Vec<Self> {
        match self.children {
            CastChildren::None => Vec::new(),
            CastChildren::Array(child) => vec![*child],
            CastChildren::Map(children) => Vec::from(*children),
            CastChildren::Row(children) => children.into_vec(),
        }
    }
    pub(crate) fn nested_number(
        &self,
        argument: EvaluatedArgument<'_>,
        row: usize,
        work: &mut crate::json_sql_selected::RowWork<'_, '_>,
    ) -> Result<Option<Vec<u8>>, crate::json_sql_selected::RowFailure> {
        let CastBody::Number(operation) = self.body else {
            return Err(invalid("missing NUMBER conversion operation").into());
        };
        number::evaluate_row(self, operation, argument, 0, row, work)
    }
}

pub(crate) use f3_array::{byte_projection, same_byte_layout_family};

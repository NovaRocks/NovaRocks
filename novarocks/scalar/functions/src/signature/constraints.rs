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

//! Parameter domains are independent of the operations installed for a winner.

use super::{BindMode, TypeSpec};
use crate::{FunctionBindingError, FunctionValueType, scalar_construction::Failure};
use arrow_schema::DataType;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, IntervalField, IntervalQualifier, KeyRelation,
    TemporalPrecision, TemporalType, ValueKind, ValueLogicalType, ValueTypeRef,
};

/// Independent interval fields or a fixed range for a date/time shift.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IntervalPattern {
    DayTime,
    YearMonth,
    DayToSecond,
    YearToMonth,
}

impl IntervalPattern {
    pub(super) fn key(self) -> &'static str {
        match self {
            Self::DayTime => "interval-dt",
            Self::YearMonth => "interval-ym",
            Self::DayToSecond => "interval-day-second",
            Self::YearToMonth => "interval-year-month",
        }
    }

    pub(super) fn public_sql(self) -> &'static str {
        match self {
            Self::DayTime => "interval day to second",
            Self::YearMonth => "interval year to month",
            Self::DayToSecond => "interval day(q) to second(r)",
            Self::YearToMonth => "interval year(q) to month",
        }
    }

    pub(super) fn target<E>(
        self,
        source: &FunctionValueType,
        mode: BindMode,
    ) -> Result<Option<TemporalType>, Failure<E>> {
        let year_month = matches!(self, Self::YearMonth | Self::YearToMonth);
        let (start, end) = if year_month {
            (IntervalField::Year, IntervalField::Month)
        } else {
            (IntervalField::Day, IntervalField::Second)
        };
        let actual = match source.value_type().kind() {
            ValueKind::Temporal(TemporalType::Interval(q)) if q.is_year_month() == year_month => {
                if matches!(self, Self::DayTime | Self::YearMonth) {
                    return Ok(Some(TemporalType::Interval(*q)));
                }
                Some(*q)
            }
            ValueKind::Scalar(DataType::Null) if matches!(mode, BindMode::TrinoCoercion) => None,
            _ => return Ok(None),
        };
        // Compute the minimum shift range admitting the original qualifier.
        // A known DAY ends at whole seconds, unlike an unknown day-time operand.
        let (leading, fractional) = match actual {
            Some(q) => (1, q.fractional_precision()),
            None => (
                start.max_leading_precision(),
                end.default_fractional_precision(),
            ),
        };
        let range = TemporalType::Interval(
            IntervalQualifier::new(start, end, leading, fractional)
                .map_err(|error| Failure::Rule(error.to_string()))?,
        );
        Ok(match actual {
            Some(q) => range.common_type(TemporalType::Interval(q)),
            None => Some(range),
        })
    }
}

impl TypeSpec {
    pub(super) fn temporal_precision(
        &self,
        ty: &FunctionValueType,
        mode: BindMode,
    ) -> Option<TemporalPrecision> {
        use TemporalType::*;
        let coercion = matches!(mode, BindMode::TrinoCoercion);
        Some(match (self, ty.value_type().kind()) {
            (Self::Time(_), ValueKind::Temporal(Time(p)))
            | (Self::TimeWithTimeZone(_), ValueKind::Temporal(TimeWithTimeZone(p)))
            | (Self::Timestamp(_), ValueKind::Temporal(Timestamp(p)))
            | (Self::TimestampWithTimeZone(_), ValueKind::Temporal(TimestampWithTimeZone(p))) => *p,
            (Self::TimeWithTimeZone(_), ValueKind::Temporal(Time(p)))
            | (Self::TimestampWithTimeZone(_), ValueKind::Temporal(Timestamp(p)))
                if coercion =>
            {
                *p
            }
            (
                Self::Timestamp(_) | Self::TimestampWithTimeZone(_),
                ValueKind::Scalar(DataType::Date32),
            ) if coercion => TemporalPrecision::WHOLE_SECONDS,
            (_, ValueKind::Scalar(DataType::Null)) if coercion => TemporalPrecision::DEFAULT,
            _ => return None,
        })
    }
}

/// Public variables for a decimal result computed by the overload's result hook.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DecimalResult {
    Arithmetic,
    Integral,
    Rescaled,
}

impl DecimalResult {
    pub(super) fn public_sql(self) -> &'static str {
        match self {
            Self::Arithmetic => "decimal(result_precision,result_scale)",
            Self::Integral => "decimal(rp,0)",
            Self::Rescaled => "decimal(rp,s)",
        }
    }
}

/// The semantic constraints of a binary comparison, before operation lookup.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ComparisonDomain {
    Equality,
    Identity,
    Ordering,
    FloatEquality,
}

impl ComparisonDomain {
    pub(super) fn key(self) -> &'static str {
        match self {
            Self::Equality => "comparable<T>",
            Self::Identity => "identical<T>",
            Self::Ordering => "orderable<T>",
            Self::FloatEquality => "floating<T>",
        }
    }

    fn admits(
        self,
        value: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<bool, CompileControlError> {
        use ValueKind::*;
        let ty = value.value_type();
        if self == Self::FloatEquality {
            return Ok(matches!(
                ty.kind(),
                Scalar(DataType::Float32 | DataType::Float64)
            ));
        }
        if crate::PreparedCompositeComparisonRecipe::uses_typed_key_relation(value) {
            let relation = match self {
                Self::Equality => KeyRelation::Equal,
                Self::Identity => KeyRelation::Identical,
                Self::Ordering => return Ok(value.logical_type() == ValueLogicalType::Number),
                Self::FloatEquality => unreachable!(),
            };
            return Ok(relation
                .validate_with_json_and_variant_leaves_observed(ty, |units| {
                    for _ in 0..units {
                        work.step()?;
                    }
                    Ok::<_, CompileControlError>(())
                })?
                .is_ok());
        }
        Ok(matches!(
            ty.kind(),
            Scalar(_)
                | String
                | Binary
                | BoundedCharacter(_)
                | Temporal(_)
                | Nominal(ValueLogicalType::Uuid | ValueLogicalType::LargeInt)
        ))
    }
}

fn orderable(
    ty: &ValueTypeRef,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, CompileControlError> {
    work.step()?;
    Ok(match ty.kind() {
        ValueKind::List(item) => orderable(item, work)?,
        ValueKind::Struct(fields) => {
            for field in fields {
                if !orderable(field.value_type(), work)? {
                    return Ok(false);
                }
            }
            true
        }
        ValueKind::Scalar(_)
        | ValueKind::String
        | ValueKind::Binary
        | ValueKind::BoundedCharacter(_)
        | ValueKind::Temporal(_)
        | ValueKind::Nominal(
            ValueLogicalType::Uuid | ValueLogicalType::LargeInt | ValueLogicalType::Number,
        ) => true,
        _ => false,
    })
}

impl super::Signature {
    pub(crate) fn validate_authored(&self, has_hook: bool) -> Result<(), &'static str> {
        use TypeSpec::{Comparison, Decimal128Of, Extrema};
        if let TypeSpec::IntervalDifference(precision) = self.ret {
            let [left, right] = self.args.as_slice() else {
                return Err("a temporal difference requires two operands");
            };
            if self.variadic
                || left != right
                || !matches!(left,
                TypeSpec::Time(p) | TypeSpec::TimeWithTimeZone(p)
                | TypeSpec::Timestamp(p) | TypeSpec::TimestampWithTimeZone(p)
                if *p == precision)
            {
                return Err("a temporal difference requires one shared temporal precision");
            }
        }
        if let TypeSpec::DecimalResult(template) = self.ret {
            let matches = match template {
                DecimalResult::Arithmetic => {
                    matches!(self.args.as_slice(), [Decimal128Of(a), Decimal128Of(b)] if a != b)
                }
                DecimalResult::Integral => matches!(self.args.as_slice(), [Decimal128Of(_)]),
                DecimalResult::Rescaled => {
                    matches!(self.args.as_slice(), [Decimal128Of(_), TypeSpec::Int32])
                }
            };
            if !matches || self.variadic || !has_hook {
                return Err(
                    "derived decimal requires the declared decimal operands and a result hook",
                );
            }
        }
        for argument in &self.args {
            match argument {
                TypeSpec::IntervalDifference(_) => {
                    return Err("a temporal difference is a result type");
                }
                TypeSpec::LargeInt if self.variadic || self.args.len() != 1 => {
                    return Err("explicit large integer operands require a unary signature");
                }
                Comparison(_)
                    if self.variadic
                        || !matches!(self.args.as_slice(), [Comparison(a), Comparison(b)] if a == b)
                        || self.ret != TypeSpec::Boolean
                        || self.requirement.is_none() =>
                {
                    return Err("comparison requires a pair, a boolean result and an operation");
                }
                Extrema(name)
                    if !self.variadic
                        || self.args.len() != 1
                        || self.ret != TypeSpec::Any(name) =>
                {
                    return Err("extrema requires a non-empty homogeneous variadic signature");
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub(crate) fn preserves_array_pair(
        &self,
        actuals: crate::binding_control::ScalarTypes<'_>,
    ) -> bool {
        matches!(
            self.args.as_slice(),
            [
                TypeSpec::Comparison(ComparisonDomain::Equality),
                TypeSpec::Comparison(ComparisonDomain::Equality)
            ]
        ) && actuals.len() == 2
            && actuals
                .iter()
                .all(crate::PreparedComparisonRecipe::supports_array_equality_operand)
    }

    pub(crate) fn admits_pair_or_sequence(
        &self,
        bound: &[FunctionValueType],
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<bool, CompileControlError> {
        // Arrow permits negative scales. SQL decimal arithmetic and rounding
        // only accept the Trino domain 0 <= scale <= precision.
        if (matches!(self.ret, TypeSpec::DecimalResult(_))
            || matches!(
                self.args.as_slice(),
                [TypeSpec::Decimal128Of(_), TypeSpec::Int32]
            ))
            && bound
                .iter()
                .any(|ty| matches!(ty.data_type(), DataType::Decimal128(_, s) if *s < 0))
        {
            return Ok(false);
        }
        match self.args.as_slice() {
            [TypeSpec::Comparison(left), TypeSpec::Comparison(right)] if left == right => {
                Ok(left.admits(&bound[0], work)? && right.admits(&bound[1], work)?)
            }
            [TypeSpec::Extrema(_)] => orderable(bound[0].value_type(), work),
            _ => Ok(true),
        }
    }

    pub(crate) fn require_operations(
        &self,
        arguments: &[FunctionValueType],
        result: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), FunctionBindingError> {
        if let [TypeSpec::Extrema(_)] = self.args.as_slice()
            && !crate::comparison::ExtremaOrder::supports(
                result.value_type(),
                result.data_type(),
                || work.step(),
            )?
        {
            return Err(FunctionBindingError::NoMatchingOverload);
        }
        if let Some(require) = self.requirement {
            work.flush()?;
            require(arguments, result, work)?;
        }
        Ok(())
    }
}

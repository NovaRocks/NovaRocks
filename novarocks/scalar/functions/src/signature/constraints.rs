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
    ComparisonDomain, CompileCheckpoints, CompileControlError, IntervalField, IntervalQualifier,
    KeyRelation, TemporalPrecision, TemporalType, ValueKind, ValueLogicalType, ValueTypeRef,
};

/// Independent interval fields or a fixed range for a date/time shift.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IntervalPattern {
    DayTime,
    YearMonth,
    DayToSecond,
    YearToMonth,
    /// Display the parameterized interval family while retaining the source qualifier.
    DayTimeStep,
    YearMonthStep,
}

impl IntervalPattern {
    pub(super) fn key(self) -> &'static str {
        match self {
            Self::DayTime => "interval-dt",
            Self::YearMonth => "interval-ym",
            Self::DayToSecond => "interval-day-second",
            Self::YearToMonth => "interval-year-month",
            Self::DayTimeStep => "interval-dt-step",
            Self::YearMonthStep => "interval-ym-step",
        }
    }

    pub(super) fn public_sql(self) -> &'static str {
        match self {
            Self::DayTime => "interval day to second",
            Self::YearMonth => "interval year to month",
            Self::DayToSecond | Self::DayTimeStep => "interval day(q) to second(r)",
            Self::YearToMonth | Self::YearMonthStep => "interval year(q) to month",
        }
    }

    pub(super) fn target<E>(
        self,
        source: &FunctionValueType,
        mode: BindMode,
    ) -> Result<Option<TemporalType>, Failure<E>> {
        let year_month = matches!(
            self,
            Self::YearMonth | Self::YearToMonth | Self::YearMonthStep
        );
        let (start, end) = if year_month {
            (IntervalField::Year, IntervalField::Month)
        } else {
            (IntervalField::Day, IntervalField::Second)
        };
        let actual = match source.value_type().kind() {
            ValueKind::Temporal(TemporalType::Interval(q)) if q.is_year_month() == year_month => {
                if matches!(
                    self,
                    Self::DayTime | Self::YearMonth | Self::DayTimeStep | Self::YearMonthStep
                ) {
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
    pub(crate) fn temporal_at(&self, precision: TemporalPrecision) -> TemporalType {
        match self {
            Self::Time(_) => TemporalType::Time(precision),
            Self::TimeWithTimeZone(_) => TemporalType::TimeWithTimeZone(precision),
            Self::Timestamp(_) => TemporalType::Timestamp(precision),
            Self::TimestampWithTimeZone(_) => TemporalType::TimestampWithTimeZone(precision),
            _ => unreachable!("only clock patterns have a precision variable"),
        }
    }

    pub(super) fn temporal_precision(
        &self,
        ty: &FunctionValueType,
        bound: Option<TemporalPrecision>,
        mode: BindMode,
    ) -> Option<TemporalPrecision> {
        let actual = ty.value_type().kind();
        let precision = match mode {
            BindMode::Strict => ty.value_type().temporal()?.precision(),
            BindMode::TrinoCoercion => {
                // Only a leading UNKNOWN supplies default precision. A later
                // UNKNOWN unifies with the already bound clock as-is.
                let seed = bound.unwrap_or_else(|| {
                    if actual == &ValueKind::Scalar(DataType::Null) {
                        TemporalPrecision::DEFAULT
                    } else {
                        TemporalPrecision::WHOLE_SECONDS
                    }
                });
                let formal = ValueKind::Temporal(self.temporal_at(seed));
                let ValueKind::Temporal(common) =
                    novarocks_scalar_types::trino_common_scalar_kind(&formal, actual)?
                else {
                    return None;
                };
                return (self.temporal_at(common.precision()) == common)
                    .then_some(common.precision());
            }
        };
        (actual == &ValueKind::Temporal(self.temporal_at(precision))).then_some(precision)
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

fn admits_comparison(
    domain: ComparisonDomain,
    value: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, CompileControlError> {
    use ValueKind::*;
    let ty = value.value_type();
    if domain == ComparisonDomain::FloatEquality {
        return Ok(matches!(
            ty.kind(),
            Scalar(DataType::Float32 | DataType::Float64)
        ));
    }
    if crate::PreparedCompositeComparisonRecipe::uses_typed_key_relation(value) {
        let relation = match domain {
            ComparisonDomain::Equality => KeyRelation::Equal,
            ComparisonDomain::Identity => KeyRelation::Identical,
            ComparisonDomain::Ordering => {
                return Ok(value.logical_type() == ValueLogicalType::Number);
            }
            ComparisonDomain::FloatEquality => unreachable!(),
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
            | Nominal(
                ValueLogicalType::Uuid | ValueLogicalType::IpAddress | ValueLogicalType::LargeInt
            )
    ))
}

pub(super) fn orderable(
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
            ValueLogicalType::Uuid
            | ValueLogicalType::IpAddress
            | ValueLogicalType::LargeInt
            | ValueLogicalType::Number,
        ) => true,
        _ => false,
    })
}

impl super::Signature {
    pub(crate) fn validate_authored(&self, has_hook: bool) -> Result<(), &'static str> {
        use TypeSpec::{Comparison, Decimal128Of, Extrema};
        self.validate_nested(has_hook)?;
        if matches!(
            self.ret,
            TypeSpec::JsonText
                | TypeSpec::JsonBinary
                | TypeSpec::JsonDocument
                | TypeSpec::SqlDecimal
        ) {
            return Err("a direct input pattern cannot declare a result");
        }
        if self.explicit_result_layout && !matches!(self.ret, TypeSpec::Utf8 | TypeSpec::Binary) {
            return Err("an explicit byte layout requires a VARCHAR or VARBINARY result");
        }
        if let Some(groups) = self.json_groups {
            let valid = match groups {
                super::JsonGroups::Array => self.args == [TypeSpec::Json],
                super::JsonGroups::Pairs => self.args == [TypeSpec::JsonText, TypeSpec::Json],
            };
            if !valid || !self.variadic || self.ret != TypeSpec::Json {
                return Err("invalid JSON constructor signature");
            }
        }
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
        // Arrow also permits negative scales outside the SQL decimal domain.
        if (matches!(self.ret, TypeSpec::DecimalResult(_))
            || matches!(
                self.args.as_slice(),
                [TypeSpec::Decimal128Of(_), TypeSpec::Int32]
            ))
            && bound
                .iter()
                .any(|ty| matches!(ty.data_type(), DataType::Decimal128(p, s) if !super::sql_decimal(*p, *s)))
        {
            return Ok(false);
        }
        match self.args.as_slice() {
            [TypeSpec::Comparison(left), TypeSpec::Comparison(right)] if left == right => {
                Ok(admits_comparison(*left, &bound[0], work)?
                    && admits_comparison(*right, &bound[1], work)?)
            }
            [TypeSpec::Extrema(_)] => orderable(bound[0].value_type(), work),
            _ => Ok(true),
        }
    }

    pub(crate) fn require_operations(
        &self,
        overload: &crate::FunctionOverloadId,
        arguments: &[FunctionValueType],
        result: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), FunctionBindingError> {
        self.require_operations_in::<std::convert::Infallible>(
            overload, arguments, result, None, work,
        )
        .map_err(crate::FunctionBindingCreationFailure::into_pure)
    }

    pub(crate) fn require_operations_in<H>(
        &self,
        overload: &crate::FunctionOverloadId,
        arguments: &[FunctionValueType],
        result: &FunctionValueType,
        mut creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), crate::FunctionBindingCreationFailure<H>> {
        if let [TypeSpec::Extrema(_)] = self.args.as_slice()
            && !crate::comparison::ExtremaOrder::supports(
                result.value_type(),
                result.data_type(),
                || work.step(),
            )?
        {
            return Err(FunctionBindingError::NoMatchingOverload.into());
        }
        for &(path, operation) in &self.operations {
            work.step()?;
            operation.check(
                path,
                arguments,
                overload,
                crate::scalar_construction::borrow_creator(&mut creation),
                work,
            )?;
        }
        if let Some(require) = self.requirement {
            work.flush()?;
            require(arguments, result, work)?;
        }
        Ok(())
    }
}

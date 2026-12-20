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

use super::datetime::PreparedDatetimeTemplate;
use super::number::{self, ItemMethod, Operand};
use super::{
    PathAuthorError, PathDataError, PathItem, PathOperation, PathOperations, PathResolution,
    PathScalar, regex::PreparedJsonRegex,
};
use crate::KernelFailure;
use crate::json_sql::read_scalar;
use crate::json_value::{JsonWork, Scalar};
use crate::kernel_control::internal;
use crate::temporal_cast::Facts;
use arrow_schema::DataType;
use novarocks_constant_types::ConstantValue;
use novarocks_function_types::json_path::*;
use novarocks_scalar_types::{
    ArithmeticOperator, CompileCheckpoints, FunctionId, FunctionOverloadId, FunctionValueType,
    trino_can_coerce_scalar,
};
use std::cmp::Ordering;

pub struct PreparedPathOperations<'a, C> {
    path: &'a JsonPathCall<C>,
    literals: &'a [(JsonPathNodeId, ConstantValue)],
    regex: &'a [(JsonPathNodeId, PreparedJsonRegex)],
    datetimes: &'a [(JsonPathNodeId, PreparedDatetimeTemplate)],
    time: Facts,
}

impl<'a, C> PreparedPathOperations<'a, C> {
    pub(super) fn new(
        path: &'a JsonPathCall<C>,
        literals: &'a [(JsonPathNodeId, ConstantValue)],
        regex: &'a [(JsonPathNodeId, PreparedJsonRegex)],
        datetimes: &'a [(JsonPathNodeId, PreparedDatetimeTemplate)],
        time: Facts,
    ) -> Self {
        Self {
            path,
            literals,
            regex,
            datetimes,
            time,
        }
    }

    fn step(&self, id: JsonPathNodeId) -> Result<&JsonPathStep<C>, KernelFailure> {
        self.path
            .node(id)
            .map(|node| &node.step)
            .ok_or_else(|| internal("prepared SQL/JSON path operation is absent"))
    }
}

type RowResult<'a> = Result<PathItem<'a>, PathDataError<'a>>;

impl<'a, C, W: JsonWork> PathOperations<'a, C, W> for PreparedPathOperations<'a, C> {
    fn literal(
        &self,
        node: JsonPathNodeId,
        _literal: &'a C,
        ty: &FunctionValueType,
        work: &mut W,
    ) -> Result<PathItem<'a>, KernelFailure> {
        work.step()?;
        let index = self
            .literals
            .binary_search_by_key(&node.get(), |item| item.0.get())
            .map_err(|_| internal("SQL/JSON literal lost its original constant address"))?;
        let literal = &self.literals[index].1;
        let value = read_scalar(
            literal.pool().array().as_ref(),
            ty,
            literal.ordinal() as usize,
        )?;
        Ok(value.map_or(PathItem::Null, PathItem::Scalar))
    }

    fn unary(
        &self,
        id: JsonPathNodeId,
        operand: PathScalar<'a>,
        work: &mut W,
    ) -> Result<RowResult<'a>, KernelFailure> {
        let JsonPathStep::Unary { op, .. } = self.step(id)? else {
            return Err(internal(
                "SQL/JSON unary operation does not match its recipe",
            ));
        };
        if *op == JsonPathUnary::Plus {
            return Ok(if numeric(operand.as_native()) {
                Ok(match operand {
                    PathScalar::JsonValue(value) => PathItem::Scalar(value),
                    PathScalar::Number(value) => PathItem::Number(value),
                })
            } else {
                Err(PathDataError::Type("NUMBER"))
            });
        }
        unary_numeric(operand, ItemMethod::Negate, work)
    }

    fn binary(
        &self,
        id: JsonPathNodeId,
        left: PathScalar<'a>,
        right: PathScalar<'a>,
        work: &mut W,
    ) -> Result<RowResult<'a>, KernelFailure> {
        let JsonPathStep::Binary { op, .. } = self.step(id)? else {
            return Err(internal(
                "SQL/JSON binary operation does not match its recipe",
            ));
        };
        arithmetic(*op, left.as_native(), right.as_native(), work)
    }

    fn compare(
        &self,
        id: JsonPathNodeId,
        left: PathScalar<'a>,
        right: PathScalar<'a>,
        work: &mut W,
    ) -> Result<Option<bool>, KernelFailure> {
        let JsonPathStep::Comparison { op, .. } = self.step(id)? else {
            return Err(internal("SQL/JSON comparison does not match its recipe"));
        };
        let ordering = compare(left.as_native(), right.as_native(), self.time, work)?;
        Ok(ordering.map(|ordering| match op {
            JsonPathComparison::Equal => ordering == Ordering::Equal,
            JsonPathComparison::NotEqual => ordering != Ordering::Equal,
            JsonPathComparison::Less => ordering == Ordering::Less,
            JsonPathComparison::LessEqual => ordering != Ordering::Greater,
            JsonPathComparison::Greater => ordering == Ordering::Greater,
            JsonPathComparison::GreaterEqual => ordering != Ordering::Less,
        }))
    }

    fn method(
        &self,
        id: JsonPathNodeId,
        operand: PathScalar<'a>,
        work: &mut W,
    ) -> Result<RowResult<'a>, KernelFailure> {
        let JsonPathStep::Method { method, .. } = self.step(id)? else {
            return Err(internal("SQL/JSON item method does not match its recipe"));
        };
        match method {
            JsonPathMethod::Double(_) => Ok(numeric_or_text_double(operand.as_native(), work)?
                .map(|value| PathItem::Scalar(Scalar::Double(value)))
                .ok_or(PathDataError::Type("NUMBER or character string"))),
            JsonPathMethod::Ceiling(_) => unary_numeric(operand, ItemMethod::Ceiling, work),
            JsonPathMethod::Floor(_) => unary_numeric(operand, ItemMethod::Floor, work),
            JsonPathMethod::Abs(_) => unary_numeric(operand, ItemMethod::Abs, work),
            JsonPathMethod::Datetime { template, .. } => {
                let PathScalar::JsonValue(Scalar::String(text)) = operand else {
                    return Ok(Err(PathDataError::Type("character string")));
                };
                let result = if template.is_some() {
                    let index = self
                        .datetimes
                        .binary_search_by_key(&id.get(), |(id, _)| id.get())
                        .map_err(|_| internal("prepared datetime template is absent"))?;
                    self.datetimes[index].1.evaluate(text, work)?
                } else {
                    super::datetime::evaluate(text, work)?
                };
                Ok(result.map(PathItem::Scalar).ok_or(PathDataError::Datetime))
            }
            _ => Err(internal(
                "scalar recipe was requested for a structural JSON path method",
            )),
        }
    }

    fn subscript(
        &self,
        operand: PathScalar<'a>,
        work: &mut W,
    ) -> Result<Result<i32, PathDataError<'a>>, KernelFailure> {
        let value = operand.as_native();
        let index = match value {
            Scalar::Double(value) => round_index(value),
            Scalar::Real(value) => round_index(f64::from(value)),
            other => match exact(other) {
                Some(operand) => number::rounded(operand, work)?,
                None => None,
            },
        };
        Ok(index.ok_or(PathDataError::Subscript))
    }

    fn regex(&self, id: JsonPathNodeId, text: &str, work: &mut W) -> Result<bool, KernelFailure> {
        let index = self
            .regex
            .binary_search_by_key(&id.get(), |(id, _)| id.get())
            .map_err(|_| internal("prepared SQL/JSON path regex is absent"))?;
        self.regex[index].1.is_match(text, work)
    }
}

fn round_index(value: f64) -> Option<i32> {
    let result = value.round();
    (result >= f64::from(i32::MIN) && result <= f64::from(i32::MAX)).then_some(result as i32)
}

pub(super) fn exact(scalar: Scalar<'_>) -> Option<Operand<'_>> {
    Some(match scalar {
        Scalar::TinyInt(value) => Operand::Fixed(value.into(), 0),
        Scalar::SmallInt(value) => Operand::Fixed(value.into(), 0),
        Scalar::Integer(value) => Operand::Fixed(value.into(), 0),
        Scalar::BigInt(value) => Operand::Fixed(value.into(), 0),
        Scalar::Decimal {
            scale, coefficient, ..
        } => Operand::Fixed(coefficient, scale.into()),
        Scalar::Number(value) => Operand::Number(value),
        _ => return None,
    })
}

fn numeric(scalar: Scalar<'_>) -> bool {
    matches!(scalar, Scalar::Double(_) | Scalar::Real(_)) || exact(scalar).is_some()
}

fn integral(scalar: Scalar<'_>) -> Option<(i64, u8)> {
    Some(match scalar {
        Scalar::TinyInt(value) => (value.into(), 8),
        Scalar::SmallInt(value) => (value.into(), 16),
        Scalar::Integer(value) => (value.into(), 32),
        Scalar::BigInt(value) => (value, 64),
        _ => return None,
    })
}

fn signed<'a>(value: i64, width: u8) -> Option<Scalar<'a>> {
    Some(match width {
        8 => Scalar::TinyInt(i8::try_from(value).ok()?),
        16 => Scalar::SmallInt(i16::try_from(value).ok()?),
        32 => Scalar::Integer(i32::try_from(value).ok()?),
        64 => Scalar::BigInt(value),
        _ => return None,
    })
}

fn unary_numeric<'a>(
    operand: PathScalar<'a>,
    method: ItemMethod,
    work: &mut impl JsonWork,
) -> Result<RowResult<'a>, KernelFailure> {
    use ItemMethod::*;
    work.step()?;
    let value = operand.as_native();
    if let Some((value, width)) = integral(value) {
        let selected = match method {
            Negate => value.checked_neg(),
            Abs => value.checked_abs(),
            Floor | Ceiling => Some(value),
        };
        return Ok(selected
            .and_then(|value| signed(value, width))
            .map(PathItem::Scalar)
            .ok_or(PathDataError::Arithmetic));
    }
    let result = match value {
        Scalar::Double(value) => Scalar::Double(match method {
            Negate => -value,
            Abs => {
                if value >= 0.0 {
                    value
                } else {
                    value.abs()
                }
            }
            Floor => value.floor(),
            Ceiling => value.ceil(),
        }),
        Scalar::Real(value) => Scalar::Real(match method {
            Negate => -value,
            Abs => value.abs(),
            Floor => value.floor(),
            Ceiling => value.ceil(),
        }),
        Scalar::Decimal {
            precision,
            scale,
            coefficient,
        } => match method {
            Negate => Scalar::Decimal {
                precision,
                scale,
                coefficient: -coefficient,
            },
            Abs => Scalar::Decimal {
                precision,
                scale,
                coefficient: coefficient.abs(),
            },
            Floor | Ceiling => {
                let divisor = 10i128.pow(scale.into());
                let quotient = coefficient / divisor;
                let remainder = coefficient % divisor;
                let result = match method {
                    Floor if remainder < 0 => quotient - 1,
                    Ceiling if remainder > 0 => quotient + 1,
                    _ => quotient,
                };
                Scalar::Decimal {
                    precision: precision - scale + scale.min(1),
                    scale: 0,
                    coefficient: result,
                }
            }
        },
        Scalar::Number(number) => {
            return Ok(number::item_method(Operand::Number(number), method, work)?
                .map(PathItem::Number)
                .ok_or(PathDataError::Arithmetic));
        }
        _ => return Ok(Err(PathDataError::Type("NUMBER"))),
    };
    Ok(Ok(PathItem::Scalar(result)))
}

fn arithmetic_operator(op: JsonPathBinary) -> ArithmeticOperator {
    match op {
        JsonPathBinary::Add => ArithmeticOperator::Add,
        JsonPathBinary::Subtract => ArithmeticOperator::Subtract,
        JsonPathBinary::Multiply => ArithmeticOperator::Multiply,
        JsonPathBinary::Divide => ArithmeticOperator::Divide,
        JsonPathBinary::Remainder => ArithmeticOperator::Modulo,
    }
}

fn decimal(s: Scalar<'_>) -> Option<(u8, i8, i128)> {
    match s {
        Scalar::Decimal {
            coefficient,
            precision,
            scale,
        } => Some((precision, scale as i8, coefficient)),
        s => integral(s).and_then(|(value, width)| {
            let precision = match width {
                8 => 3,
                16 => 5,
                32 => 10,
                64 => 19,
                _ => return None,
            };
            Some((precision, 0, value.into()))
        }),
    }
}

fn arithmetic<'a>(
    op: JsonPathBinary,
    left: Scalar<'_>,
    right: Scalar<'_>,
    work: &mut impl JsonWork,
) -> Result<RowResult<'a>, KernelFailure> {
    use JsonPathBinary::*;
    work.step()?;
    if !numeric(left) || !numeric(right) {
        return Ok(Err(PathDataError::Type("NUMBER")));
    }
    if matches!(left, Scalar::Number(_)) || matches!(right, Scalar::Number(_)) {
        let a = number_operand(left);
        let b = number_operand(right);
        return Ok(number::binary(op, a.operand(), b.operand(), work)?
            .map(PathItem::Number)
            .ok_or(PathDataError::Arithmetic));
    }
    if matches!(left, Scalar::Double(_) | Scalar::Real(_))
        || matches!(right, Scalar::Double(_) | Scalar::Real(_))
    {
        let a = numeric_or_text_double(left, work)?
            .ok_or_else(|| internal("numeric left value has no double view"))?;
        let b = numeric_or_text_double(right, work)?
            .ok_or_else(|| internal("numeric right value has no double view"))?;
        let value = if matches!(left, Scalar::Double(_)) || matches!(right, Scalar::Double(_)) {
            Scalar::Double(match op {
                Add => a + b,
                Subtract => a - b,
                Multiply => a * b,
                Divide => a / b,
                Remainder => a % b,
            })
        } else {
            let (a, b) = (a as f32, b as f32);
            Scalar::Real(match op {
                Add => a + b,
                Subtract => a - b,
                Multiply => a * b,
                Divide => a / b,
                Remainder => a % b,
            })
        };
        return Ok(Ok(PathItem::Scalar(value)));
    }
    if matches!(left, Scalar::Decimal { .. }) || matches!(right, Scalar::Decimal { .. }) {
        let Some((ap, as_, a)) = decimal(left) else {
            return Ok(Err(PathDataError::Arithmetic));
        };
        let Some((bp, bs, b)) = decimal(right) else {
            return Ok(Err(PathDataError::Arithmetic));
        };
        let operator = arithmetic_operator(op);
        let DataType::Decimal128(precision, scale) =
            crate::arithmetic::trino_decimal::result_type(operator, (ap, as_), (bp, bs))
        else {
            return Err(internal(
                "Trino decimal result has a different physical type",
            ));
        };
        let recipe = crate::arithmetic::trino_decimal::DecimalArithmetic::prepare(
            operator,
            (ap, as_),
            (bp, bs),
        );
        return Ok(recipe
            .evaluate(a, b)
            .map(|coefficient| {
                PathItem::Scalar(Scalar::Decimal {
                    precision,
                    scale: scale as u8,
                    coefficient,
                })
            })
            .map_err(|_| PathDataError::Arithmetic));
    }
    let (Some((a, aw)), Some((b, bw))) = (integral(left), integral(right)) else {
        return Ok(Err(PathDataError::Type("NUMBER")));
    };
    let integer = match op {
        Add => a.checked_add(b),
        Subtract => a.checked_sub(b),
        Multiply => a.checked_mul(b),
        Divide => a.checked_div(b),
        Remainder => a.checked_rem(b),
    };
    Ok(integer
        .and_then(|value| signed(value, aw.max(bw)))
        .map(PathItem::Scalar)
        .ok_or(PathDataError::Arithmetic))
}

enum ExtendedNumber<'a> {
    Borrowed(Operand<'a>),
    FromFloat(number::FloatNumber),
}
impl ExtendedNumber<'_> {
    fn operand(&self) -> Operand<'_> {
        match self {
            Self::Borrowed(operand) => *operand,
            Self::FromFloat(float) => float.operand(),
        }
    }
}
fn number_operand(value: Scalar<'_>) -> ExtendedNumber<'_> {
    match value {
        Scalar::Double(value) => ExtendedNumber::FromFloat(number::FloatNumber::new(value)),
        Scalar::Real(value) => ExtendedNumber::FromFloat(number::FloatNumber::new(value.into())),
        other => ExtendedNumber::Borrowed(exact(other).expect("caller proved numeric scalar")),
    }
}

pub(super) fn numeric_or_text_double(
    value: Scalar<'_>,
    work: &mut impl JsonWork,
) -> Result<Option<f64>, KernelFailure> {
    Ok(Some(match value {
        Scalar::Double(value) => value,
        Scalar::Real(value) => value.into(),
        Scalar::TinyInt(value) => value.into(),
        Scalar::SmallInt(value) => value.into(),
        Scalar::Integer(value) => value.into(),
        Scalar::BigInt(value) => value as f64,
        Scalar::Decimal {
            scale, coefficient, ..
        } => f64::from_bits(crate::cast::trino_decimal_to_float_bits(
            coefficient,
            scale,
            crate::cast::TrinoFloatWidth::F64,
        )),
        Scalar::Number(value) => return number::to_double(value, work),
        Scalar::String(value) => return crate::cast::json_path_double_text(value, work),
        _ => return Ok(None),
    }))
}

fn compare(
    left: Scalar<'_>,
    right: Scalar<'_>,
    time: Facts,
    work: &mut impl JsonWork,
) -> Result<Option<Ordering>, KernelFailure> {
    Ok(match (left, right) {
        (Scalar::Boolean(left), Scalar::Boolean(right)) => Some(left.cmp(&right)),
        (Scalar::String(left), Scalar::String(right)) => {
            for (a, b) in left
                .as_bytes()
                .chunks(128)
                .zip(right.as_bytes().chunks(128))
            {
                work.step()?;
                match a.cmp(b) {
                    Ordering::Equal => {}
                    different => return Ok(Some(different)),
                }
            }
            Some(left.len().cmp(&right.len()))
        }
        (Scalar::Date(left), Scalar::Date(right)) => Some(left.cmp(&right)),
        (
            a @ (Scalar::Date(_) | Scalar::Temporal { .. }),
            b @ (Scalar::Date(_) | Scalar::Temporal { .. }),
        ) => super::datetime::compare(a, b, time),
        (a, b) if numeric(a) && numeric(b) => {
            if matches!(a, Scalar::Number(_) | Scalar::Decimal { .. })
                && !matches!(b, Scalar::Double(_) | Scalar::Real(_))
                || matches!(b, Scalar::Number(_) | Scalar::Decimal { .. })
                    && !matches!(a, Scalar::Double(_) | Scalar::Real(_))
                || matches!(a, Scalar::Number(_))
                || matches!(b, Scalar::Number(_))
            {
                let a = number_operand(a);
                let b = number_operand(b);
                Some(number::compare(a.operand(), b.operand(), work)?)
            } else if matches!(a, Scalar::Double(_) | Scalar::Real(_))
                || matches!(b, Scalar::Double(_) | Scalar::Real(_))
            {
                let a = numeric_or_text_double(a, work)?.unwrap_or_default();
                let b = numeric_or_text_double(b, work)?.unwrap_or_default();
                Some(match (a.is_nan(), b.is_nan()) {
                    (true, true) => Ordering::Equal,
                    (true, false) => Ordering::Greater,
                    (false, true) => Ordering::Less,
                    (false, false) => a.partial_cmp(&b).expect("finite ordering"),
                })
            } else {
                let (Some((a, _)), Some((b, _))) = (integral(a), integral(b)) else {
                    return Ok(None);
                };
                Some(a.cmp(&b))
            }
        }
        _ => None,
    })
}

/// The same Functions rules determine static SQL recipes and validate the
/// received program before a task can install it.
pub fn resolve_path_operation(
    operation: PathOperation<'_>,
    arguments: &[Option<&FunctionValueType>],
    target: Option<&FunctionValueType>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<PathResolution, PathAuthorError> {
    use PathOperation::*;
    work.step().map_err(PathAuthorError::Control)?;
    let (domain, rules, failure, name) = operation_policy(operation);
    let dependencies = match (operation, arguments) {
        (Compare(_), [left, right]) => comparison_dependencies(*left, *right),
        (ValueConversion, [source]) => target
            .map_or(crate::temporal_cast::Dependencies::None, |target| {
                conversion_dependencies(*source, target)
            }),
        _ => crate::temporal_cast::Dependencies::None,
    };
    let environment = dependencies
        .keys()
        .iter()
        .map(|key| {
            use novarocks_scalar_types::{SemanticParameterKey, SemanticParameterRef};
            match key {
                SemanticParameterKey::StatementStartUtc => {
                    Ok(SemanticParameterRef::STATEMENT_START)
                }
                SemanticParameterKey::TimeZone => Ok(SemanticParameterRef::STATEMENT_TIME_ZONE),
                SemanticParameterKey::Locale => Err(PathAuthorError::Invalid(
                    "SQL/JSON path cannot depend on locale".into(),
                )),
            }
        })
        .collect::<Result<_, _>>()?;
    for argument in arguments.iter().flatten() {
        work.step().map_err(PathAuthorError::Control)?;
        let valid = match domain {
            JsonPathTypeDomain::Numeric => numeric_type(argument),
            JsonPathTypeDomain::TextOrNumeric => character_type(argument) || numeric_type(argument),
            JsonPathTypeDomain::Text => character_type(argument),
            _ => true,
        };
        if !valid {
            return Err(PathAuthorError::Invalid(format!(
                "invalid SQL operand type for JSON path {name}"
            )));
        }
    }
    let value_type = match operation {
        Double => Some(FunctionValueType::new(DataType::Float64, false)),
        Compare(_) => Some(FunctionValueType::new(DataType::Boolean, true)),
        ValueConversion => {
            let target = target
                .ok_or_else(|| PathAuthorError::Invalid("JSON_VALUE has no result type".into()))?;
            if let [Some(source)] = arguments
                && !value_conversion_supported(source, target)
            {
                return Err(PathAuthorError::Invalid(
                    "JSON path result cannot be converted to RETURNING type".into(),
                ));
            }
            Some(target.clone())
        }
        Datetime(Some(template)) => Some(super::datetime::resolve_type(template, work)?),
        Datetime(None) => None,
        Binary(op) => match arguments {
            [Some(left), Some(right)] => Some(FunctionValueType::new(
                binary_result_type(op, left.data_type(), right.data_type())?,
                false,
            )),
            _ => None,
        },
        Ceiling | Floor => match arguments {
            [Some(value)] => Some(match value.data_type() {
                DataType::Decimal128(p, s) => FunctionValueType::new(
                    DataType::Decimal128(p - *s as u8 + (*s as u8).min(1), 0),
                    false,
                ),
                _ => (*value).clone(),
            }),
            _ => None,
        },
        Unary(_) | Abs => arguments.first().and_then(|arg| *arg).cloned(),
    };
    let dispatch = if arguments.iter().all(Option::is_some)
        && let Some(result) = &value_type
    {
        let inputs: Box<[_]> = arguments
            .iter()
            .flatten()
            .map(|ty| (**ty).clone())
            .collect();
        let function = FunctionId::try_new(format!("builtin.scalar/__json_path_{name}/v1"))
            .map_err(|error| PathAuthorError::Invalid(error.to_string()))?;
        let overload =
            FunctionOverloadId::try_new(format!("builtin.scalar/__json_path_{name}/value-v1"))
                .map_err(|error| PathAuthorError::Invalid(error.to_string()))?;
        JsonPathDispatch::Static(Box::new(JsonPathStaticRecipe {
            operation: JsonPathScalarRecipe {
                function,
                overload,
                arguments: inputs,
                result: result.clone(),
            },
            conversions: vec![None; arguments.len()].into_boxed_slice(),
            environment,
        }))
    } else {
        JsonPathDispatch::Dynamic(JsonPathDynamicDispatch {
            domain,
            rules,
            failure,
            environment,
        })
    };
    Ok(PathResolution {
        dispatch,
        value_type,
    })
}

fn conversion_dependencies(
    source: Option<&FunctionValueType>,
    target: &FunctionValueType,
) -> crate::temporal_cast::Dependencies {
    use crate::temporal_cast::{Dependencies as D, Pair, Type};
    use novarocks_scalar_types::TemporalType;
    if let Some(source) = source {
        return Pair::bind(source, target).map_or(D::None, |cast| cast.dependencies);
    }
    match Type::project(target).and_then(Type::temporal) {
        Some(
            TemporalType::TimeWithTimeZone(_)
            | TemporalType::Timestamp(_)
            | TemporalType::TimestampWithTimeZone(_),
        ) => D::Clock,
        _ => D::None,
    }
}

fn comparison_dependencies(
    left: Option<&FunctionValueType>,
    right: Option<&FunctionValueType>,
) -> crate::temporal_cast::Dependencies {
    use crate::temporal_cast::Dependencies as D;
    use novarocks_scalar_types::TemporalType::{
        Time, TimeWithTimeZone, Timestamp, TimestampWithTimeZone,
    };
    let temporal = |ty: &FunctionValueType| ty.value_type().temporal();
    let date = |ty: &FunctionValueType| ty.data_type() == &DataType::Date32;
    match (left, right) {
        (None, None) => D::Clock,
        (Some(ty), None) | (None, Some(ty)) => match temporal(ty) {
            Some(Time(_) | TimeWithTimeZone(_)) => D::Clock,
            Some(Timestamp(_) | TimestampWithTimeZone(_)) => D::Zone,
            _ if date(ty) => D::Zone,
            _ => D::None,
        },
        (Some(left), Some(right)) => match (temporal(left), temporal(right)) {
            (Some(Time(_)), Some(TimeWithTimeZone(_)))
            | (Some(TimeWithTimeZone(_)), Some(Time(_))) => D::Clock,
            (Some(Timestamp(_)), Some(TimestampWithTimeZone(_)))
            | (Some(TimestampWithTimeZone(_)), Some(Timestamp(_))) => D::Zone,
            (Some(TimestampWithTimeZone(_)), _) if date(right) => D::Zone,
            (_, Some(TimestampWithTimeZone(_))) if date(left) => D::Zone,
            _ => D::None,
        },
    }
}

fn operation_policy(
    operation: PathOperation<'_>,
) -> (
    JsonPathTypeDomain,
    JsonPathDispatchRules,
    JsonPathDataFailure,
    &'static str,
) {
    use JsonPathDataFailure::{Path, ScalarResult as ResultFailure, UnknownPredicate};
    use JsonPathDispatchRules::{Arithmetic, Comparison, ItemConversion};
    use JsonPathTypeDomain::*;
    use PathOperation::*;
    match operation {
        Unary(op) => (
            Numeric,
            Arithmetic,
            Path,
            match op {
                JsonPathUnary::Plus => "plus",
                JsonPathUnary::Minus => "negate",
            },
        ),
        Binary(op) => (
            Numeric,
            Arithmetic,
            Path,
            match op {
                JsonPathBinary::Add => "add",
                JsonPathBinary::Subtract => "subtract",
                JsonPathBinary::Multiply => "multiply",
                JsonPathBinary::Divide => "divide",
                JsonPathBinary::Remainder => "remainder",
            },
        ),
        Compare(op) => (
            Comparable,
            Comparison,
            UnknownPredicate,
            match op {
                JsonPathComparison::Equal => "equal",
                JsonPathComparison::NotEqual => "not_equal",
                JsonPathComparison::Less => "less",
                JsonPathComparison::LessEqual => "less_equal",
                JsonPathComparison::Greater => "greater",
                JsonPathComparison::GreaterEqual => "greater_equal",
            },
        ),
        Double => (TextOrNumeric, ItemConversion, Path, "double"),
        Ceiling => (Numeric, ItemConversion, Path, "ceiling"),
        Floor => (Numeric, ItemConversion, Path, "floor"),
        Abs => (Numeric, ItemConversion, Path, "abs"),
        Datetime(_) => (Text, ItemConversion, Path, "datetime"),
        ValueConversion => (
            ScalarResult,
            JsonPathDispatchRules::ValueConversion,
            ResultFailure,
            "value_conversion",
        ),
    }
}

fn character_type(value: &FunctionValueType) -> bool {
    crate::json_sql::is_text(value)
}

fn numeric_type(value: &FunctionValueType) -> bool {
    matches!(
        value.data_type(),
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
    ) && value.value_type().temporal().is_none()
}

fn value_conversion_supported(source: &FunctionValueType, target: &FunctionValueType) -> bool {
    if crate::temporal_cast::Pair::bind(source, target).is_some() {
        return true;
    }
    if character_type(target) || character_type(source) {
        return true;
    }
    if numeric_type(source) && numeric_type(target) {
        return true;
    }
    if *source.data_type() == DataType::Null || source.value_type() == target.value_type() {
        return true;
    }
    (source.data_type() == &DataType::Boolean && numeric_type(target))
        || (target.data_type() == &DataType::Boolean && numeric_type(source))
        || trino_can_coerce_scalar(source.value_type().kind(), target.value_type().kind())
}

fn binary_result_type(
    op: JsonPathBinary,
    left: &DataType,
    right: &DataType,
) -> Result<DataType, PathAuthorError> {
    if matches!(left, DataType::Float64) || matches!(right, DataType::Float64) {
        return Ok(DataType::Float64);
    }
    if matches!(left, DataType::Float32) || matches!(right, DataType::Float32) {
        return Ok(DataType::Float32);
    }
    if matches!(left, DataType::Decimal128(_, _)) || matches!(right, DataType::Decimal128(_, _)) {
        let decimal_type = |value: &DataType| {
            Some(match value {
                DataType::Decimal128(p, s) => (*p, *s),
                DataType::Int8 => (3, 0),
                DataType::Int16 => (5, 0),
                DataType::Int32 => (10, 0),
                DataType::Int64 => (19, 0),
                _ => return None,
            })
        };
        if let (Some(left), Some(right)) = (decimal_type(left), decimal_type(right)) {
            return Ok(crate::arithmetic::trino_decimal::result_type(
                arithmetic_operator(op),
                left,
                right,
            ));
        }
    }
    for ty in [
        DataType::Int64,
        DataType::Int32,
        DataType::Int16,
        DataType::Int8,
    ] {
        if &ty == left || &ty == right {
            return Ok(ty);
        }
    }
    Err(PathAuthorError::Invalid(
        "JSON path arithmetic has invalid static operands".into(),
    ))
}

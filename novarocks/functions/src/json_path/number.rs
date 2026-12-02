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

use crate::KernelFailure;
use crate::json_value::{JsonWork, Number};
use novarocks_function_contract::json_path::JsonPathBinary;
use num_bigint::{BigInt, Sign};
use std::cmp::Ordering;

#[derive(Clone, Copy, Debug)]
pub enum PathNumber {
    Finite {
        scale: i32,
        length: u8,
        coefficient: [u8; 84],
    },
    NaN,
    PositiveInfinity,
    NegativeInfinity,
}

impl PathNumber {
    pub fn as_number(&self) -> Number<'_> {
        match self {
            Self::Finite {
                scale,
                length,
                coefficient,
            } => Number::Finite {
                scale: *scale,
                coefficient: &coefficient[..usize::from(*length)],
            },
            Self::NaN => Number::NaN,
            Self::PositiveInfinity => Number::PositiveInfinity,
            Self::NegativeInfinity => Number::NegativeInfinity,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Operand<'a> {
    Fixed(i128, i32),
    Number(Number<'a>),
}

struct Decimal {
    coefficient: BigInt,
    scale: i32,
}

impl Operand<'_> {
    fn decimal(self) -> Option<Decimal> {
        match self {
            Self::Fixed(coefficient, scale) => Some(Decimal {
                coefficient: coefficient.into(),
                scale,
            }),
            Self::Number(Number::Finite { scale, coefficient }) => Some(Decimal {
                coefficient: BigInt::from_signed_bytes_le(coefficient),
                scale,
            }),
            _ => None,
        }
    }

    fn sign(self) -> Option<Sign> {
        match self {
            Self::Fixed(number, _) => Some(sign(number)),
            Self::Number(Number::Finite { coefficient, .. }) => Some(match coefficient.last() {
                Some(&byte) if byte & 128 != 0 => Sign::Minus,
                Some(0) if coefficient.len() == 1 => Sign::NoSign,
                _ => Sign::Plus,
            }),
            Self::Number(Number::PositiveInfinity) => Some(Sign::Plus),
            Self::Number(Number::NegativeInfinity) => Some(Sign::Minus),
            Self::Number(Number::NaN) => None,
        }
    }

    fn scale(self) -> i32 {
        match self {
            Self::Fixed(_, scale) | Self::Number(Number::Finite { scale, .. }) => scale,
            _ => 0,
        }
    }

    fn special_rank(self) -> i32 {
        match self {
            Self::Number(Number::NaN) => 3,
            Self::Number(Number::PositiveInfinity) => 2,
            Self::Number(Number::NegativeInfinity) => 0,
            _ => 1,
        }
    }
}

fn sign(v: i128) -> Sign {
    match v.cmp(&0) {
        Ordering::Less => Sign::Minus,
        Ordering::Equal => Sign::NoSign,
        Ordering::Greater => Sign::Plus,
    }
}

fn pow10(exponent: u32, work: &mut impl JsonWork) -> Result<BigInt, KernelFailure> {
    let mut power = BigInt::from(1);
    for _ in 0..exponent / 9 {
        work.step()?;
        power *= 1_000_000_000u32;
    }
    power *= 10u32.pow(exponent % 9);
    Ok(power)
}

fn shifted(
    coefficient: BigInt,
    zeros: u32,
    work: &mut impl JsonWork,
) -> Result<BigInt, KernelFailure> {
    if zeros == 0 || coefficient.sign() == Sign::NoSign {
        return Ok(coefficient);
    }
    Ok(coefficient * pow10(zeros, work)?)
}

fn rounded_divide(a: &BigInt, b: &BigInt) -> BigInt {
    let mut quotient = a / b;
    let remainder = (a % b).magnitude() * 2u8;
    if &remainder >= b.magnitude() {
        if a.sign() == b.sign() {
            quotient += 1;
        } else {
            quotient -= 1;
        }
    }
    quotient
}

fn normalize(
    mut decimal: Decimal,
    work: &mut impl JsonWork,
) -> Result<Option<PathNumber>, KernelFailure> {
    let ten = BigInt::from(10);
    loop {
        work.step()?;
        if decimal.coefficient.sign() == Sign::NoSign {
            decimal.scale = 0;
            break;
        }
        if (&decimal.coefficient % &ten).sign() != Sign::NoSign {
            break;
        }
        decimal.coefficient /= &ten;
        decimal.scale -= 1;
    }
    let digits = decimal.coefficient.magnitude().to_str_radix(10).len();
    if digits > 200 {
        let remove = (digits - 200) as u32;
        let divisor = pow10(remove, work)?;
        decimal.coefficient = rounded_divide(&decimal.coefficient, &divisor);
        decimal.scale -= remove as i32;
        return normalize(decimal, work);
    }
    if !(-16_384..=16_383).contains(&decimal.scale) {
        return Ok(None);
    }
    let bytes = decimal.coefficient.to_signed_bytes_le();
    let mut coefficient = [0; 84];
    let Some(target) = coefficient.get_mut(..bytes.len()) else {
        return Err(crate::kernel_control::internal(
            "normalized NUMBER outran original coefficient format",
        ));
    };
    target.copy_from_slice(&bytes);
    Ok(Some(PathNumber::Finite {
        scale: decimal.scale,
        length: bytes.len() as u8,
        coefficient,
    }))
}

/// The NUMBER carrier bounds precision and signed scale. Scale alignment
/// can extend at most one input, then produce quotient/remainder, rounding
/// divisors and decimal conversion temporaries. Cover their simultaneous
/// BigInt digit storage against the existing row operation before entering.
fn storage(a: Operand<'_>, b: Operand<'_>) -> usize {
    let exponent = a.scale().unsigned_abs() + b.scale().unsigned_abs() + 606;
    let bytes = (exponent as usize).div_ceil(2);
    12 * (bytes + 256)
}

pub(super) fn binary(
    op: JsonPathBinary,
    left: Operand<'_>,
    right: Operand<'_>,
    work: &mut impl JsonWork,
) -> Result<Option<PathNumber>, KernelFailure> {
    let _reservation = work.reserve(storage(left, right))?;
    work.step()?;
    let (Some(a), Some(b)) = (left.decimal(), right.decimal()) else {
        if op == JsonPathBinary::Remainder
            && matches!(
                right,
                Operand::Number(Number::NegativeInfinity | Number::PositiveInfinity)
            )
            && let Some(left) = left.decimal()
        {
            return normalize(left, work);
        }
        return Ok(Some(special_binary(op, left, right)));
    };
    let original = match op {
        JsonPathBinary::Add | JsonPathBinary::Subtract | JsonPathBinary::Remainder => {
            let scale = a.scale.max(b.scale);
            let a = shifted(a.coefficient, (scale - a.scale) as u32, work)?;
            let b = shifted(b.coefficient, (scale - b.scale) as u32, work)?;
            let coefficient = match op {
                JsonPathBinary::Add => a + b,
                JsonPathBinary::Subtract => a - b,
                _ if b.sign() == Sign::NoSign => return Ok(None),
                _ => a % b,
            };
            Decimal { coefficient, scale }
        }
        JsonPathBinary::Multiply => Decimal {
            coefficient: a.coefficient * b.coefficient,
            scale: a.scale + b.scale,
        },
        JsonPathBinary::Divide => {
            if b.coefficient.sign() == Sign::NoSign {
                return Ok(None);
            }
            let precision = b.coefficient.magnitude().to_str_radix(10).len() as i32;
            let scale = (a.scale + precision + 1).max(6);
            let extent = scale + b.scale - a.scale;
            let a = shifted(a.coefficient, extent.max(0) as u32, work)?;
            let b = shifted(b.coefficient, (-extent).max(0) as u32, work)?;
            Decimal {
                coefficient: rounded_divide(&a, &b),
                scale,
            }
        }
    };
    normalize(original, work)
}

pub(super) fn compare(
    left: Operand<'_>,
    right: Operand<'_>,
    work: &mut impl JsonWork,
) -> Result<Ordering, KernelFailure> {
    let special = left.special_rank().cmp(&right.special_rank());
    if special != Ordering::Equal || left.special_rank() != 1 {
        return Ok(special);
    }
    let _reservation = work.reserve(storage(left, right))?;
    let (Some(a), Some(b)) = (left.decimal(), right.decimal()) else {
        return Err(crate::kernel_control::internal(
            "NUMBER comparison has an absent finite value",
        ));
    };
    let scale = a.scale.max(b.scale);
    let a = shifted(a.coefficient, (scale - a.scale) as u32, work)?;
    let b = shifted(b.coefficient, (scale - b.scale) as u32, work)?;
    work.step()?;
    Ok(a.cmp(&b))
}

pub(super) fn rounded(
    value: Operand<'_>,
    work: &mut impl JsonWork,
) -> Result<Option<i32>, KernelFailure> {
    let _reservation = work.reserve(storage(value, value))?;
    let Some(value) = value.decimal() else {
        return Ok(None);
    };
    let result = if value.scale <= 0 {
        shifted(value.coefficient, (-value.scale) as u32, work)?
    } else {
        rounded_divide(&value.coefficient, &pow10(value.scale as u32, work)?)
    };
    work.step()?;
    Ok(i32::try_from(result).ok())
}

#[derive(Clone, Copy)]
pub(super) enum ItemMethod {
    Negate,
    Abs,
    Floor,
    Ceiling,
}

pub(super) fn item_method(
    value: Operand<'_>,
    method: ItemMethod,
    work: &mut impl JsonWork,
) -> Result<Option<PathNumber>, KernelFailure> {
    let _reservation = work.reserve(storage(value, value))?;
    let Some(mut decimal) = value.decimal() else {
        let infinity = match value.sign() {
            None => PathNumber::NaN,
            Some(Sign::Minus) if matches!(method, ItemMethod::Abs | ItemMethod::Negate) => {
                PathNumber::PositiveInfinity
            }
            Some(Sign::Plus) if matches!(method, ItemMethod::Negate) => {
                PathNumber::NegativeInfinity
            }
            Some(Sign::Minus) => PathNumber::NegativeInfinity,
            _ => PathNumber::PositiveInfinity,
        };
        return Ok(Some(infinity));
    };
    use ItemMethod::*;
    match method {
        Negate => decimal.coefficient = -decimal.coefficient,
        Abs if decimal.coefficient.sign() == Sign::Minus => {
            decimal.coefficient = -decimal.coefficient
        }
        Floor | Ceiling if decimal.scale > 0 => {
            let divisor = pow10(decimal.scale as u32, work)?;
            let remainder = (&decimal.coefficient % &divisor).sign();
            decimal.coefficient /= divisor;
            match (method, remainder) {
                (Floor, Sign::Minus) => decimal.coefficient -= 1,
                (Ceiling, Sign::Plus) => decimal.coefficient += 1,
                _ => {}
            }
            decimal.scale = 0;
        }
        _ => {}
    }
    normalize(decimal, work)
}

fn special_binary(op: JsonPathBinary, a: Operand<'_>, b: Operand<'_>) -> PathNumber {
    use JsonPathBinary::*;
    let (Some(left), Some(right)) = (a.sign(), b.sign()) else {
        return PathNumber::NaN;
    };
    let left_inf = a.special_rank() != 1;
    let right_inf = b.special_rank() != 1;
    let infinity = |negative| {
        if negative {
            PathNumber::NegativeInfinity
        } else {
            PathNumber::PositiveInfinity
        }
    };
    match op {
        Add | Subtract if left_inf && right_inf => {
            if (left == right) == (op == Add) {
                infinity(left == Sign::Minus)
            } else {
                PathNumber::NaN
            }
        }
        Add | Subtract if left_inf => infinity(left == Sign::Minus),
        Add | Subtract => infinity((right == Sign::Minus) != (op == Subtract)),
        Multiply if left == Sign::NoSign || right == Sign::NoSign => PathNumber::NaN,
        Multiply => infinity((left == Sign::Minus) != (right == Sign::Minus)),
        Divide if left_inf && right_inf => PathNumber::NaN,
        Divide if left_inf => infinity((left == Sign::Minus) != (right == Sign::Minus)),
        Divide => PathNumber::Finite {
            scale: 0,
            length: 1,
            coefficient: [0; 84],
        },
        Remainder => PathNumber::NaN,
    }
}

pub(super) struct FloatNumber {
    coefficient: i64,
    scale: i32,
    special: Option<PathNumber>,
}

impl FloatNumber {
    pub(super) fn new(value: f64) -> Self {
        if value == 0.0 {
            return Self {
                coefficient: 0,
                scale: 0,
                special: None,
            };
        }
        match crate::json_value::java_double_decimal(value) {
            Some((coefficient, exponent)) => Self {
                coefficient,
                scale: exponent,
                special: None,
            },
            None => Self {
                coefficient: 0,
                scale: 0,
                special: Some(if value.is_nan() {
                    PathNumber::NaN
                } else if value.is_sign_negative() {
                    PathNumber::NegativeInfinity
                } else {
                    PathNumber::PositiveInfinity
                }),
            },
        }
    }

    pub(super) fn operand(&self) -> Operand<'_> {
        self.special.as_ref().map_or(
            Operand::Fixed(self.coefficient.into(), self.scale),
            |special| Operand::Number(special.as_number()),
        )
    }
}

pub(super) fn to_double(
    value: Number<'_>,
    work: &mut impl JsonWork,
) -> Result<Option<f64>, KernelFailure> {
    use std::fmt::Write;
    Ok(Some(match value {
        Number::NaN => f64::NAN,
        Number::PositiveInfinity => f64::INFINITY,
        Number::NegativeInfinity => f64::NEG_INFINITY,
        Number::Finite { coefficient, scale } => {
            let (digits, negative) = crate::json_value::number_digits(coefficient, work).map_err(
                |error| match error {
                    crate::json_value::JsonError::Host(failure) => failure,
                    crate::json_value::JsonError::Value(failure) => {
                        KernelFailure::from_domain(failure)
                    }
                    _ => crate::kernel_control::internal("unexpected NUMBER coefficient error"),
                },
            )?;
            let mut text = crate::json_value::FixedText::<216>::new();
            let sign = if negative { "-" } else { "" };
            write!(text, "{sign}{}e{}", digits.as_str(), -scale).map_err(|_| {
                crate::kernel_control::internal(
                    "NUMBER exponent render exceeded its fixed capacity",
                )
            })?;
            return Ok(text.as_str().parse().ok());
        }
    }))
}

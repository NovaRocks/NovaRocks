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

//! Convert each SQL field once, before parsing or replaying any directive.
use super::{Calendar, Number, RowFailure, RowWork, invalid};
use arrow_schema::DataType;
use novarocks_functions::authoring::row::{
    BigInt, Boolean, Date, Decimal128, Double, Integer, NestedValue, Real, SmallInt, Temporal,
    Text, TinyInt,
};
use novarocks_scalar_types::{CharacterKind, ValueKind};

#[derive(Clone, Copy)]
pub(super) enum Argument<'a> {
    Null,
    Boolean(bool),
    Text(&'a str, usize),
    Number(Number),
    Temporal(Calendar),
}

impl<'a> Argument<'a> {
    pub fn read(value: NestedValue<'a, '_>, work: &RowWork<'_>) -> Result<Self, RowFailure> {
        if value.is_null() {
            return Ok(Self::Null);
        }
        let missing = || invalid("Non-null format argument has no value");
        let binding = value.binding();
        let kind = binding.value_type().kind();
        if matches!(kind, ValueKind::Temporal(_)) {
            return Ok(Self::Temporal(Calendar::temporal(
                value.read::<Temporal>()?.ok_or_else(missing)?,
                work,
            )?));
        }
        let number = match binding.data_type() {
            DataType::Date32 => {
                return Ok(Self::Temporal(Calendar::date(
                    value.read::<Date>()?.ok_or_else(missing)?,
                )));
            }
            DataType::Boolean => {
                return Ok(Self::Boolean(value.read::<Boolean>()?.ok_or_else(missing)?));
            }
            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => {
                let text = value.read::<Text>()?.ok_or_else(missing)?.as_str()?;
                let mut spaces = 0;
                if let ValueKind::BoundedCharacter(c) = kind
                    && c.kind() == CharacterKind::Char
                {
                    let mut stored = 0;
                    for _ in text.chars() {
                        work.charge(1)?;
                        stored += 1;
                    }
                    spaces = novarocks_functions::character_value::fixed_char_padding(
                        c.length() as usize,
                        stored,
                    )?;
                }
                return Ok(Self::Text(text, spaces));
            }
            DataType::Int8 => Number::Integer(value.read::<TinyInt>()?.ok_or_else(missing)?.into()),
            DataType::Int16 => {
                Number::Integer(value.read::<SmallInt>()?.ok_or_else(missing)?.into())
            }
            DataType::Int32 => {
                Number::Integer(value.read::<Integer>()?.ok_or_else(missing)?.into())
            }
            DataType::Int64 => Number::Integer(value.read::<BigInt>()?.ok_or_else(missing)?),
            DataType::Float32 => Number::Real(value.read::<Real>()?.ok_or_else(missing)?),
            DataType::Float64 => Number::Double(value.read::<Double>()?.ok_or_else(missing)?),
            DataType::Decimal128(_, scale) => {
                Number::Decimal(value.read::<Decimal128>()?.ok_or_else(missing)?, *scale)
            }
            _ => return Err(invalid("Unconverted format argument").into()),
        };
        Ok(Self::Number(number))
    }

    // Formatter %h uses the boxed argument's hashCode, including decimal scale.
    pub fn java_hash(self, work: &RowWork<'_>) -> Result<u32, RowFailure> {
        Ok(match self {
            Self::Null => return Err(invalid("NULL has no object hash").into()),
            Self::Boolean(true) => 1231,
            Self::Boolean(false) => 1237,
            Self::Text(text, spaces) => {
                let mut hash = 0u32;
                for unit in text.encode_utf16().chain(std::iter::repeat_n(32, spaces)) {
                    work.charge(1)?;
                    hash = hash.wrapping_mul(31).wrapping_add(u32::from(unit));
                }
                hash
            }
            Self::Temporal(value) => value.java_hash(),
            Self::Number(Number::Integer(n)) => fold(n as u64),
            Self::Number(Number::Real(n)) => {
                if n.is_nan() {
                    0x7fc00000
                } else {
                    n.to_bits()
                }
            }
            Self::Number(Number::Double(n)) => fold(if n.is_nan() {
                0x7ff8000000000000
            } else {
                n.to_bits()
            }),
            Self::Number(Number::Decimal(n, scale)) => {
                let mut hash = 0u32;
                for shift in [96, 64, 32, 0] {
                    hash = hash
                        .wrapping_mul(31)
                        .wrapping_add((n.unsigned_abs() >> shift) as u32);
                }
                if n < 0 {
                    hash = hash.wrapping_neg();
                }
                hash.wrapping_mul(31).wrapping_add(scale as u32)
            }
        })
    }
}

pub(super) fn fold(bits: u64) -> u32 {
    (bits ^ (bits >> 32)) as u32
}

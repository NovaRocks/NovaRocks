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

use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

pub const MAX_PAIMON_DECIMAL_PRECISION: u8 = 38;
pub const MAX_PAIMON_TIMESTAMP_PRECISION: u8 = 6;

/// Exact supported scalar type. Paimon logical types outside this enum
/// are rejected while the schema is frozen.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum PaimonDataType {
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Decimal128 { precision: u8, scale: u8 },
    Utf8,
    Binary,
    Date32,
    TimestampMillis { precision: u8 },
    TimestampMicros { precision: u8 },
}

impl PaimonDataType {
    pub(crate) fn from_sdk(ty: &paimon::spec::DataType) -> Result<Self, ConnectorError> {
        use paimon::spec::DataType as S;
        let unsupported = crate::read_layout::unsupported;
        Ok(match ty {
            S::Boolean(_) => Self::Boolean,
            S::TinyInt(_) => Self::Int8,
            S::SmallInt(_) => Self::Int16,
            S::Int(_) => Self::Int32,
            S::BigInt(_) => Self::Int64,
            S::Float(_) => Self::Float32,
            S::Double(_) => Self::Float64,
            S::Char(_) | S::VarChar(_) => Self::Utf8,
            S::Binary(_) | S::VarBinary(_) => Self::Binary,
            S::Date(_) => Self::Date32,
            S::Decimal(d) => Self::decimal(
                d.precision().try_into().map_err(|_| unsupported())?,
                d.scale().try_into().map_err(|_| unsupported())?,
            )?,
            S::Timestamp(t) if matches!(t.precision(), 3 | 6) => {
                Self::timestamp(t.precision() as u8)?
            }
            _ => return Err(unsupported()),
        })
    }

    pub(crate) fn accepts(self, physical: &arrow::datatypes::DataType) -> bool {
        use arrow::datatypes::{DataType as A, TimeUnit};
        match (self, physical) {
            (Self::Boolean, A::Boolean)
            | (Self::Int8, A::Int8)
            | (Self::Int16, A::Int16)
            | (Self::Int32, A::Int32)
            | (Self::Int64, A::Int64)
            | (Self::Float32, A::Float32)
            | (Self::Float64, A::Float64)
            | (Self::Utf8, A::Utf8 | A::Utf8View)
            | (Self::Binary, A::Binary | A::BinaryView)
            | (Self::Date32, A::Date32)
            | (Self::TimestampMillis { precision: 3 }, A::Timestamp(TimeUnit::Millisecond, None))
            | (Self::TimestampMicros { precision: 6 }, A::Timestamp(TimeUnit::Microsecond, None)) => {
                true
            }
            (Self::Decimal128 { precision, scale }, A::Decimal128(p, s)) => {
                precision == *p && i8::try_from(scale) == Ok(*s)
            }
            _ => false,
        }
    }

    pub fn decimal(precision: u8, scale: u8) -> Result<Self, ConnectorError> {
        if precision == 0 || precision > MAX_PAIMON_DECIMAL_PRECISION || scale > precision {
            return Err(invalid("Paimon decimal precision or scale is unsupported"));
        }
        Ok(Self::Decimal128 { precision, scale })
    }

    pub fn timestamp(precision: u8) -> Result<Self, ConnectorError> {
        if precision > MAX_PAIMON_TIMESTAMP_PRECISION {
            return Err(invalid("Paimon timestamp precision exceeds microseconds"));
        }
        if precision <= 3 {
            Ok(Self::TimestampMillis { precision })
        } else {
            Ok(Self::TimestampMicros { precision })
        }
    }

    pub const fn supported_as_key(self) -> bool {
        matches!(
            self,
            Self::Int8
                | Self::Int16
                | Self::Int32
                | Self::Int64
                | Self::Decimal128 { .. }
                | Self::Utf8
                | Self::Date32
        )
    }

    pub const fn is_signed_integer(self) -> bool {
        matches!(self, Self::Int8 | Self::Int16 | Self::Int32 | Self::Int64)
    }
}

fn invalid(message: &'static str) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::Unsupported, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_and_timestamp_bounds_are_exact() {
        assert_eq!(
            PaimonDataType::decimal(38, 38).unwrap(),
            PaimonDataType::Decimal128 {
                precision: 38,
                scale: 38
            }
        );
        assert!(PaimonDataType::decimal(39, 0).is_err());
        assert!(PaimonDataType::decimal(10, 11).is_err());
        assert_eq!(
            PaimonDataType::timestamp(3).unwrap(),
            PaimonDataType::TimestampMillis { precision: 3 }
        );
        assert_eq!(
            PaimonDataType::timestamp(6).unwrap(),
            PaimonDataType::TimestampMicros { precision: 6 }
        );
        assert!(PaimonDataType::timestamp(7).is_err());
    }
}

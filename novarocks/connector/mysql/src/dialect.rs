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

//! Decisions use the selected conversion, never just the displayed SQL type.
use arrow_schema::DataType;
use novarocks_relational::{Dialect, Error, Field, Guarantee};
use novarocks_scalar_types::ValueKind;

use crate::Value;

/// Declaration facts needed by the initial operation vocabulary. Catalog
/// discovery owns the translation from server metadata to these declarations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NativeType {
    Other(String),
    Int,
    BigInt,
    UnsignedBigInt,
    Decimal { precision: u8, scale: u8 },
    Text { collation: String },
    Varbinary,
    Datetime { precision: u8 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Conversion {
    Identity,
    RoundHalfUp { scale: u8 },
    Decimal { scale: u8, rounding: &'static str },
    ZeroDateToNull,
    ToVarchar,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mapping {
    pub source: NativeType,
    pub read: Conversion,
    pub output: ValueKind,
    pub write: Option<NativeType>,
}

impl Mapping {
    pub fn field(self, name: impl Into<String>, source_nullable: bool) -> Field<Self> {
        let nullable = source_nullable || self.read == Conversion::ZeroDateToNull;
        Field {
            name: name.into(),
            mapping: self,
            nullable,
        }
    }

    pub fn int() -> Self {
        Self {
            source: NativeType::Int,
            read: Conversion::Identity,
            output: ValueKind::Scalar(DataType::Int32),
            write: Some(NativeType::Int),
        }
    }

    pub fn write_target(&self) -> Option<&NativeType> {
        if self.read == Conversion::ToVarchar {
            None
        } else {
            self.write.as_ref()
        }
    }

    pub fn direct_equality(&self, value: &Bind) -> Result<bool, Error> {
        Ok(MySql::equality(self, value)? == Guarantee::Exact)
    }
}

impl NativeType {
    /// Consume only the original binary-protocol field, never an engine value.
    pub fn raw_key(&self, value: Value) -> Result<Bind, Error> {
        match (self, value) {
            (NativeType::Decimal { precision, scale }, Value::Bytes(bytes)) => Ok(Bind::Decimal {
                bytes,
                precision: *precision,
                scale: *scale,
            }),
            (NativeType::Varbinary, Value::Bytes(bytes)) => Ok(Bind::Binary(bytes)),
            (NativeType::Int | NativeType::BigInt, Value::Int(v)) => Ok(Bind::Signed(v)),
            (NativeType::UnsignedBigInt, Value::UInt(v)) => Ok(Bind::Unsigned(v)),
            // mysql_common uses Int for unsigned values that fit in i64.
            (NativeType::UnsignedBigInt, Value::Int(v)) => u64::try_from(v)
                .map(Bind::Unsigned)
                .map_err(|_| Error::TypeMismatch),
            (NativeType::Text { .. } | NativeType::Datetime { .. }, _) => Err(Error::Unsupported),
            _ => Err(Error::TypeMismatch),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Bind {
    DoubleBits(u64),
    Signed(i64),
    Unsigned(u64),
    Decimal {
        bytes: Vec<u8>,
        precision: u8,
        scale: u8,
    },
    Binary(Vec<u8>),
    Text(String),
    NullBigInt,
}

impl Bind {
    pub fn into_value(self) -> Value {
        match self {
            Self::DoubleBits(n) => Value::Double(f64::from_bits(n)),
            Self::Signed(v) => Value::Int(v),
            Self::Unsigned(v) => Value::UInt(v),
            Self::Text(text) => Value::Bytes(text.into_bytes()),
            Self::Decimal { bytes, .. } | Self::Binary(bytes) => Value::Bytes(bytes),
            Self::NullBigInt => Value::NULL,
        }
    }
}

#[derive(Debug, Clone)]
pub struct MySql;

impl Dialect for MySql {
    type Parameter = Bind;
    type Mapping = Mapping;

    fn quote(identifier: &str) -> String {
        format!("`{}`", identifier.replace('`', "``"))
    }

    fn placeholder(value: &Bind) -> String {
        match value {
            Bind::Decimal {
                precision, scale, ..
            } => format!("CAST(? AS DECIMAL({precision},{scale}))"),
            Bind::DoubleBits(_) => "CAST(? AS DOUBLE)".into(),
            Bind::Binary(_) => "CAST(? AS BINARY)".into(),
            Bind::NullBigInt => "CAST(? AS SIGNED)".into(),
            _ => "?".into(),
        }
    }

    fn projected_placeholder(value: &Bind) -> String {
        // Bare markers in a SELECT list are prepared as strings by MySQL.
        match value {
            Bind::Signed(_) => "CAST(? AS SIGNED)".into(),
            Bind::Unsigned(_) => "CAST(? AS UNSIGNED)".into(),
            _ => Self::placeholder(value),
        }
    }

    fn equality(column: &Mapping, value: &Bind) -> Result<Guarantee, Error> {
        if column.read != Conversion::Identity {
            return Ok(Guarantee::Unsupported);
        }
        match (&column.source, value) {
            (NativeType::Int | NativeType::BigInt, Bind::Signed(_))
            | (NativeType::UnsignedBigInt, Bind::Unsigned(_))
            | (NativeType::Varbinary, Bind::Binary(_)) => Ok(Guarantee::Exact),
            (
                NativeType::Decimal { precision, scale },
                Bind::Decimal {
                    precision: p,
                    scale: s,
                    ..
                },
            ) if p == precision && s == scale => Ok(Guarantee::Exact),
            (NativeType::Text { collation }, Bind::Text(_))
                if matches!(
                    collation.as_str(),
                    "utf8mb4_general_ci" | "utf8mb4_0900_ai_ci"
                ) =>
            {
                Ok(Guarantee::Superset)
            }
            (NativeType::Text { .. }, Bind::Text(_))
            | (NativeType::Datetime { .. }, _)
            | (_, Bind::NullBigInt) => Ok(Guarantee::Unsupported),
            _ => Err(Error::TypeMismatch),
        }
    }

    fn comparable(left: &Mapping, right: &Mapping) -> bool {
        left.source == right.source && Self::ordered(left) && Self::ordered(right)
    }

    fn ordered(column: &Mapping) -> bool {
        column.read == Conversion::Identity
            && matches!(
                column.source,
                NativeType::Int
                    | NativeType::BigInt
                    | NativeType::UnsignedBigInt
                    | NativeType::Decimal { .. }
            )
    }

    fn groupable(column: &Mapping) -> bool {
        Self::ordered(column)
    }

    fn count() -> Mapping {
        Mapping {
            source: NativeType::BigInt,
            read: Conversion::Identity,
            output: ValueKind::Scalar(DataType::Int64),
            write: None,
        }
    }

    fn literal(value: &Bind) -> Result<Field<Mapping>, Error> {
        let (source, output) = match value {
            Bind::DoubleBits(_) => return Err(Error::Unsupported),
            Bind::Signed(_) | Bind::NullBigInt => {
                (NativeType::BigInt, ValueKind::Scalar(DataType::Int64))
            }
            Bind::Unsigned(_) => (
                NativeType::UnsignedBigInt,
                ValueKind::Scalar(DataType::Decimal128(20, 0)),
            ),
            Bind::Binary(_) => (NativeType::Varbinary, ValueKind::Binary),
            Bind::Text(_) => (
                NativeType::Text {
                    collation: String::new(),
                },
                ValueKind::String,
            ),
            Bind::Decimal {
                precision, scale, ..
            } if *precision == 0 || *precision > 38 || scale > precision => {
                return Err(Error::Unsupported);
            }
            Bind::Decimal {
                precision, scale, ..
            } => (
                NativeType::Decimal {
                    precision: *precision,
                    scale: *scale,
                },
                ValueKind::Scalar(DataType::Decimal128(*precision, *scale as i8)),
            ),
        };
        Ok(Mapping {
            source,
            read: Conversion::Identity,
            output,
            write: None,
        }
        .field("", matches!(value, Bind::NullBigInt)))
    }
}

#[cfg(test)]
mod tests;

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

//! Raw declarations are reusable. Mapping and null extension belong to one binding.
use crate::{
    Conversion, Mapping, NativeType,
    config::{DECIMALS, ROUNDING, TypeOptions, UNSUPPORTED, enum_value},
};
use anyhow::{Context, Result, ensure};
use arrow_schema::DataType;
use novarocks_connector_api::connector::read_stack::ConnectorSession;
use novarocks_connector_types::ConnectorValue;
use novarocks_scalar_types::{
    CharacterKind, CharacterType, TemporalPrecision, TemporalType, ValueKind, ValueLogicalType,
};
use std::collections::BTreeSet;

impl TypeOptions {
    pub fn effective(mut self, session: Option<&ConnectorSession>) -> Result<Self> {
        let Some(session) = session else {
            return Ok(self);
        };
        for (key, options, current) in [
            ("decimal_mapping", DECIMALS, &mut self.decimals),
            ("decimal_rounding_mode", ROUNDING, &mut self.rounding),
            (
                "unsupported_type_handling",
                UNSUPPORTED,
                &mut self.unsupported,
            ),
        ] {
            if let Some(value) = session.property(key) {
                let ConnectorValue::Varchar(value) = value else {
                    anyhow::bail!("Invalid MySQL session type for {key}")
                };
                *current = enum_value(options, value)
                    .with_context(|| format!("Invalid MySQL value for {key}"))?;
            }
        }
        if let Some(value) = session.property("decimal_default_scale") {
            let ConnectorValue::Integer(v @ 0..=38) = value else {
                anyhow::bail!("Invalid decimal_default_scale")
            };
            self.scale = *v as u8;
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) enum AggregateWire {
    Count,
    IntegerSum,
    DecimalSum,
    Floating,
    DecimalAverage,
}
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ColumnFacts {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) aggregate: Option<AggregateWire>,
    pub is_view: bool,
    pub name: String,
    pub ordinal: u32,
    pub kind: String,
    pub declaration: String,
    pub precision: Option<u8>,
    pub scale: Option<u8>,
    pub fractional: Option<u8>,
    pub characters: Option<u64>,
    pub bytes: Option<u64>,
    pub collation: Option<String>,
    pub nullable: bool,
    pub comment: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) primary_key_ordinal: Option<u32>,
    // Set only for the binary projection of an original key component.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) locator: Option<String>,
}
#[derive(Clone)]
pub struct BoundColumn {
    pub original: ColumnFacts,
    pub mapping: Mapping,
    pub nullable: bool,
}
impl ColumnFacts {
    pub(crate) fn output_name(&self, native: bool) -> String {
        if native {
            self.name.clone()
        } else {
            self.name.to_lowercase()
        }
    }

    pub fn bind(
        &self,
        options: TypeOptions,
        forced: &BTreeSet<String>,
        zero: bool,
    ) -> Result<Option<BoundColumn>> {
        use ValueKind::{Nominal, Scalar, Temporal};
        let kind = self.kind.as_str();
        let unsigned = self
            .declaration
            .split_ascii_whitespace()
            .any(|s| s.eq_ignore_ascii_case("unsigned"));
        let typename = if unsigned {
            format!("{kind} unsigned")
        } else {
            kind.to_owned()
        };
        let mut source = NativeType::Other(self.declaration.clone());
        let mut read = Conversion::Identity;
        let output = if self.locator.is_some() {
            source = NativeType::Varbinary;
            ValueKind::Binary
        } else if self.aggregate.is_none() && forced.contains(&typename) {
            read = Conversion::ToVarchar;
            ValueKind::String
        } else {
            match kind {
                "tinyint" => Scalar(if unsigned {
                    DataType::Int16
                } else {
                    DataType::Int8
                }),
                "smallint" => Scalar(if unsigned {
                    DataType::Int32
                } else {
                    DataType::Int16
                }),
                "mediumint" => Scalar(DataType::Int32),
                "int" | "integer" => {
                    if !unsigned {
                        source = NativeType::Int;
                    }
                    Scalar(if unsigned {
                        DataType::Int64
                    } else {
                        DataType::Int32
                    })
                }
                "bigint" if unsigned => {
                    source = NativeType::UnsignedBigInt;
                    Scalar(DataType::Decimal128(20, 0))
                }
                "bigint" => {
                    source = NativeType::BigInt;
                    Scalar(DataType::Int64)
                }
                "bit" if self.declaration.eq_ignore_ascii_case("bit(1)") => {
                    Scalar(DataType::Boolean)
                }
                "float" => Scalar(DataType::Float32),
                "double" => Scalar(DataType::Float64),
                "decimal" | "numeric" => {
                    let precision = self.precision.context("Missing DECIMAL precision")?;
                    let scale = self.scale.context("Missing DECIMAL scale")?;
                    ensure!(
                        precision != 0 && scale <= precision,
                        "Invalid DECIMAL declaration"
                    );
                    source = NativeType::Decimal { precision, scale };
                    if precision <= 38 {
                        Scalar(DataType::Decimal128(precision, scale as i8))
                    } else {
                        match options.decimals {
                            "MAP_TO_NUMBER" => Nominal(ValueLogicalType::Number),
                            "ALLOW_OVERFLOW" => {
                                let scale = scale.min(options.scale);
                                read = if options.rounding == "HALF_UP" {
                                    Conversion::RoundHalfUp { scale }
                                } else {
                                    Conversion::Decimal {
                                        scale,
                                        rounding: options.rounding,
                                    }
                                };
                                Scalar(DataType::Decimal128(38, scale as i8))
                            }
                            "STRICT" if options.unsupported == "IGNORE" => return Ok(None),
                            "STRICT" => {
                                read = Conversion::ToVarchar;
                                ValueKind::String
                            }
                            _ => anyhow::bail!("Invalid DECIMAL policy"),
                        }
                    }
                }
                "json" => Nominal(ValueLogicalType::Json),
                "binary" | "varbinary" | "blob" | "tinyblob" | "mediumblob" | "longblob" => {
                    source = NativeType::Varbinary;
                    ValueKind::Binary
                }
                "varchar" | "char" | "enum" | "set" | "text" | "tinytext" | "mediumtext"
                | "longtext" => {
                    let length = self.characters.context("Missing MySQL character length")?;
                    source = NativeType::Text {
                        collation: self.collation.clone().context("Missing MySQL collation")?,
                    };
                    let ty = if kind == "char" {
                        CharacterKind::Char
                    } else {
                        CharacterKind::Varchar
                    };
                    if length > u64::from(CharacterType::MAX_VARCHAR_LENGTH) {
                        ValueKind::String
                    } else {
                        ValueKind::BoundedCharacter(
                            CharacterType::new(ty, length as u32)
                                .context("Invalid MySQL character length")?,
                        )
                    }
                }
                "date" => {
                    if zero {
                        read = Conversion::ZeroDateToNull;
                    }
                    Scalar(DataType::Date32)
                }
                "time" | "datetime" | "timestamp" => {
                    let digits = self
                        .fractional
                        .context("Missing MySQL fractional precision")?;
                    ensure!(digits <= 6, "Invalid MySQL fractional precision");
                    let p = TemporalPrecision::new(digits)
                        .map_err(|_| anyhow::anyhow!("Invalid temporal precision"))?;
                    if zero && kind != "time" {
                        read = Conversion::ZeroDateToNull;
                    }
                    Temporal(match kind {
                        "datetime" => {
                            source = NativeType::Datetime { precision: digits };
                            TemporalType::Timestamp(p)
                        }
                        "timestamp" => TemporalType::TimestampWithTimeZone(p),
                        _ => TemporalType::Time(p),
                    })
                }
                _ if options.unsupported == "CONVERT_TO_VARCHAR" => {
                    read = Conversion::ToVarchar;
                    ValueKind::String
                }
                _ => return Ok(None),
            }
        };
        let write = (read != Conversion::ToVarchar).then(|| source.clone());
        Ok(Some(BoundColumn {
            original: self.clone(),
            nullable: self.nullable || read == Conversion::ZeroDateToNull,
            mapping: Mapping {
                source,
                read,
                output,
                write,
            },
        }))
    }
}

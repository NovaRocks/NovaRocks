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

//! SQL type syntax for the existing DML declaration projection.
//!
//! Value domains and layout-to-declaration choices remain owned by `types`.
//! This author only expresses that projection in the parser's syntax tree.

use std::{error::Error, fmt};

use crate::column_value_type::{ColumnValueTypeError, sql_type_from_value_type};
use novarocks_catalog_types::schema::SqlType;
use novarocks_scalar_types::{FunctionValueType, IntervalField, TemporalType, ValueLogicalType};
use novarocks_sql_parser::{SYNTHETIC, ast, build};

/// A declaration rejection or construction defect, without a parser re-entry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TypeSyntaxError {
    Declaration(ColumnValueTypeError),
    Construction(build::BuildError),
    OpaqueDomain(ValueLogicalType),
    NegativeDecimalScale { precision: u8, scale: i8 },
    EmptyStruct,
}

impl fmt::Display for TypeSyntaxError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Declaration(error) => error.fmt(formatter),
            Self::Construction(error) => error.fmt(formatter),
            Self::OpaqueDomain(_) => formatter
                .write_str("internal opaque value domains have no public Iceberg SQL type name"),
            Self::NegativeDecimalScale { precision, scale } => write!(
                formatter,
                "negative decimal scale has no SQL type spelling: DECIMAL({precision}, {scale})"
            ),
            Self::EmptyStruct => formatter.write_str("empty STRUCT has no SQL type spelling"),
        }
    }
}

impl Error for TypeSyntaxError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Declaration(error) => Some(error),
            Self::Construction(error) => Some(error),
            _ => None,
        }
    }
}

impl From<ColumnValueTypeError> for TypeSyntaxError {
    fn from(error: ColumnValueTypeError) -> Self {
        Self::Declaration(error)
    }
}

/// Construct the existing DML SQL type spelling from the complete value type.
///
/// The original `types` projection deliberately loses layout details such as
/// fixed binary width, list offset width and timestamp unit distinctions.
/// This function preserves that contract rather than inventing a new mapping.
pub fn sql_type_syntax(value: &FunctionValueType) -> Result<ast::TypeName, TypeSyntaxError> {
    declaration_syntax(&sql_type_from_value_type(value)?)
}

fn declaration_syntax(declaration: &SqlType) -> Result<ast::TypeName, TypeSyntaxError> {
    let scalar = match declaration {
        SqlType::TinyInt => "TINYINT",
        SqlType::SmallInt => "SMALLINT",
        SqlType::Int => "INT",
        SqlType::BigInt => "BIGINT",
        SqlType::LargeInt => "LARGEINT",
        SqlType::Float => "REAL",
        SqlType::Double => "DOUBLE",
        SqlType::String => "VARCHAR",
        SqlType::BoundedCharacter(character) => {
            use novarocks_scalar_types::CharacterKind;
            let name = match character.kind() {
                CharacterKind::Char => "CHAR",
                CharacterKind::Varchar => "VARCHAR",
            };
            return parameterized_type(name, vec![number_argument(character.length())]);
        }
        SqlType::Json => "JSON",
        SqlType::Number => "NUMBER",
        SqlType::JsonPath => "JsonPath",
        SqlType::HyperLogLog => "HyperLogLog",
        SqlType::QDigestBigint => "qdigest(bigint)",
        SqlType::QDigestReal => "qdigest(real)",
        SqlType::QDigestDouble => "qdigest(double)",
        SqlType::TDigest => "tdigest",
        SqlType::SetDigest => "SetDigest",
        SqlType::Color => "color",
        SqlType::IpAddress => "ipaddress",
        SqlType::Binary => "VARBINARY",
        SqlType::Boolean => "BOOLEAN",
        SqlType::Date => "DATE",
        SqlType::DateTime => "DATETIME",
        SqlType::DateTimeNs => "DATETIME_NS",
        SqlType::Time => "TIME",
        SqlType::Temporal(ty) => return Ok(temporal_syntax(*ty)),
        SqlType::Variant => "VARIANT",
        SqlType::Uuid => "UUID",
        SqlType::Object => return Err(TypeSyntaxError::OpaqueDomain(ValueLogicalType::Object)),
        SqlType::Percentile => {
            return Err(TypeSyntaxError::OpaqueDomain(ValueLogicalType::Percentile));
        }
        SqlType::Decimal { precision, scale } => {
            if *scale < 0 {
                return Err(TypeSyntaxError::NegativeDecimalScale {
                    precision: *precision,
                    scale: *scale,
                });
            }
            return parameterized_type(
                "DECIMAL",
                vec![
                    number_argument(u32::from(*precision)),
                    number_argument(*scale as u32),
                ],
            );
        }
        SqlType::Array(item) => {
            return parameterized_type(
                "ARRAY",
                vec![build::type_parameter(declaration_syntax(item)?)],
            );
        }
        SqlType::Map(key, value) => {
            return parameterized_type(
                "MAP",
                vec![
                    build::type_parameter(declaration_syntax(key)?),
                    build::type_parameter(declaration_syntax(value)?),
                ],
            );
        }
        SqlType::Struct(fields) => {
            if fields.is_empty() {
                return Err(TypeSyntaxError::EmptyStruct);
            }
            let fields = fields
                .iter()
                .map(|(name, declaration)| {
                    Ok(ast::RowDataTypeField {
                        name: Some(build::ident(name, true)),
                        data_type: declaration_syntax(declaration)?,
                        span: SYNTHETIC,
                    })
                })
                .collect::<Result<Vec<_>, TypeSyntaxError>>()?;
            return Ok(build::row_type(fields));
        }
    };
    Ok(build::simple_type(scalar))
}

fn temporal_syntax(declaration: TemporalType) -> ast::TypeName {
    let kind = if let TemporalType::Interval(qualifier) = declaration {
        let field = |field: IntervalField| match field {
            IntervalField::Year => ast::IntervalQualifierField::Year,
            IntervalField::Month => ast::IntervalQualifierField::Month,
            IntervalField::Day => ast::IntervalQualifierField::Day,
            IntervalField::Hour => ast::IntervalQualifierField::Hour,
            IntervalField::Minute => ast::IntervalQualifierField::Minute,
            IntervalField::Second => ast::IntervalQualifierField::Second {
                fractional_precision: Some(
                    number_argument(u32::from(qualifier.fractional_precision().digits())).into(),
                ),
            },
        };
        let precision = Some(number_argument(u32::from(qualifier.leading_precision())).into());
        let qualifier = if qualifier.start() == qualifier.end() {
            ast::IntervalQualifier::Simple(ast::SimpleIntervalQualifier {
                precision,
                field: field(qualifier.start()),
                span: SYNTHETIC,
            })
        } else {
            ast::IntervalQualifier::Composite(ast::CompositeIntervalQualifier {
                precision,
                from: field(qualifier.start()),
                to: field(qualifier.end()),
                span: SYNTHETIC,
            })
        };
        ast::TypeKind::Interval(ast::IntervalDataType {
            qualifier,
            span: SYNTHETIC,
        })
    } else {
        ast::TypeKind::DateTime(ast::DateTimeDataType {
            kind: if matches!(
                declaration,
                TemporalType::Time(_) | TemporalType::TimeWithTimeZone(_)
            ) {
                ast::DateTimeType::Time
            } else {
                ast::DateTimeType::Timestamp
            },
            with_time_zone: matches!(
                declaration,
                TemporalType::TimeWithTimeZone(_) | TemporalType::TimestampWithTimeZone(_)
            ),
            precision: Some(number_argument(u32::from(declaration.precision().digits())).into()),
        })
    };
    ast::TypeName {
        kind,
        span: SYNTHETIC,
    }
}

fn number_argument(value: u32) -> ast::DataTypeParameter {
    build::numeric_parameter(i64::from(value))
}

fn parameterized_type(
    name: &str,
    arguments: Vec<ast::DataTypeParameter>,
) -> Result<ast::TypeName, TypeSyntaxError> {
    Ok(build::type_name(build::ident(name, false), arguments))
}

#[cfg(test)]
mod tests;

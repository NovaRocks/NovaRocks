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

//! Trino type presentation from frozen fields and client capabilities.
//! The same field walk measures and renders the name. Signature builders
//! use the same scalar names and parameters without constructing text.

use novarocks_result_types::{
    CharacterKind, RenderIntervalField, RenderTemporalType, RenderTimeUnit, RenderType,
    TrinoJsonFacts,
};
use std::fmt::{self, Write};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ColumnsError {
    UnsupportedFrozenType,
    BackingSizeOverflow,
    BackingLimitExceeded,
    AllocationFailed,
}
impl std::fmt::Display for ColumnsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::UnsupportedFrozenType => "Unsupported type in frozen Trino metadata",
            Self::BackingSizeOverflow => "Trino column metadata backing size overflows",
            Self::BackingLimitExceeded => {
                "Trino column metadata exceeds its original backing limit"
            }
            Self::AllocationFailed => "Trino column metadata allocation failed",
        })
    }
}
impl std::error::Error for ColumnsError {}
impl ColumnsError {
    pub fn is_backing_failure(self) -> bool {
        matches!(
            self,
            Self::BackingSizeOverflow | Self::BackingLimitExceeded | Self::AllocationFailed
        )
    }
}

fn exact_string(length: usize) -> Result<String, ColumnsError> {
    let mut value = String::new();
    value
        .try_reserve_exact(length)
        .map_err(|_| ColumnsError::AllocationFailed)?;
    if value.capacity() != length {
        return Err(ColumnsError::BackingLimitExceeded);
    }
    Ok(value)
}
/// Copy a column or row field name into its exact final allocation.
pub fn copy_name(source: &str) -> Result<String, ColumnsError> {
    let mut value = exact_string(source.len())?;
    value.push_str(source);
    Ok(value)
}

fn precision(unit: RenderTimeUnit) -> u64 {
    match unit {
        RenderTimeUnit::Second => 0,
        RenderTimeUnit::Millisecond => 3,
        RenderTimeUnit::Microsecond => 6,
        RenderTimeUnit::Nanosecond => 9,
    }
}
#[derive(Clone, Copy)]
enum ScalarName {
    Plain(&'static str),
    Decimal(u8, i8),
    Parameterized {
        keyword: &'static str,
        precision: u64,
        suffix: &'static str,
    },
    Interval {
        start: RenderIntervalField,
        end: RenderIntervalField,
        leading: u8,
        fractional: u8,
    },
}
/// Scalar metadata shared by the display name and the type signature.
pub struct ScalarInfo {
    pub raw_type: &'static str,
    name: ScalarName,
    arguments: [u64; 4],
    argument_count: usize,
}
impl ScalarInfo {
    pub fn arguments(&self) -> &[u64] {
        &self.arguments[..self.argument_count]
    }
}

/// Borrowed children and scalar facts for one level of the render type.
pub enum TypeInfo<'a> {
    Scalar(ScalarInfo),
    QDigest(&'static str),
    Array(&'a novarocks_result_types::RenderField),
    Map(
        &'a novarocks_result_types::RenderField,
        &'a novarocks_result_types::RenderField,
    ),
    Row(&'a [novarocks_result_types::NamedRenderField]),
}
pub fn type_info(ty: &RenderType, facts: TrinoJsonFacts) -> Result<TypeInfo<'_>, ColumnsError> {
    use RenderType as N;
    let plain = |name| {
        TypeInfo::Scalar(ScalarInfo {
            raw_type: name,
            name: ScalarName::Plain(name),
            arguments: [0; 4],
            argument_count: 0,
        })
    };
    Ok(match ty {
        N::Null => plain("unknown"),
        N::Boolean => plain("boolean"),
        N::SignedInteger(bits) => plain(match bits {
            8 => "tinyint",
            16 => "smallint",
            32 => "integer",
            64 => "bigint",
            _ => return Err(ColumnsError::UnsupportedFrozenType),
        }),
        N::Float32 => plain("real"),
        N::Float64 => plain("double"),
        N::Number => plain(if facts.number { "number" } else { "varchar" }),
        N::Decimal {
            precision, scale, ..
        } if *precision <= 38 && *scale >= 0 => TypeInfo::Scalar(ScalarInfo {
            raw_type: "decimal",
            name: ScalarName::Decimal(*precision, *scale),
            arguments: [u64::from(*precision), *scale as u64, 0, 0],
            argument_count: 2,
        }),
        N::String => TypeInfo::Scalar(ScalarInfo {
            raw_type: "varchar",
            name: ScalarName::Plain("varchar"),
            arguments: [2_147_483_647, 0, 0, 0],
            argument_count: 1,
        }),
        N::BoundedCharacter(character) => {
            let name = match character.kind() {
                CharacterKind::Char => "char",
                CharacterKind::Varchar => "varchar",
            };
            let length = u64::from(character.length());
            TypeInfo::Scalar(ScalarInfo {
                raw_type: name,
                name: ScalarName::Parameterized {
                    keyword: name,
                    precision: length,
                    suffix: "",
                },
                arguments: [length, 0, 0, 0],
                argument_count: 1,
            })
        }
        N::Binary => plain("varbinary"),
        N::HyperLogLog => plain("HyperLogLog"),
        N::QDigestBigint => TypeInfo::QDigest("bigint"),
        N::QDigestReal => TypeInfo::QDigest("real"),
        N::QDigestDouble => TypeInfo::QDigest("double"),
        N::TDigest => plain("tdigest"),
        N::SetDigest => plain("SetDigest"),
        N::Color => plain("color"),
        N::Uuid => plain("uuid"),
        N::IpAddress => plain("ipaddress"),
        N::Date => plain("date"),
        N::Time { unit } | N::Timestamp { unit, .. } => {
            let (raw_type, keyword, suffix) = match ty {
                N::Time { .. } => ("time", "time", ""),
                N::Timestamp { timezone: None, .. } => ("timestamp", "timestamp", ""),
                N::Timestamp {
                    timezone: Some(_), ..
                } => ("timestamp with time zone", "timestamp", " with time zone"),
                _ => unreachable!("matched temporal type"),
            };
            if facts.parametric_datetime {
                let precision = precision(*unit);
                TypeInfo::Scalar(ScalarInfo {
                    raw_type,
                    name: ScalarName::Parameterized {
                        keyword,
                        precision,
                        suffix,
                    },
                    arguments: [precision, 0, 0, 0],
                    argument_count: 1,
                })
            } else {
                plain(raw_type)
            }
        }
        N::Temporal(ty) => TypeInfo::Scalar(temporal_type_info(*ty, facts)),
        N::Json => plain("json"),
        N::Variant => plain(if facts.variant || facts.variant_binary {
            "variant"
        } else {
            "json"
        }),
        N::List(child) => TypeInfo::Array(child),
        N::Map { key, value } => TypeInfo::Map(key, value),
        N::Struct(fields) => TypeInfo::Row(fields),
        N::LargeInt | N::UnsignedInteger(_) | N::Opaque(_) | N::Decimal { .. } => {
            return Err(ColumnsError::UnsupportedFrozenType);
        }
    })
}

fn temporal_type_info(ty: RenderTemporalType, facts: TrinoJsonFacts) -> ScalarInfo {
    use RenderTemporalType as T;
    let (raw_type, keyword, precision, suffix) = match ty {
        T::Time(p) => ("time", "time", p, ""),
        T::TimeWithTimeZone(p) => ("time with time zone", "time", p, " with time zone"),
        T::Timestamp(p) => ("timestamp", "timestamp", p, ""),
        T::TimestampWithTimeZone(p) => (
            "timestamp with time zone",
            "timestamp",
            p,
            " with time zone",
        ),
        T::Interval {
            start,
            end,
            leading_precision,
            fractional_precision,
        } => {
            let year_month = start <= RenderIntervalField::Month;
            let raw_type = if year_month {
                "interval year to month"
            } else {
                "interval day to second"
            };
            return ScalarInfo {
                raw_type,
                name: if facts.parametric_interval {
                    ScalarName::Interval {
                        start,
                        end,
                        leading: leading_precision,
                        fractional: fractional_precision,
                    }
                } else {
                    ScalarName::Plain(raw_type)
                },
                arguments: [
                    u64::from(start as u8),
                    u64::from(end as u8),
                    u64::from(leading_precision),
                    u64::from(fractional_precision),
                ],
                argument_count: if facts.parametric_interval {
                    if year_month { 3 } else { 4 }
                } else {
                    0
                },
            };
        }
    };
    ScalarInfo {
        raw_type,
        name: if facts.parametric_datetime {
            ScalarName::Parameterized {
                keyword,
                precision: u64::from(precision),
                suffix,
            }
        } else {
            ScalarName::Plain(raw_type)
        },
        arguments: [u64::from(precision), 0, 0, 0],
        argument_count: usize::from(facts.parametric_datetime),
    }
}

fn interval_field_name(field: RenderIntervalField) -> &'static str {
    match field {
        RenderIntervalField::Year => "YEAR",
        RenderIntervalField::Month => "MONTH",
        RenderIntervalField::Day => "DAY",
        RenderIntervalField::Hour => "HOUR",
        RenderIntervalField::Minute => "MINUTE",
        RenderIntervalField::Second => "SECOND",
    }
}

struct NameCount {
    bytes: usize,
    overflowed: bool,
}
impl Write for NameCount {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        let Some(bytes) = self.bytes.checked_add(value.len()) else {
            self.overflowed = true;
            return Err(fmt::Error);
        };
        self.bytes = bytes;
        Ok(())
    }
}
/// Count the UTF-8 bytes of the complete name without allocating.
pub fn type_name_bytes(ty: &RenderType, facts: TrinoJsonFacts) -> Result<usize, ColumnsError> {
    let mut count = NameCount {
        bytes: 0,
        overflowed: false,
    };
    write_type_name(&mut count, ty, facts).map_err(|_| {
        if count.overflowed {
            ColumnsError::BackingSizeOverflow
        } else {
            ColumnsError::UnsupportedFrozenType
        }
    })?;
    Ok(count.bytes)
}
struct ExactName {
    value: String,
    limit: usize,
}
impl Write for ExactName {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        if value.len() > self.limit - self.value.len() {
            return Err(fmt::Error);
        }
        self.value.push_str(value);
        Ok(())
    }
}
/// Render into the exact allocation measured by [`type_name_bytes`].
pub fn type_name(ty: &RenderType, facts: TrinoJsonFacts) -> Result<String, ColumnsError> {
    let length = type_name_bytes(ty, facts)?;
    let mut writer = ExactName {
        value: exact_string(length)?,
        limit: length,
    };
    write_type_name(&mut writer, ty, facts).map_err(|_| ColumnsError::BackingLimitExceeded)?;
    if writer.value.len() != length {
        return Err(ColumnsError::BackingLimitExceeded);
    }
    Ok(writer.value)
}
fn write_type_name(out: &mut impl Write, ty: &RenderType, facts: TrinoJsonFacts) -> fmt::Result {
    match type_info(ty, facts).map_err(|_| fmt::Error)? {
        TypeInfo::Scalar(info) => match info.name {
            ScalarName::Plain(name) => out.write_str(name),
            ScalarName::Decimal(precision, scale) => write!(out, "decimal({precision}, {scale})"),
            ScalarName::Parameterized {
                keyword,
                precision,
                suffix,
            } => write!(out, "{keyword}({precision}){suffix}"),
            ScalarName::Interval {
                start,
                end,
                leading,
                fractional,
            } => {
                use RenderIntervalField::Second;
                match (start, end) {
                    (Second, Second) => write!(out, "INTERVAL SECOND({leading}, {fractional})"),
                    (start, end) if start == end => {
                        write!(out, "INTERVAL {}({leading})", interval_field_name(start))
                    }
                    (start, end) => {
                        write!(
                            out,
                            "INTERVAL {}({leading}) TO {}",
                            interval_field_name(start),
                            interval_field_name(end)
                        )?;
                        if end == Second {
                            write!(out, "({fractional})")?;
                        }
                        Ok(())
                    }
                }
            }
        },
        TypeInfo::QDigest(domain) => write!(out, "qdigest({domain})"),
        TypeInfo::Array(child) => {
            out.write_str("array(")?;
            write_type_name(out, &child.render_type, facts)?;
            out.write_char(')')
        }
        TypeInfo::Map(key, value) => {
            out.write_str("map(")?;
            write_type_name(out, &key.render_type, facts)?;
            out.write_str(", ")?;
            write_type_name(out, &value.render_type, facts)?;
            out.write_char(')')
        }
        TypeInfo::Row(fields) => {
            out.write_str("row(")?;
            for (index, field) in fields.iter().enumerate() {
                if index != 0 {
                    out.write_str(", ")?;
                }
                if !field.name.is_empty() {
                    write_field_name(out, &field.name)?;
                    out.write_char(' ')?;
                }
                write_type_name(out, &field.field.render_type, facts)?;
            }
            out.write_char(')')
        }
    }
}
fn write_field_name(out: &mut impl Write, name: &str) -> fmt::Result {
    if field_name_unquoted(name) {
        return out.write_str(name);
    }
    out.write_char('"')?;
    for ch in name.chars() {
        if ch == '"' {
            out.write_str("\"\"")?;
        } else {
            out.write_char(ch)?;
        }
    }
    out.write_char('"')
}

fn field_name_unquoted(name: &str) -> bool {
    // Trino TypeDescriptorTranslator uses its identifier grammar and reserved
    // identifier set before ProtocolUtil formats row fields. These are protocol
    // display rules, independent of NovaRocks SQL parser keywords.
    const RESERVED: &[&str] = &[
        "ALTER",
        "AND",
        "AS",
        "AUTO",
        "BETWEEN",
        "BY",
        "CASE",
        "CAST",
        "CONSTRAINT",
        "CREATE",
        "CROSS",
        "CUBE",
        "CURRENT_CATALOG",
        "CURRENT_DATE",
        "CURRENT_PATH",
        "CURRENT_ROLE",
        "CURRENT_SCHEMA",
        "CURRENT_TIME",
        "CURRENT_TIMESTAMP",
        "CURRENT_USER",
        "DEALLOCATE",
        "DELETE",
        "DESCRIBE",
        "DISTINCT",
        "DROP",
        "ELSE",
        "END",
        "ESCAPE",
        "EXCEPT",
        "EXISTS",
        "EXTRACT",
        "FALSE",
        "FOR",
        "FROM",
        "FULL",
        "GROUP",
        "GROUPING",
        "HAVING",
        "IN",
        "INNER",
        "INSERT",
        "INTERSECT",
        "INTO",
        "IS",
        "JOIN",
        "JSON_ARRAY",
        "JSON_EXISTS",
        "JSON_OBJECT",
        "JSON_QUERY",
        "JSON_SERIALIZE",
        "JSON_TABLE",
        "JSON_VALUE",
        "LEFT",
        "LIKE",
        "LISTAGG",
        "LOCALTIME",
        "LOCALTIMESTAMP",
        "NATURAL",
        "NORMALIZE",
        "NOT",
        "NULL",
        "ON",
        "OR",
        "ORDER",
        "OUTER",
        "OVERLAPS",
        "PREPARE",
        "RECURSIVE",
        "RIGHT",
        "ROLLUP",
        "SELECT",
        "SKIP",
        "TABLE",
        "THEN",
        "TRIM",
        "TRUE",
        "UESCAPE",
        "UNION",
        "UNNEST",
        "USING",
        "VALUES",
        "WHEN",
        "WHERE",
        "WITH",
    ];
    let valid = !name.is_empty()
        && !name.as_bytes()[0].is_ascii_digit()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_');
    valid
        && !RESERVED
            .iter()
            .any(|reserved| name.eq_ignore_ascii_case(reserved))
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_result_types::{NamedRenderField, RenderField, RenderPresentation};

    #[test]
    fn nested_type_name_bytes_include_escaped_utf8_and_capability_dependent_names() {
        let field = |name: &str, render_type| NamedRenderField {
            name: name.into(),
            field: RenderField {
                render_type,
                nullable: true,
                presentation: RenderPresentation::TrinoValue,
            },
        };
        let ty = RenderType::Struct(vec![
            field(
                "时\"刻",
                RenderType::Temporal(RenderTemporalType::TimestampWithTimeZone(6)),
            ),
            field("n", RenderType::Number),
            field("v", RenderType::Variant),
        ]);
        for (capable, expected) in [
            (
                false,
                r#"row("时""刻" timestamp with time zone, n varchar, v json)"#,
            ),
            (
                true,
                r#"row("时""刻" timestamp(6) with time zone, n number, v variant)"#,
            ),
        ] {
            let facts = TrinoJsonFacts {
                parametric_datetime: capable,
                number: capable,
                variant_binary: capable,
                ..Default::default()
            };
            assert_eq!(type_name_bytes(&ty, facts).unwrap(), expected.len());
            let text = type_name(&ty, facts).unwrap();
            assert_eq!(text, expected);
            assert_eq!(text.capacity(), expected.len());
        }
    }

    #[test]
    fn bounded_string_writer_refuses_growth_and_resource_failures_stay_typed() {
        let mut writer = ExactName {
            value: exact_string(1).unwrap(),
            limit: 1,
        };
        writer.write_str("x").unwrap();
        assert!(writer.write_str("中").is_err());
        assert_eq!(writer.value, "x");
        assert_eq!(writer.value.capacity(), 1);
        for error in [
            ColumnsError::BackingSizeOverflow,
            ColumnsError::BackingLimitExceeded,
            ColumnsError::AllocationFailed,
        ] {
            assert!(error.is_backing_failure());
        }
        assert!(!ColumnsError::UnsupportedFrozenType.is_backing_failure());
    }
}

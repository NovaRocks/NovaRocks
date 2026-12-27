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

//! Trino column metadata projected only from the frozen client render contract.
use novarocks_result_types::{
    CharacterKind, ClientPresentationFamily, ClientRenderSchema, RenderIntervalField,
    RenderTemporalType, RenderTimeUnit, RenderType, TrinoJsonFacts,
};
use serde::Serialize;
use std::fmt::{self, Write};

#[derive(Clone, Debug, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TrinoColumn {
    pub name: String,
    #[serde(rename = "type")]
    pub type_name: String,
    pub type_signature: ClientTypeSignature,
}

#[derive(Clone, Debug, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ClientTypeSignature {
    raw_type: &'static str,
    arguments: Vec<ClientTypeArgument>,
}

#[derive(Clone, Debug, Serialize, PartialEq)]
#[serde(tag = "kind", content = "value")]
enum ClientTypeArgument {
    #[serde(rename = "LONG")]
    Long(u64),
    #[serde(rename = "TYPE")]
    Type(ClientTypeSignature),
    #[serde(rename = "NAMED_TYPE")]
    NamedType(NamedTypeSignature),
}
#[derive(Clone, Debug, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct NamedTypeSignature {
    field_name: Option<RowFieldName>,
    type_signature: ClientTypeSignature,
}
#[derive(Clone, Debug, Serialize, PartialEq)]
struct RowFieldName {
    name: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ColumnsError {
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
    pub(crate) fn is_backing_failure(self) -> bool {
        matches!(
            self,
            Self::BackingSizeOverflow | Self::BackingLimitExceeded | Self::AllocationFailed
        )
    }
}

/// Observe the complete owned heap graph, including spare vector/string capacity.
/// Inline column and argument storage is counted by its containing vector only;
/// static type-name literals own no allocation. This observation grants no bytes.
pub(crate) fn columns_backing_bytes(columns: &Vec<TrinoColumn>) -> Result<usize, ColumnsError> {
    let mut bytes = columns
        .capacity()
        .checked_mul(std::mem::size_of::<TrinoColumn>())
        .ok_or(ColumnsError::BackingSizeOverflow)?;
    for column in columns {
        add_backing(&mut bytes, column.name.capacity())?;
        add_backing(&mut bytes, column.type_name.capacity())?;
        signature_backing(&column.type_signature, &mut bytes)?;
    }
    Ok(bytes)
}

fn add_backing(bytes: &mut usize, additional: usize) -> Result<(), ColumnsError> {
    *bytes = bytes
        .checked_add(additional)
        .ok_or(ColumnsError::BackingSizeOverflow)?;
    Ok(())
}

fn signature_backing(
    signature: &ClientTypeSignature,
    bytes: &mut usize,
) -> Result<(), ColumnsError> {
    add_backing(
        bytes,
        signature
            .arguments
            .capacity()
            .checked_mul(std::mem::size_of::<ClientTypeArgument>())
            .ok_or(ColumnsError::BackingSizeOverflow)?,
    )?;
    for argument in &signature.arguments {
        match argument {
            ClientTypeArgument::Long(_) => {}
            ClientTypeArgument::Type(child) => signature_backing(child, bytes)?,
            ClientTypeArgument::NamedType(child) => {
                if let Some(name) = &child.field_name {
                    add_backing(bytes, name.name.capacity())?;
                }
                signature_backing(&child.type_signature, bytes)?;
            }
        }
    }
    Ok(())
}

/// A source-only bound for all new owned metadata, computed without allocation.
/// The builder below allocates exactly these final blocks and never creates
/// transient child type-name strings, escaped-name strings or join buffers.
pub(crate) fn columns_construction_backing_bound(
    schema: &ClientRenderSchema,
) -> Result<usize, ColumnsError> {
    let facts = trino_facts(schema);
    let mut bytes = schema
        .columns()
        .len()
        .checked_mul(std::mem::size_of::<TrinoColumn>())
        .ok_or(ColumnsError::BackingSizeOverflow)?;
    for column in schema.columns() {
        let signature = signature_construction_backing(&column.field.render_type, facts)?;
        add_backing(&mut bytes, column.name.len())?;
        add_backing(
            &mut bytes,
            counted_type_name(&column.field.render_type, facts)?,
        )?;
        add_backing(&mut bytes, signature)?;
    }
    Ok(bytes)
}

/// Pure callers use the exact construction bound. Runtime callers must supply
/// the available extent already admitted by their original result window.
#[cfg(test)]
pub(crate) fn columns(schema: &ClientRenderSchema) -> Result<Vec<TrinoColumn>, ColumnsError> {
    columns_with_backing_limit(schema, columns_construction_backing_bound(schema)?)
}
pub(crate) fn columns_with_backing_limit(
    schema: &ClientRenderSchema,
    limit: usize,
) -> Result<Vec<TrinoColumn>, ColumnsError> {
    let bound = columns_construction_backing_bound(schema)?;
    if bound > limit {
        return Err(ColumnsError::BackingLimitExceeded);
    }
    let facts = trino_facts(schema);
    let mut projected = exact_vec(schema.columns().len())?;
    for column in schema.columns() {
        projected.push(TrinoColumn {
            name: exact_copy(&column.name)?,
            type_name: exact_type_name(&column.field.render_type, facts)?,
            type_signature: exact_signature(&column.field.render_type, facts)?,
        });
    }
    if columns_backing_bytes(&projected)? > bound {
        return Err(ColumnsError::BackingLimitExceeded);
    }
    Ok(projected)
}
fn trino_facts(schema: &ClientRenderSchema) -> TrinoJsonFacts {
    let ClientPresentationFamily::TrinoJson(facts) = schema.family();
    *facts
}
fn exact_vec<T>(length: usize) -> Result<Vec<T>, ColumnsError> {
    let mut value = Vec::new();
    value
        .try_reserve_exact(length)
        .map_err(|_| ColumnsError::AllocationFailed)?;
    if value.capacity() != length {
        return Err(ColumnsError::BackingLimitExceeded);
    }
    Ok(value)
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
fn exact_copy(source: &str) -> Result<String, ColumnsError> {
    let mut value = exact_string(source.len())?;
    value.push_str(source);
    Ok(value)
}
fn signature(raw_type: &'static str, arguments: Vec<ClientTypeArgument>) -> ClientTypeSignature {
    ClientTypeSignature {
        raw_type,
        arguments,
    }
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
struct ScalarInfo {
    raw_type: &'static str,
    name: ScalarName,
    arguments: [u64; 4],
    argument_count: usize,
}
enum TypeInfo<'a> {
    Scalar(ScalarInfo),
    QDigest(&'static str),
    Array(&'a novarocks_result_types::RenderField),
    Map(
        &'a novarocks_result_types::RenderField,
        &'a novarocks_result_types::RenderField,
    ),
    Row(&'a [novarocks_result_types::NamedRenderField]),
}
fn type_info(ty: &RenderType, facts: TrinoJsonFacts) -> Result<TypeInfo<'_>, ColumnsError> {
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
        N::Uuid => plain("uuid"),
        N::Color => plain("color"),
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
fn argument_backing(length: usize) -> Result<usize, ColumnsError> {
    length
        .checked_mul(std::mem::size_of::<ClientTypeArgument>())
        .ok_or(ColumnsError::BackingSizeOverflow)
}
fn signature_construction_backing(
    ty: &RenderType,
    facts: TrinoJsonFacts,
) -> Result<usize, ColumnsError> {
    let mut bytes = 0;
    match type_info(ty, facts)? {
        TypeInfo::Scalar(info) => add_backing(&mut bytes, argument_backing(info.argument_count)?)?,
        TypeInfo::QDigest(_) => add_backing(&mut bytes, argument_backing(1)?)?,
        TypeInfo::Array(child) => {
            add_backing(&mut bytes, argument_backing(1)?)?;
            add_backing(
                &mut bytes,
                signature_construction_backing(&child.render_type, facts)?,
            )?;
        }
        TypeInfo::Map(key, value) => {
            add_backing(&mut bytes, argument_backing(2)?)?;
            add_backing(
                &mut bytes,
                signature_construction_backing(&key.render_type, facts)?,
            )?;
            add_backing(
                &mut bytes,
                signature_construction_backing(&value.render_type, facts)?,
            )?;
        }
        TypeInfo::Row(fields) => {
            add_backing(&mut bytes, argument_backing(fields.len())?)?;
            for field in fields {
                add_backing(&mut bytes, field.name.len())?;
                add_backing(
                    &mut bytes,
                    signature_construction_backing(&field.field.render_type, facts)?,
                )?;
            }
        }
    }
    Ok(bytes)
}
fn exact_signature(
    ty: &RenderType,
    facts: TrinoJsonFacts,
) -> Result<ClientTypeSignature, ColumnsError> {
    Ok(match type_info(ty, facts)? {
        TypeInfo::Scalar(info) => {
            let mut arguments = exact_vec(info.argument_count)?;
            for value in &info.arguments[..info.argument_count] {
                arguments.push(ClientTypeArgument::Long(*value));
            }
            signature(info.raw_type, arguments)
        }
        TypeInfo::QDigest(domain) => {
            let mut arguments = exact_vec(1)?;
            arguments.push(ClientTypeArgument::Type(signature(domain, Vec::new())));
            signature("qdigest", arguments)
        }
        TypeInfo::Array(child) => {
            let mut arguments = exact_vec(1)?;
            arguments.push(ClientTypeArgument::Type(exact_signature(
                &child.render_type,
                facts,
            )?));
            signature("array", arguments)
        }
        TypeInfo::Map(key, value) => {
            let mut arguments = exact_vec(2)?;
            arguments.push(ClientTypeArgument::Type(exact_signature(
                &key.render_type,
                facts,
            )?));
            arguments.push(ClientTypeArgument::Type(exact_signature(
                &value.render_type,
                facts,
            )?));
            signature("map", arguments)
        }
        TypeInfo::Row(fields) => {
            let mut arguments = exact_vec(fields.len())?;
            for field in fields {
                let field_name = if field.name.is_empty() {
                    None
                } else {
                    Some(RowFieldName {
                        name: exact_copy(&field.name)?,
                    })
                };
                arguments.push(ClientTypeArgument::NamedType(NamedTypeSignature {
                    field_name,
                    type_signature: exact_signature(&field.field.render_type, facts)?,
                }));
            }
            signature("row", arguments)
        }
    })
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
fn counted_type_name(ty: &RenderType, facts: TrinoJsonFacts) -> Result<usize, ColumnsError> {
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
/// DESCRIBE always uses exact datetime precision; interval text uses the client capability.
pub fn described_type_name(ty: &RenderType, mut facts: TrinoJsonFacts) -> Result<String, String> {
    facts.parametric_datetime = true;
    exact_type_name(ty, facts).map_err(|error| error.to_string())
}

/// Count the same presentation bytes emitted by `described_type_name`.
pub fn described_type_name_bytes(
    ty: &RenderType,
    mut facts: TrinoJsonFacts,
) -> Result<usize, String> {
    facts.parametric_datetime = true;
    counted_type_name(ty, facts).map_err(|error| error.to_string())
}

fn exact_type_name(ty: &RenderType, facts: TrinoJsonFacts) -> Result<String, ColumnsError> {
    let length = counted_type_name(ty, facts)?;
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
    use novarocks_result_types::{NamedRenderField, RenderColumn, RenderField, RenderPresentation};
    use serde_json::json;
    fn field(render_type: RenderType) -> RenderField {
        RenderField {
            render_type,
            nullable: true,
            presentation: RenderPresentation::TrinoValue,
        }
    }
    fn schema(types: Vec<RenderType>, facts: TrinoJsonFacts) -> ClientRenderSchema {
        let len = types.len();
        ClientRenderSchema::try_new(
            ClientPresentationFamily::TrinoJson(facts),
            types
                .into_iter()
                .enumerate()
                .map(|(index, ty)| RenderColumn {
                    source_ordinal: index as u32,
                    source_slot: None,
                    name: format!("c{index}"),
                    field: field(ty),
                })
                .collect(),
            len,
        )
        .unwrap()
    }
    #[test]
    fn scalar_metadata_uses_trino_names_and_signature_parameter_kinds() {
        let types = vec![
            RenderType::Null,
            RenderType::Boolean,
            RenderType::SignedInteger(8),
            RenderType::SignedInteger(16),
            RenderType::SignedInteger(32),
            RenderType::SignedInteger(64),
            RenderType::Float32,
            RenderType::Float64,
            RenderType::String,
            RenderType::Binary,
            RenderType::Date,
            RenderType::Json,
            RenderType::Decimal {
                bits: 128,
                precision: 10,
                scale: 2,
            },
        ];
        let columns = columns(&schema(types, TrinoJsonFacts::default())).unwrap();
        assert_eq!(
            columns
                .iter()
                .map(|column| column.type_name.as_str())
                .collect::<Vec<_>>(),
            [
                "unknown",
                "boolean",
                "tinyint",
                "smallint",
                "integer",
                "bigint",
                "real",
                "double",
                "varchar",
                "varbinary",
                "date",
                "json",
                "decimal(10, 2)"
            ]
        );
        assert_eq!(
            serde_json::to_value(&columns[8]).unwrap(),
            json!({"name":"c8", "type":"varchar", "typeSignature":{"rawType":"varchar","arguments":[{"kind":"LONG","value":2147483647}]}})
        );
        assert_eq!(
            serde_json::to_value(&columns[12].type_signature).unwrap(),
            json!({"rawType":"decimal","arguments":[{"kind":"LONG","value":10},{"kind":"LONG","value":2}]})
        );
    }
    #[test]
    fn hyperloglog_and_tdigest_retain_their_names_and_signatures_at_every_depth() {
        use RenderType as N;
        for (render, name) in [
            (N::HyperLogLog, "HyperLogLog"),
            (N::TDigest, "tdigest"),
            (N::SetDigest, "SetDigest"),
        ] {
            let types = vec![render.clone(), N::Binary, N::List(Box::new(field(render)))];
            let columns = columns(&schema(types, TrinoJsonFacts::default())).unwrap();
            let leaf = json!({"rawType": name, "arguments": []});
            assert_eq!(columns[0].type_name, name);
            assert_eq!(
                serde_json::to_value(&columns[0].type_signature).unwrap(),
                leaf
            );
            assert_eq!(columns[1].type_name, "varbinary");
            assert_eq!(columns[2].type_name, format!("array({name})"));
            let nested = serde_json::to_value(&columns[2].type_signature).unwrap();
            assert_eq!(nested["arguments"][0]["value"], leaf);
        }
    }

    #[test]
    fn color_columns_keep_the_nominal_type_inside_arrays_and_histograms() {
        use RenderType as N;
        let fields = vec![
            N::Color,
            N::List(Box::new(field(N::Color))),
            N::Map {
                key: Box::new(RenderField {
                    nullable: false,
                    ..field(N::Color)
                }),
                value: Box::new(field(N::SignedInteger(64))),
            },
        ];
        let projected = assert_exact_construction(&schema(fields, TrinoJsonFacts::default()));
        let leaf = json!({"rawType": "color", "arguments": []});
        assert_eq!(projected[0].type_name, "color");
        assert_eq!(
            serde_json::to_value(&projected[0].type_signature).unwrap(),
            leaf
        );
        assert_eq!(projected[1].type_name, "array(color)");
        assert_eq!(projected[2].type_name, "map(color, bigint)");
        for column in &projected[1..] {
            let nested = serde_json::to_value(&column.type_signature).unwrap();
            assert_eq!(nested["arguments"][0]["value"], leaf);
        }
    }

    #[test]
    fn qdigest_projects_a_type_argument_in_direct_and_nested_columns() {
        use RenderType as N;
        for (ty, domain) in [
            (N::QDigestBigint, "bigint"),
            (N::QDigestReal, "real"),
            (N::QDigestDouble, "double"),
        ] {
            let fields = vec![ty.clone(), N::List(Box::new(field(ty)))];
            let projected = assert_exact_construction(&schema(fields, TrinoJsonFacts::default()));
            let leaf = json!({
                "rawType": "qdigest",
                "arguments": [{"kind": "TYPE", "value": {"rawType": domain, "arguments": []}}]
            });
            assert_eq!(projected[0].type_name, format!("qdigest({domain})"));
            assert_eq!(
                serde_json::to_value(&projected[0].type_signature).unwrap(),
                leaf
            );
            assert_eq!(projected[1].type_name, format!("array(qdigest({domain}))"));
            let array = serde_json::to_value(&projected[1].type_signature).unwrap();
            assert_eq!(array["arguments"][0]["value"], leaf);
        }
    }

    #[test]
    fn presentation_capabilities_apply_recursively_to_types_and_signatures() {
        let ty = RenderType::Struct(vec![
            NamedRenderField {
                name: "event".into(),
                field: field(RenderType::Timestamp {
                    unit: RenderTimeUnit::Microsecond,
                    timezone: Some("UTC".into()),
                }),
            },
            NamedRenderField {
                name: "value".into(),
                field: field(RenderType::Variant),
            },
        ]);
        for (facts, time, variant) in [
            (
                TrinoJsonFacts::default(),
                "timestamp with time zone",
                "json",
            ),
            (
                TrinoJsonFacts {
                    parametric_datetime: true,
                    parametric_interval: false,
                    variant: true,
                    variant_binary: false,
                    number: false,
                },
                "timestamp(6) with time zone",
                "variant",
            ),
            (
                TrinoJsonFacts {
                    parametric_datetime: false,
                    parametric_interval: false,
                    variant: false,
                    variant_binary: true,
                    number: false,
                },
                "timestamp with time zone",
                "variant",
            ),
            (
                TrinoJsonFacts {
                    parametric_datetime: true,
                    parametric_interval: false,
                    variant: true,
                    variant_binary: true,
                    number: false,
                },
                "timestamp(6) with time zone",
                "variant",
            ),
        ] {
            let columns = columns(&schema(vec![ty.clone()], facts)).unwrap();
            assert_eq!(
                columns[0].type_name,
                format!("row(event {time}, value {variant})")
            );
            let value = serde_json::to_value(&columns[0].type_signature).unwrap();
            assert_eq!(value["arguments"][0]["kind"], "NAMED_TYPE");
            assert_eq!(
                value["arguments"][0]["value"]["fieldName"],
                json!({"name":"event"})
            );
            assert_eq!(
                value["arguments"][0]["value"]["typeSignature"]["rawType"],
                "timestamp with time zone"
            );
            assert_eq!(
                value["arguments"][1]["value"]["typeSignature"]["rawType"],
                variant
            );
            assert_eq!(
                value["arguments"][0]["value"]["typeSignature"]["arguments"],
                if facts.parametric_datetime {
                    json!([{"kind":"LONG","value":6}])
                } else {
                    json!([])
                }
            );
        }
    }
    #[test]
    fn nested_container_metadata_and_quoted_row_names_are_exact() {
        let ty = RenderType::List(Box::new(field(RenderType::Map {
            key: Box::new(field(RenderType::String)),
            value: Box::new(field(RenderType::Struct(vec![
                NamedRenderField {
                    name: "select".into(),
                    field: field(RenderType::Boolean),
                },
                NamedRenderField {
                    name: "a\"b".into(),
                    field: field(RenderType::SignedInteger(64)),
                },
                NamedRenderField {
                    name: "json_serialize".into(),
                    field: field(RenderType::Boolean),
                },
            ]))),
        })));
        let columns = columns(&schema(vec![ty], TrinoJsonFacts::default())).unwrap();
        assert_eq!(
            columns[0].type_name,
            "array(map(varchar, row(\"select\" boolean, \"a\"\"b\" bigint, \"json_serialize\" boolean)))"
        );
        let value = serde_json::to_value(&columns[0]).unwrap();
        assert_eq!(value["typeSignature"]["arguments"][0]["kind"], "TYPE");
        assert_eq!(
            value["typeSignature"]["arguments"][0]["value"]["rawType"],
            "map"
        );
    }
    #[test]
    fn number_capability_projects_exact_recursive_leaf_signatures() {
        use RenderType as N;

        let types = vec![
            N::Number,
            N::Struct(vec![
                NamedRenderField {
                    name: "a".into(),
                    field: field(N::List(Box::new(field(N::Number)))),
                },
                NamedRenderField {
                    name: "m".into(),
                    field: field(N::Map {
                        key: Box::new(field(N::String)),
                        value: Box::new(field(N::Number)),
                    }),
                },
            ]),
        ];
        for number in [false, true] {
            let schema = schema(
                types.clone(),
                TrinoJsonFacts {
                    number,
                    ..TrinoJsonFacts::default()
                },
            );
            let expected = if number { "number" } else { "varchar" };
            let columns = columns(&schema).unwrap();
            let leaf = json!({"rawType": expected, "arguments": []});
            assert_eq!(columns[0].type_name, expected);
            assert_eq!(
                serde_json::to_value(&columns[0].type_signature).unwrap(),
                leaf
            );
            assert_eq!(
                columns[1].type_name,
                format!("row(a array({expected}), m map(varchar, {expected}))")
            );
            let nested = serde_json::to_value(&columns[1].type_signature).unwrap();
            let array = &nested["arguments"][0]["value"]["typeSignature"];
            assert_eq!(array["arguments"][0]["value"], leaf);
            let map = &nested["arguments"][1]["value"]["typeSignature"];
            assert_eq!(
                map["arguments"][0]["value"],
                json!({
                    "rawType": "varchar",
                    "arguments": [{"kind": "LONG", "value": 2_147_483_647}]
                })
            );
            assert_eq!(map["arguments"][1]["value"], leaf);
            assert_eq!(schema.columns()[0].field.render_type, N::Number);
        }
    }

    #[test]
    fn anonymous_row_fields_keep_named_type_with_a_null_field_name() {
        let ty = RenderType::Struct(vec![
            NamedRenderField {
                name: String::new(),
                field: field(RenderType::Boolean),
            },
            NamedRenderField {
                name: "Id".into(),
                field: field(RenderType::SignedInteger(64)),
            },
        ]);
        let columns = columns(&schema(vec![ty], TrinoJsonFacts::default())).unwrap();
        assert_eq!(columns[0].type_name, "row(boolean, Id bigint)");
        let value = serde_json::to_value(&columns[0]).unwrap();
        assert_eq!(
            value["typeSignature"]["arguments"],
            json!([
                {"kind": "NAMED_TYPE", "value": {"fieldName": null, "typeSignature": {"rawType": "boolean", "arguments": []}}},
                {"kind": "NAMED_TYPE", "value": {"fieldName": {"name": "Id"}, "typeSignature": {"rawType": "bigint", "arguments": []}}}
            ])
        );
    }
    #[test]
    fn temporal_units_have_exact_precision_or_no_precision() {
        for (unit, p) in [
            (RenderTimeUnit::Second, 0),
            (RenderTimeUnit::Millisecond, 3),
            (RenderTimeUnit::Microsecond, 6),
            (RenderTimeUnit::Nanosecond, 9),
        ] {
            for parametric_datetime in [true, false] {
                let facts = TrinoJsonFacts {
                    parametric_datetime,
                    ..Default::default()
                };
                let columns = columns(&schema(
                    vec![
                        RenderType::Time { unit },
                        RenderType::Timestamp {
                            unit,
                            timezone: None,
                        },
                    ],
                    facts,
                ))
                .unwrap();
                assert_eq!(
                    columns[0].type_name,
                    if parametric_datetime {
                        format!("time({p})")
                    } else {
                        "time".into()
                    }
                );
                assert_eq!(
                    columns[1].type_name,
                    if parametric_datetime {
                        format!("timestamp({p})")
                    } else {
                        "timestamp".into()
                    }
                );
            }
        }
    }
    #[test]
    fn backing_observation_counts_spare_capacity_and_nested_heap_once() {
        let mut field_name = String::with_capacity(73);
        field_name.push_str("field");
        let mut nested_arguments = Vec::with_capacity(5);
        nested_arguments.push(ClientTypeArgument::Long(17));
        let nested_capacity = nested_arguments.capacity();
        let mut arguments = Vec::with_capacity(7);
        arguments.push(ClientTypeArgument::NamedType(NamedTypeSignature {
            field_name: Some(RowFieldName { name: field_name }),
            type_signature: signature("decimal", nested_arguments),
        }));
        let mut type_arguments = Vec::with_capacity(3);
        type_arguments.push(ClientTypeArgument::Long(2_147_483_647));
        let type_arguments_capacity = type_arguments.capacity();
        arguments.push(ClientTypeArgument::Type(signature(
            "varchar",
            type_arguments,
        )));
        let arguments_capacity = arguments.capacity();
        let mut name = String::with_capacity(91);
        name.push('c');
        let mut type_name = String::with_capacity(117);
        type_name.push_str("row(field decimal(17, 0))");
        let mut projected = Vec::with_capacity(11);
        projected.push(TrinoColumn {
            name,
            type_name,
            type_signature: signature("row", arguments),
        });
        let column = &projected[0];
        let ClientTypeArgument::NamedType(named) = &column.type_signature.arguments[0] else {
            unreachable!("test constructed a named argument");
        };
        let expected = projected.capacity() * std::mem::size_of::<TrinoColumn>()
            + column.name.capacity()
            + column.type_name.capacity()
            + arguments_capacity * std::mem::size_of::<ClientTypeArgument>()
            + named.field_name.as_ref().unwrap().name.capacity()
            + nested_capacity * std::mem::size_of::<ClientTypeArgument>()
            + type_arguments_capacity * std::mem::size_of::<ClientTypeArgument>();
        assert_eq!(columns_backing_bytes(&projected).unwrap(), expected);
        assert!(expected > serde_json::to_vec(&projected).unwrap().len());
    }

    #[test]
    fn backing_observation_follows_actual_capacity_without_counting_static_type_literals() {
        let mut projected = Vec::with_capacity(2);
        projected.push(TrinoColumn {
            name: String::new(),
            type_name: String::new(),
            type_signature: signature("timestamp with time zone", Vec::new()),
        });
        assert_eq!(
            columns_backing_bytes(&projected).unwrap(),
            projected.capacity() * std::mem::size_of::<TrinoColumn>(),
        );
        let before = columns_backing_bytes(&projected).unwrap();
        let previous = projected[0].name.capacity();
        projected[0].name.reserve_exact(1024);
        assert_eq!(
            columns_backing_bytes(&projected).unwrap() - before,
            projected[0].name.capacity() - previous,
        );
        assert_eq!(columns_backing_bytes(&Vec::new()).unwrap(), 0);
    }

    #[test]
    fn backing_size_overflow_is_a_typed_refusal() {
        let mut bytes = usize::MAX;
        assert_eq!(
            add_backing(&mut bytes, 1),
            Err(ColumnsError::BackingSizeOverflow)
        );
        assert_eq!(bytes, usize::MAX);
    }

    fn assert_exact_construction(schema: &ClientRenderSchema) -> Vec<TrinoColumn> {
        let bound = columns_construction_backing_bound(schema).unwrap();
        assert!(bound > 0);
        assert_eq!(
            columns_with_backing_limit(schema, bound - 1),
            Err(ColumnsError::BackingLimitExceeded),
        );
        let output = columns_with_backing_limit(schema, bound).unwrap();
        assert_eq!(columns_backing_bytes(&output).unwrap(), bound);
        assert_eq!(output.capacity(), output.len());
        for column in &output {
            assert_eq!(column.name.capacity(), column.name.len());
            assert_eq!(column.type_name.capacity(), column.type_name.len());
        }
        output
    }

    #[test]
    fn temporal_signatures_preserve_exact_parameters_through_nested_shapes() {
        use RenderType as N;
        use novarocks_result_types::{RenderIntervalField as F, RenderTemporalType as T};
        let types = vec![
            N::Temporal(T::Time(0)),
            N::Temporal(T::TimeWithTimeZone(12)),
            N::Temporal(T::Timestamp(6)),
            N::Temporal(T::TimestampWithTimeZone(12)),
            N::List(Box::new(field(N::Temporal(T::Interval {
                start: F::Day,
                end: F::Second,
                leading_precision: 1,
                fractional_precision: 6,
            })))),
            N::Temporal(T::Interval {
                start: F::Month,
                end: F::Month,
                leading_precision: 2,
                fractional_precision: 0,
            }),
        ];
        let exact = assert_exact_construction(&schema(
            types.clone(),
            TrinoJsonFacts {
                parametric_datetime: true,
                parametric_interval: true,
                ..Default::default()
            },
        ));
        let legacy = assert_exact_construction(&schema(types, TrinoJsonFacts::default()));
        let names = |columns: &[TrinoColumn]| {
            columns
                .iter()
                .map(|c| c.type_name.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            names(&exact),
            [
                "time(0)",
                "time(12) with time zone",
                "timestamp(6)",
                "timestamp(12) with time zone",
                "array(INTERVAL DAY(1) TO SECOND(6))",
                "INTERVAL MONTH(2)"
            ]
        );
        assert_eq!(
            names(&legacy),
            [
                "time",
                "time with time zone",
                "timestamp",
                "timestamp with time zone",
                "array(interval day to second)",
                "interval year to month"
            ]
        );
        assert_eq!(
            serde_json::to_value(&exact[4].type_signature).unwrap(),
            json!({
                "rawType": "array",
                "arguments": [{"kind": "TYPE", "value": {
                    "rawType": "interval day to second",
                    "arguments": [
                        {"kind": "LONG", "value": 2}, {"kind": "LONG", "value": 5},
                        {"kind": "LONG", "value": 1}, {"kind": "LONG", "value": 6}
                    ]
                }}]
            })
        );
        assert_eq!(
            exact[5].type_signature.arguments,
            [
                ClientTypeArgument::Long(1),
                ClientTypeArgument::Long(1),
                ClientTypeArgument::Long(2)
            ]
        );
        assert_eq!(legacy[5].type_signature.arguments, []);
    }

    #[test]
    fn construction_bound_matches_exact_builder_for_every_supported_scalar_and_capability() {
        for parametric_datetime in [false, true] {
            for variant in [false, true] {
                for variant_binary in [false, true] {
                    let facts = TrinoJsonFacts {
                        parametric_datetime,
                        parametric_interval: false,
                        variant,
                        variant_binary,
                        number: false,
                    };
                    let mut types = vec![
                        RenderType::Null,
                        RenderType::Boolean,
                        RenderType::Float32,
                        RenderType::Float64,
                        RenderType::String,
                        RenderType::Binary,
                        RenderType::Date,
                        RenderType::Json,
                        RenderType::Variant,
                        RenderType::Number,
                    ];
                    for bits in [8, 16, 32, 64] {
                        types.push(RenderType::SignedInteger(bits));
                    }
                    for unit in [
                        RenderTimeUnit::Second,
                        RenderTimeUnit::Millisecond,
                        RenderTimeUnit::Microsecond,
                        RenderTimeUnit::Nanosecond,
                    ] {
                        types.push(RenderType::Time { unit });
                        types.push(RenderType::Timestamp {
                            unit,
                            timezone: None,
                        });
                        types.push(RenderType::Timestamp {
                            unit,
                            timezone: Some("UTC".into()),
                        });
                    }
                    for bits in [128, 256] {
                        // Frozen presentation metadata accepts nested Decimal256;
                        // top-level SQL carrier admission remains its original owner.
                        types.push(RenderType::List(Box::new(field(RenderType::Decimal {
                            bits,
                            precision: 38,
                            scale: 18,
                        }))));
                    }
                    for number in [false, true] {
                        let schema = schema(types.clone(), TrinoJsonFacts { number, ..facts });
                        let _ = assert_exact_construction(&schema);
                    }
                }
            }
        }
    }

    #[test]
    fn deep_and_wide_metadata_has_no_unaccounted_child_name_or_join_allocations() {
        let mut deep = RenderType::String;
        for _ in 1..novarocks_result_types::RootProfileV1::MAX_DEPTH {
            deep = RenderType::List(Box::new(field(deep)));
        }
        let deep_schema = schema(vec![deep], TrinoJsonFacts::default());
        let deep_columns = assert_exact_construction(&deep_schema);
        let depth = novarocks_result_types::RootProfileV1::MAX_DEPTH - 1;
        assert_eq!(
            deep_columns[0].type_name,
            format!("{}varchar{}", "array(".repeat(depth), ")".repeat(depth))
        );

        let mut children = Vec::with_capacity(64);
        for index in 0..32 {
            let mut name = String::with_capacity(1024);
            name.push_str(&format!("quoted\"中{index}"));
            children.push(NamedRenderField {
                name,
                field: field(RenderType::Map {
                    key: Box::new(field(RenderType::String)),
                    value: Box::new(field(RenderType::Timestamp {
                        unit: RenderTimeUnit::Nanosecond,
                        timezone: Some("UTC".into()),
                    })),
                }),
            });
        }
        let wide_schema = schema(
            vec![RenderType::Struct(children)],
            TrinoJsonFacts {
                parametric_datetime: true,
                ..Default::default()
            },
        );
        let wide_columns = assert_exact_construction(&wide_schema);
        let expected_fields = (0..32)
            .map(|index| {
                format!("\"quoted\"\"中{index}\" map(varchar, timestamp(9) with time zone)")
            })
            .collect::<Vec<_>>()
            .join(", ");
        assert_eq!(wide_columns[0].type_name, format!("row({expected_fields})"));
        assert!(columns_backing_bytes(&wide_columns).unwrap() < wide_schema.backing_bytes());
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

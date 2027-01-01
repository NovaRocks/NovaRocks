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

use std::collections::BTreeSet;
use std::mem::size_of;

use bytes::Bytes;
use novarocks_connector_api::connector::read_stack::{
    ConnectorReadSplitFacts, ConnectorSplit, ConnectorTableHandle, SchemaTableName,
};
use novarocks_connector_api::connector::{
    ConnectorDecodeContext, ConnectorPrivateDecoder, ConnectorPrivateEncoder,
};
use novarocks_connector_types::{ConnectorCodecError, ConnectorCodecErrorKind, ConnectorFieldPath};
use prost::Message;

use crate::domain::{
    PaimonBucketMode, PaimonColumn, PaimonMergeEngine, PaimonReadView, PaimonSplit, PaimonTable,
};
use crate::schema::PaimonDataType;

use super::dto;

struct StrictSchema {
    name: &'static str,
    fields: &'static [(u32, u8)],
    repeated: &'static [u32],
    children: &'static [(u32, &'static StrictSchema)],
}

static DATA_TYPE_SCHEMA: StrictSchema = StrictSchema {
    name: "paimon_read_column.data_type",
    fields: &[(1, 0), (2, 0), (3, 0), (4, 0)],
    repeated: &[],
    children: &[],
};
static COLUMN_SCHEMA: StrictSchema = StrictSchema {
    name: "paimon_read_column",
    fields: &[(1, 0), (2, 2), (3, 2), (4, 0), (5, 0)],
    repeated: &[],
    children: &[(3, &DATA_TYPE_SCHEMA)],
};

#[derive(Clone, Copy, Debug, Default)]
pub struct PaimonReadWireCodec;

impl ConnectorPrivateEncoder<PaimonTable> for PaimonReadWireCodec {
    fn encode_private(&self, value: &PaimonTable) -> Result<Bytes, ConnectorCodecError> {
        let name = value.schema_table_name();
        Ok(Bytes::from(
            dto::PaimonTablePayload {
                schema_name: name.schema_name().to_string(),
                table_name: name.table_name().to_string(),
                table_location: value.location().to_string(),
                merge_engine: encode_merge(value.merge_engine()) as i32,
                bucket_mode: encode_bucket(value.bucket_mode()) as i32,
                primary_key_field_ids: value.primary_key_field_ids().to_vec(),
                partition_field_ids: value.partition_field_ids().to_vec(),
            }
            .encode_to_vec(),
        ))
    }
}

impl ConnectorPrivateDecoder<PaimonTable> for PaimonReadWireCodec {
    fn decode_private(
        &self,
        payload: &[u8],
        context: &mut ConnectorDecodeContext<'_>,
    ) -> Result<PaimonTable, ConnectorCodecError> {
        let result = (|| {
            let raw = decode_root::<dto::PaimonTablePayload>(
                payload,
                context,
                "paimon_read_table",
                &[1, 2, 3, 4, 5],
                &[6, 7],
            )?;
            // Existing domain validation/allocation is opaque.
            context.flush_compile_control()?;
            let value = PaimonTable::try_new(
                SchemaTableName::try_new(&raw.schema_name, &raw.table_name)
                    .map_err(domain_error)?,
                &raw.table_location,
                decode_merge(raw.merge_engine)?,
                decode_bucket(raw.bucket_mode)?,
                raw.primary_key_field_ids,
                raw.partition_field_ids,
            )
            .map_err(domain_error)?;
            charge(context, payload.len(), size_of::<PaimonTable>())?;
            Ok(value)
        })();
        // The public decode attempt (including ordinary refusal) is complete.
        context.observe_compile_step()?;
        finish_decode(result, context)
    }
}

impl ConnectorPrivateEncoder<PaimonColumn> for PaimonReadWireCodec {
    fn encode_private(&self, value: &PaimonColumn) -> Result<Bytes, ConnectorCodecError> {
        Ok(Bytes::from(
            dto::PaimonColumnPayload {
                field_id: Some(value.field_id()),
                name: value.name().to_string(),
                data_type: Some(encode_type(value.data_type())),
                nullable: Some(value.nullable()),
                output_ordinal: Some(value.output_ordinal()),
            }
            .encode_to_vec(),
        ))
    }
}

impl ConnectorPrivateDecoder<PaimonColumn> for PaimonReadWireCodec {
    fn decode_private(
        &self,
        payload: &[u8],
        context: &mut ConnectorDecodeContext<'_>,
    ) -> Result<PaimonColumn, ConnectorCodecError> {
        let result = (|| {
            let raw =
                decode_strict_root::<dto::PaimonColumnPayload>(payload, context, &COLUMN_SCHEMA)?;
            let data_type = raw
                .data_type
                .as_ref()
                .ok_or_else(|| missing("paimon_read_column.data_type"))?;
            // Existing domain validation/allocation is opaque.
            context.flush_compile_control()?;
            let value = PaimonColumn::try_new(
                raw.field_id
                    .ok_or_else(|| missing("paimon_read_column.field_id"))?,
                &raw.name,
                decode_type(data_type)?,
                raw.nullable
                    .ok_or_else(|| missing("paimon_read_column.nullable"))?,
                raw.output_ordinal
                    .ok_or_else(|| missing("paimon_read_column.output_ordinal"))?,
            )
            .map_err(domain_error)?;
            charge(
                context,
                payload.len(),
                size_of::<PaimonColumn>() + raw.name.len(),
            )?;
            Ok(value)
        })();
        // The public decode attempt (including ordinary refusal) is complete.
        context.observe_compile_step()?;
        finish_decode(result, context)
    }
}

// Tied to the exact no-default-features SDK graph and the compatibility
// patchset in ADR-0483. A change to SDK serde, features or patches requires
// a representation review and new replay fixtures before rollout.
const SDK: &str =
    "paimon/4d3cabb89e9c1a2c67ead080b6ba1c1e708d5c6b/no-default/arrow60/adr0483-v1/json2";
const VIEW: u32 = 1;
const SPLIT: u32 = 2;
static PORTABLE: StrictSchema = StrictSchema {
    name: "paimon_sdk_payload",
    fields: &[(13, 0), (14, 0), (15, 2), (16, 2), (17, 2)],
    repeated: &[],
    children: &[],
};

fn pack(kind: u32, id: [u8; 32], body: &[u8]) -> Bytes {
    dto::PaimonSdkPayload {
        kind,
        revision: 3,
        representation: SDK.into(),
        recipe_id: id.to_vec(),
        body: body.to_owned(),
    }
    .encode_to_vec()
    .into()
}

fn unpack(
    payload: &[u8],
    kind: u32,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<([u8; 32], Bytes), ConnectorCodecError> {
    let name = PORTABLE.name;
    let raw = decode_strict_root::<dto::PaimonSdkPayload>(payload, context, &PORTABLE)?;
    if raw.kind != kind || raw.revision != 3 || raw.representation != SDK || raw.body.is_empty() {
        return Err(invalid(name, "incompatible Paimon SDK representation"));
    }
    let id = fixed_32(&raw.recipe_id, name)?;
    // Bound serde allocation before deserializing. Strings and escapes do
    // not contribute delimiters. The SDK owns the actual value grammar.
    let mut depth = 0usize;
    let mut quoted = false;
    let mut escaped = false;
    let mut items = 0usize;
    for chunk in raw.body.chunks(1024) {
        context.observe_compile_step()?;
        for &b in chunk {
            if escaped {
                escaped = false;
                continue;
            }
            match b {
                b'\\' if quoted => escaped = true,
                b'"' => quoted = !quoted,
                _ if quoted => {}
                b'{' | b'[' => {
                    depth += 1;
                    context.ledger().check_depth(depth)?;
                    items += 1;
                }
                b']' | b'}' => depth = depth.checked_sub(1).ok_or_else(|| malformed(name))?,
                b',' => items += 1,
                _ => {}
            }
        }
    }
    if quoted || depth != 0 {
        return Err(malformed(name));
    }
    context.ledger().charge_items(items)?;
    charge(
        context,
        raw.body.len(),
        items.saturating_mul(size_of::<usize>()),
    )?;
    context.flush_compile_control()?;
    Ok((id, raw.body.into()))
}

impl ConnectorPrivateEncoder<PaimonReadView> for PaimonReadWireCodec {
    fn encode_private(&self, value: &PaimonReadView) -> Result<Bytes, ConnectorCodecError> {
        Ok(pack(VIEW, value.id, &value.encoded))
    }
}

impl ConnectorPrivateDecoder<PaimonReadView> for PaimonReadWireCodec {
    fn decode_private(
        &self,
        payload: &[u8],
        context: &mut ConnectorDecodeContext<'_>,
    ) -> Result<PaimonReadView, ConnectorCodecError> {
        let result = (|| {
            let (id, encoded) = unpack(payload, VIEW, context)?;
            let value = PaimonReadView::decode(encoded, id, context.expected_header().catalog())
                .map_err(domain_error)?;
            context.ledger().charge_retained(
                size_of::<PaimonReadView>() + size_of::<crate::recipe::Recipe>(),
            )?;
            Ok(value)
        })();
        context.observe_compile_step()?;
        finish_decode(result, context)
    }
}

impl ConnectorPrivateEncoder<PaimonSplit> for PaimonReadWireCodec {
    fn encode_private(&self, value: &PaimonSplit) -> Result<Bytes, ConnectorCodecError> {
        Ok(pack(SPLIT, value.id, &value.encoded))
    }
}
impl PaimonReadWireCodec {
    pub fn decode_split_private(
        &self,
        payload: &[u8],
        facts: &ConnectorReadSplitFacts,
        context: &mut ConnectorDecodeContext<'_>,
    ) -> Result<PaimonSplit, ConnectorCodecError> {
        let result = (|| {
            if !facts.remotely_accessible()
                || !facts.addresses().is_empty()
                || facts.affinity_key().is_some()
            {
                return Err(invalid(PORTABLE.name, "invalid Paimon split locality"));
            }
            let (id, encoded) = unpack(payload, SPLIT, context)?;
            let unit = PaimonSplit::decode(id, encoded).map_err(domain_error)?;
            if unit.retained_size_in_bytes() != facts.retained_size_in_bytes()
                || unit.split_weight() != facts.split_weight()
            {
                return Err(invalid(
                    PORTABLE.name,
                    "invalid Paimon split scheduling facts",
                ));
            }
            context.ledger().charge_retained(
                usize::try_from(unit.retained_size_in_bytes())
                    .unwrap_or(usize::MAX)
                    .saturating_sub(unit.encoded.len().saturating_mul(2)),
            )?;
            Ok(unit)
        })();
        context.observe_compile_step()?;
        finish_decode(result, context)
    }
}

fn encode_type(value: PaimonDataType) -> dto::PaimonDataTypePayload {
    use dto::PaimonTypeKind as K;
    let (kind, precision, scale, timestamp_precision) = match value {
        PaimonDataType::Boolean => (K::Boolean, None, None, None),
        PaimonDataType::Int8 => (K::Int8, None, None, None),
        PaimonDataType::Int16 => (K::Int16, None, None, None),
        PaimonDataType::Int32 => (K::Int32, None, None, None),
        PaimonDataType::Int64 => (K::Int64, None, None, None),
        PaimonDataType::Float32 => (K::Float32, None, None, None),
        PaimonDataType::Float64 => (K::Float64, None, None, None),
        PaimonDataType::Decimal128 { precision, scale } => (
            K::Decimal128,
            Some(u32::from(precision)),
            Some(u32::from(scale)),
            None,
        ),
        PaimonDataType::Utf8 => (K::Utf8, None, None, None),
        PaimonDataType::Binary => (K::Binary, None, None, None),
        PaimonDataType::Date32 => (K::Date32, None, None, None),
        PaimonDataType::TimestampMillis { precision } => {
            (K::TimestampMillis, None, None, Some(u32::from(precision)))
        }
        PaimonDataType::TimestampMicros { precision } => {
            (K::TimestampMicros, None, None, Some(u32::from(precision)))
        }
    };
    dto::PaimonDataTypePayload {
        kind: kind as i32,
        decimal_precision: precision,
        decimal_scale: scale,
        timestamp_precision,
    }
}

fn decode_type(raw: &dto::PaimonDataTypePayload) -> Result<PaimonDataType, ConnectorCodecError> {
    use dto::PaimonTypeKind as K;
    let kind = K::try_from(raw.kind).map_err(|_| {
        invalid(
            "paimon_read_column.data_type.kind",
            "unknown Paimon type kind",
        )
    })?;
    let no_parameters = || {
        if raw.decimal_precision.is_none()
            && raw.decimal_scale.is_none()
            && raw.timestamp_precision.is_none()
        {
            Ok(())
        } else {
            Err(invalid(
                "paimon_read_column.data_type",
                "Paimon type has inconsistent parameters",
            ))
        }
    };
    let plain = |value| {
        no_parameters()?;
        Ok(value)
    };
    match kind {
        K::Boolean => plain(PaimonDataType::Boolean),
        K::Int8 => plain(PaimonDataType::Int8),
        K::Int16 => plain(PaimonDataType::Int16),
        K::Int32 => plain(PaimonDataType::Int32),
        K::Int64 => plain(PaimonDataType::Int64),
        K::Float32 => plain(PaimonDataType::Float32),
        K::Float64 => plain(PaimonDataType::Float64),
        K::Utf8 => plain(PaimonDataType::Utf8),
        K::Binary => plain(PaimonDataType::Binary),
        K::Date32 => plain(PaimonDataType::Date32),
        K::Decimal128 => PaimonDataType::decimal(
            u8::try_from(
                raw.decimal_precision
                    .ok_or_else(|| missing("paimon_read_column.data_type.decimal_precision"))?,
            )
            .map_err(|_| {
                invalid(
                    "paimon_read_column.data_type.decimal_precision",
                    "precision overflows",
                )
            })?,
            u8::try_from(
                raw.decimal_scale
                    .ok_or_else(|| missing("paimon_read_column.data_type.decimal_scale"))?,
            )
            .map_err(|_| {
                invalid(
                    "paimon_read_column.data_type.decimal_scale",
                    "scale overflows",
                )
            })?,
        )
        .map_err(domain_error),
        K::TimestampMillis | K::TimestampMicros => {
            if raw.decimal_precision.is_some() || raw.decimal_scale.is_some() {
                return Err(invalid(
                    "paimon_read_column.data_type",
                    "timestamp carries decimal parameters",
                ));
            }
            let precision = u8::try_from(
                raw.timestamp_precision
                    .ok_or_else(|| missing("paimon_read_column.data_type.timestamp_precision"))?,
            )
            .map_err(|_| {
                invalid(
                    "paimon_read_column.data_type.timestamp_precision",
                    "precision overflows",
                )
            })?;
            let value = PaimonDataType::timestamp(precision).map_err(domain_error)?;
            if (kind == K::TimestampMillis)
                != matches!(value, PaimonDataType::TimestampMillis { .. })
            {
                return Err(invalid(
                    "paimon_read_column.data_type.kind",
                    "timestamp carrier does not match precision",
                ));
            }
            Ok(value)
        }
        K::Unspecified => Err(invalid(
            "paimon_read_column.data_type.kind",
            "Paimon type kind is required",
        )),
    }
}

fn encode_merge(value: PaimonMergeEngine) -> dto::PaimonMergeEngine {
    match value {
        PaimonMergeEngine::AppendOnly => dto::PaimonMergeEngine::AppendOnly,
        PaimonMergeEngine::Deduplicate => dto::PaimonMergeEngine::Deduplicate,
    }
}
fn decode_merge(value: i32) -> Result<PaimonMergeEngine, ConnectorCodecError> {
    match dto::PaimonMergeEngine::try_from(value).ok() {
        Some(dto::PaimonMergeEngine::AppendOnly) => Ok(PaimonMergeEngine::AppendOnly),
        Some(dto::PaimonMergeEngine::Deduplicate) => Ok(PaimonMergeEngine::Deduplicate),
        _ => Err(invalid(
            "paimon_read_table.merge_engine",
            "unsupported Paimon merge engine",
        )),
    }
}
fn encode_bucket(value: PaimonBucketMode) -> dto::PaimonBucketMode {
    match value {
        PaimonBucketMode::Unbucketed => dto::PaimonBucketMode::Unbucketed,
        PaimonBucketMode::Fixed => dto::PaimonBucketMode::Fixed,
        PaimonBucketMode::Dynamic => dto::PaimonBucketMode::Dynamic,
    }
}
fn decode_bucket(value: i32) -> Result<PaimonBucketMode, ConnectorCodecError> {
    match dto::PaimonBucketMode::try_from(value).ok() {
        Some(dto::PaimonBucketMode::Unbucketed) => Ok(PaimonBucketMode::Unbucketed),
        Some(dto::PaimonBucketMode::Fixed) => Ok(PaimonBucketMode::Fixed),
        Some(dto::PaimonBucketMode::Dynamic) => Ok(PaimonBucketMode::Dynamic),
        _ => Err(invalid(
            "paimon_read_table.bucket_mode",
            "unsupported Paimon bucket mode",
        )),
    }
}
fn decode_strict_root<M: Message + Default>(
    payload: &[u8],
    context: &mut ConnectorDecodeContext<'_>,
    schema: &'static StrictSchema,
) -> Result<M, ConnectorCodecError> {
    context.ledger().charge_raw(payload.len())?;
    scan_strict_message(payload, context, schema, 0)?;
    context.flush_compile_control()?;
    let decoded = M::decode(payload).map_err(|error| {
        invalid(
            schema.name,
            format!("malformed Paimon private protobuf: {error}"),
        )
    });
    context.observe_compile_step()?;
    finish_decode(decoded, context)
}

fn scan_strict_message(
    mut input: &[u8],
    context: &mut ConnectorDecodeContext<'_>,
    schema: &'static StrictSchema,
    depth: usize,
) -> Result<(), ConnectorCodecError> {
    context.ledger().check_depth(depth)?;
    let mut seen = BTreeSet::new();
    while !input.is_empty() {
        context.ledger().charge_items(1)?;
        let key = read_varint(&mut input, context, schema.name)?;
        let field = u32::try_from(key >> 3).map_err(|_| malformed(schema.name))?;
        let wire = u8::try_from(key & 7).map_err(|_| malformed(schema.name))?;
        // One field key has been parsed; the static schema lookup is bounded.
        context.observe_compile_step()?;
        let Some((_, expected_wire)) = schema.fields.iter().find(|(number, _)| *number == field)
        else {
            return Err(ConnectorCodecError::new(
                ConnectorFieldPath::root(schema.name).field(format!("field_{field}")),
                ConnectorCodecErrorKind::UnknownField,
                "Paimon private payload contains an unknown nested field",
            ));
        };
        if wire != *expected_wire {
            return Err(invalid(
                schema.name,
                format!(
                    "Paimon private field {field} uses wire type {wire}, expected {expected_wire}"
                ),
            ));
        }
        if !schema.repeated.contains(&field) && !seen.insert(field) {
            return Err(ConnectorCodecError::new(
                ConnectorFieldPath::root(schema.name).field(format!("field_{field}")),
                ConnectorCodecErrorKind::DuplicateField,
                "Paimon private payload repeats a singular nested field",
            ));
        }
        if let Some((_, child)) = schema.children.iter().find(|(number, _)| *number == field) {
            if wire != 2 {
                return Err(malformed(schema.name));
            }
            let len = usize::try_from(read_varint(&mut input, context, schema.name)?)
                .map_err(|_| malformed(schema.name))?;
            let nested = take(&mut input, len, schema.name)?;
            scan_strict_message(nested, context, child, depth + 1)?;
        } else {
            skip_value(&mut input, wire, context, schema.name)?;
        }
    }
    Ok(())
}

fn decode_root<M: Message + Default>(
    payload: &[u8],
    context: &mut ConnectorDecodeContext<'_>,
    name: &'static str,
    singular: &[u32],
    repeated: &[u32],
) -> Result<M, ConnectorCodecError> {
    context.ledger().charge_raw(payload.len())?;
    scan_root(payload, context, name, singular, repeated)?;
    context.flush_compile_control()?;
    let decoded = M::decode(payload)
        .map_err(|error| invalid(name, format!("malformed Paimon private protobuf: {error}")));
    context.observe_compile_step()?;
    finish_decode(decoded, context)
}

fn scan_root(
    mut input: &[u8],
    context: &mut ConnectorDecodeContext<'_>,
    name: &'static str,
    singular: &[u32],
    repeated: &[u32],
) -> Result<(), ConnectorCodecError> {
    let mut seen = BTreeSet::new();
    while !input.is_empty() {
        context.ledger().charge_items(1)?;
        let key = read_varint(&mut input, context, name)?;
        let field = u32::try_from(key >> 3).map_err(|_| malformed(name))?;
        let wire = u8::try_from(key & 7).map_err(|_| malformed(name))?;
        context.observe_compile_step()?;
        if field == 0 || (!singular.contains(&field) && !repeated.contains(&field)) {
            return Err(ConnectorCodecError::new(
                ConnectorFieldPath::root(name).field(format!("field_{field}")),
                ConnectorCodecErrorKind::UnknownField,
                "Paimon private payload contains an unknown field",
            ));
        }
        if singular.contains(&field) && !seen.insert(field) {
            return Err(ConnectorCodecError::new(
                ConnectorFieldPath::root(name).field(format!("field_{field}")),
                ConnectorCodecErrorKind::DuplicateField,
                "Paimon private payload repeats a singular field",
            ));
        }
        skip_value(&mut input, wire, context, name)?;
    }
    Ok(())
}

fn skip_value(
    input: &mut &[u8],
    wire: u8,
    context: &mut ConnectorDecodeContext<'_>,
    name: &'static str,
) -> Result<(), ConnectorCodecError> {
    let result = match wire {
        0 => read_varint(input, context, name).map(|_| ()),
        1 => take(input, 8, name).map(|_| ()),
        2 => {
            let len =
                usize::try_from(read_varint(input, context, name)?).map_err(|_| malformed(name))?;
            context.ledger().charge_scalar(len)?;
            take(input, len, name).map(|_| ())
        }
        5 => take(input, 4, name).map(|_| ()),
        _ => Err(malformed(name)),
    };
    // Borrowed fixed/length-delimited skipping and wire dispatch are complete;
    // scalar varints additionally expose each consumed byte below.
    context.observe_compile_step()?;
    result
}
fn read_varint(
    input: &mut &[u8],
    context: &mut ConnectorDecodeContext<'_>,
    name: &'static str,
) -> Result<u64, ConnectorCodecError> {
    let mut value = 0u64;
    for shift in (0..70).step_by(7) {
        let Some((&byte, rest)) = input.split_first() else {
            return Err(malformed(name));
        };
        *input = rest;
        let overflow = shift == 63 && byte > 1;
        if !overflow {
            value |= u64::from(byte & 0x7f) << shift;
        }
        // Exactly one byte was consumed and its bounded arithmetic completed.
        context.observe_compile_step()?;
        if overflow {
            return Err(malformed(name));
        }
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(malformed(name))
}
fn take<'a>(
    input: &mut &'a [u8],
    len: usize,
    name: &'static str,
) -> Result<&'a [u8], ConnectorCodecError> {
    if input.len() < len {
        return Err(malformed(name));
    }
    let (value, rest) = input.split_at(len);
    *input = rest;
    Ok(value)
}
fn malformed(name: &'static str) -> ConnectorCodecError {
    invalid(name, "malformed Paimon private protobuf structure")
}
fn charge(
    context: &mut ConnectorDecodeContext<'_>,
    raw: usize,
    concrete: usize,
) -> Result<(), ConnectorCodecError> {
    context
        .ledger()
        .charge_retained(concrete.saturating_add(raw.saturating_mul(2)))
}
fn fixed_32(value: &[u8], path: &'static str) -> Result<[u8; 32], ConnectorCodecError> {
    value
        .try_into()
        .map_err(|_| invalid(path, "digest must contain exactly 32 bytes"))
}
fn missing(path: &'static str) -> ConnectorCodecError {
    ConnectorCodecError::new(
        ConnectorFieldPath::root(path),
        ConnectorCodecErrorKind::MissingField,
        "required Paimon field is missing",
    )
}
fn invalid(path: &'static str, detail: impl AsRef<str>) -> ConnectorCodecError {
    ConnectorCodecError::new(
        ConnectorFieldPath::root(path),
        ConnectorCodecErrorKind::InvalidValue,
        detail,
    )
}
fn domain_error(error: impl std::fmt::Display) -> ConnectorCodecError {
    invalid("paimon_payload", error.to_string())
}

// These copies expose the work owned by this codec. Allocator growth and the
// existing domain constructors remain opaque; this is not a memory grant.
fn finish_decode<T>(
    result: Result<T, ConnectorCodecError>,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<T, ConnectorCodecError> {
    // A latched original control cause wins. Otherwise observe ordinary failures
    // as well as successful values before returning to the caller.
    if result
        .as_ref()
        .is_err_and(|error| error.compile_control_error().is_some())
    {
        return result;
    }
    context.flush_compile_control()?;
    result
}

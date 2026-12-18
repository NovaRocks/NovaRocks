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

//! Pure Iceberg-private read codecs.
//!
//! Public connector/catalog/category and split scheduling facts are
//! validated by the common carrier before these functions run. This module
//! owns only Iceberg's frozen table, view, column and atomic split payloads.

use std::collections::{BTreeMap, BTreeSet};
use std::mem::size_of;
use std::sync::Arc;

use bytes::Bytes;
use novarocks_connector_api::connector::read_stack::{
    ConnectorSplit, ConnectorTableHandle, SchemaTableName, SplitWeight,
};
use novarocks_connector_api::connector::{
    ConnectorDecodeContext, ConnectorPrivateDecoder, ConnectorPrivateEncoder,
};
use novarocks_connector_types::{
    Bound, ConnectorValue, ConnectorValueType, Domain, Range, TupleDomain, ValueSet,
};
use novarocks_connector_types::{ConnectorCodecError, ConnectorCodecErrorKind, ConnectorFieldPath};
use prost::Message;

use crate::connector_types::IcebergReadView;
use crate::typed_read::{
    ColumnIdentity, ColumnIdentityCategory, HiveTransactionHandle, IcebergAddedRows,
    IcebergChangeSplit, IcebergChangeWindowHandle, IcebergChangeWindowHandleParams,
    IcebergColumnHandle, IcebergColumnHandleParams, IcebergDeleteFile, IcebergDeleteFileContent,
    IcebergDeleteFileParams, IcebergDeletedDataFileRows, IcebergFileFormat,
    IcebergInsertTableHandle, IcebergInsertTableHandleParams, IcebergMergeTableHandle,
    IcebergReadSplit, IcebergRuntimeRelation, IcebergSplit, IcebergSplitParams,
    IcebergSystemTableReference, IcebergSystemTableReferenceParams, IcebergSystemTableType,
    IcebergTableHandle, IcebergTableHandleParams, IcebergVisibilityDifferenceRows,
    ParquetFileDecryptionData, SystemManifestSplit, SystemRelationSplit, SystemTableScan,
    TableChangesChangeType, TableChangesFunctionHandle, TableChangesFunctionHandleParams,
    TableChangesReadIdentity, TableChangesSplit, TableChangesSplitParams, TrinoManifestContent,
    TrinoManifestFile, TrinoManifestFileParams,
};

use super::dto;
use crate::typed_read::runtime::IcebergReadExecution;
use crate::typed_read::split::{decode_read_domain_checked, encode_read_domain};

/// A field consumes at least one key byte and a packed member consumes at
/// least one value byte. Scalar slices never overlap. Bound the scanner's
/// arithmetic from this carrier, then charge the actual public DTO layouts
/// before Prost runs. Heap capacity and JSON expansion belong to the caller's
/// live memory context, independently of this structural ledger.
pub(crate) fn decode_limits(
    raw: usize,
) -> Result<novarocks_connector_types::ConnectorDecodeLimits, ConnectorCodecError> {
    let root = size_of::<dto::IcebergReadTablePayload>()
        .max(size_of::<dto::IcebergReadViewPayload>())
        .max(size_of::<dto::IcebergColumnHandle>())
        .max(size_of::<dto::IcebergReadSplitPayload>());
    let element = size_of::<dto::ColumnDomain>()
        .max(size_of::<dto::Range>())
        .max(size_of::<dto::ColumnIdentity>())
        .max(size_of::<dto::IcebergColumnHandle>())
        .max(size_of::<dto::IcebergDeleteFile>())
        .max(size_of::<(String, String)>())
        .max(size_of::<(i32, String)>())
        .max(size_of::<String>())
        .max(size_of::<i64>());
    let retained = raw
        .checked_mul(element)
        .and_then(|bytes| bytes.checked_add(raw))
        .and_then(|bytes| bytes.checked_add(root))
        .ok_or_else(|| {
            codec_error(
                "connector_payload",
                ConnectorCodecErrorKind::Capacity,
                "Iceberg read DTO layout exceeds the address space",
            )
        })?;
    // Empty protobuf still has to reach required-field validation.
    let bytes = raw.max(1);
    novarocks_connector_types::ConnectorDecodeLimits::try_new(
        bytes,
        retained,
        bytes,
        bytes,
        novarocks_connector_types::MAX_CONNECTOR_CODEC_FIELD_PATH_DEPTH,
    )
}

/// One stateless codec object shared by every catalog generation.
#[derive(Clone, Copy, Debug, Default)]
pub struct IcebergReadWireCodec;

impl IcebergReadWireCodec {
    pub(crate) fn encode_read_table(
        &self,
        value: &IcebergRuntimeRelation,
        execution: IcebergReadExecution,
    ) -> Result<Bytes, ConnectorCodecError> {
        let mut raw = encode_relation(value)?;
        raw.execution = Some(dto::IcebergReadExecution {
            max_read_rows: Some(execution.sizing.max_read_rows),
            max_read_bytes: Some(execution.sizing.max_read_bytes),
            parquet_use_column_index: execution.parquet_use_column_index,
        });
        decode_execution(&raw)?;
        Ok(Bytes::from(raw.encode_to_vec()))
    }

    pub(crate) fn decode_read_table(
        &self,
        payload: &[u8],
        context: &mut ConnectorDecodeContext<'_>,
    ) -> Result<(IcebergRuntimeRelation, IcebergReadExecution), ConnectorCodecError> {
        let result = (|| {
            let raw = decode_root::<dto::IcebergReadTablePayload>(
                payload,
                context,
                ConnectorFieldPath::root("iceberg_read_table"),
                Schema::ReadTable,
            )?;
            let execution = decode_execution(&raw)?;
            let relation = decode_relation(&raw, context)?;
            Ok((relation, execution))
        })();
        context.observe_compile_step()?;
        finish_decode(result, context)
    }
}

#[cfg(test)]
impl ConnectorPrivateEncoder<IcebergRuntimeRelation> for IcebergReadWireCodec {
    fn encode_private(&self, value: &IcebergRuntimeRelation) -> Result<Bytes, ConnectorCodecError> {
        self.encode_read_table(value, IcebergReadExecution::default())
    }
}

#[cfg(test)]
impl ConnectorPrivateDecoder<IcebergRuntimeRelation> for IcebergReadWireCodec {
    fn decode_private(
        &self,
        payload: &[u8],
        context: &mut ConnectorDecodeContext<'_>,
    ) -> Result<IcebergRuntimeRelation, ConnectorCodecError> {
        self.decode_read_table(payload, context)
            .map(|(relation, _)| relation)
    }
}

impl ConnectorPrivateEncoder<IcebergReadView> for IcebergReadWireCodec {
    fn encode_private(&self, value: &IcebergReadView) -> Result<Bytes, ConnectorCodecError> {
        let raw = dto::IcebergReadViewPayload {
            transaction: Some(encode_transaction(value.transaction())),
        };
        Ok(Bytes::from(raw.encode_to_vec()))
    }
}

impl ConnectorPrivateDecoder<IcebergReadView> for IcebergReadWireCodec {
    fn decode_private(
        &self,
        payload: &[u8],
        context: &mut ConnectorDecodeContext<'_>,
    ) -> Result<IcebergReadView, ConnectorCodecError> {
        let result = (|| {
            let raw = decode_root::<dto::IcebergReadViewPayload>(
                payload,
                context,
                ConnectorFieldPath::root("iceberg_read_view"),
                Schema::ReadView,
            )?;
            let transaction = raw.transaction.as_ref().ok_or_else(|| {
                codec_error(
                    "iceberg_read_view.transaction",
                    ConnectorCodecErrorKind::MissingField,
                    "Iceberg read view requires a transaction marker",
                )
            })?;
            let value = IcebergReadView::new(decode_transaction(transaction, context)?);
            Ok(value)
        })();
        context.observe_compile_step()?;
        finish_decode(result, context)
    }
}

impl ConnectorPrivateEncoder<IcebergColumnHandle> for IcebergReadWireCodec {
    fn encode_private(&self, value: &IcebergColumnHandle) -> Result<Bytes, ConnectorCodecError> {
        Ok(Bytes::from(encode_column(value).encode_to_vec()))
    }
}

impl ConnectorPrivateDecoder<IcebergColumnHandle> for IcebergReadWireCodec {
    fn decode_private(
        &self,
        payload: &[u8],
        context: &mut ConnectorDecodeContext<'_>,
    ) -> Result<IcebergColumnHandle, ConnectorCodecError> {
        let result = (|| {
            let raw = decode_root::<dto::IcebergColumnHandle>(
                payload,
                context,
                ConnectorFieldPath::root("iceberg_read_column"),
                Schema::Column,
            )?;
            let value = decode_column(&raw, context)?;
            Ok(value)
        })();
        context.observe_compile_step()?;
        finish_decode(result, context)
    }
}

impl ConnectorPrivateEncoder<IcebergReadSplit> for IcebergReadWireCodec {
    fn encode_private(&self, value: &IcebergReadSplit) -> Result<Bytes, ConnectorCodecError> {
        Ok(Bytes::from(encode_split(value)?.encode_to_vec()))
    }
}

impl IcebergReadWireCodec {
    /// Decode one Iceberg split only after the common carrier has validated its
    /// scheduling facts. The facts are inputs, never duplicated private wire.
    pub fn decode_split_private(
        &self,
        payload: &[u8],
        facts: &novarocks_connector_api::connector::read_stack::ConnectorReadSplitFacts,
        context: &mut ConnectorDecodeContext<'_>,
    ) -> Result<IcebergReadSplit, ConnectorCodecError> {
        let result = (|| {
            let raw = decode_root::<dto::IcebergReadSplitPayload>(
                payload,
                context,
                ConnectorFieldPath::root("iceberg_read_split"),
                Schema::ReadSplit,
            )?;
            validate_common_split_facts(facts)?;
            let split = decode_split(&raw, facts, context)?;
            validate_materialized_split_facts(&split, facts)?;
            Ok(split)
        })();
        context.observe_compile_step()?;
        finish_decode(result, context)
    }
}

fn decode_root<M: Message + Default>(
    payload: &[u8],
    context: &mut ConnectorDecodeContext<'_>,
    path: ConnectorFieldPath,
    schema: Schema,
) -> Result<M, ConnectorCodecError> {
    context.ledger().charge_raw(payload.len())?;
    context.ledger().charge_retained(size_of::<M>())?;
    scan_message(payload, context, path.clone(), schema, 0)?;
    context.flush_compile_control()?;
    let decoded = M::decode(payload).map_err(|error| {
        ConnectorCodecError::new(
            path,
            ConnectorCodecErrorKind::InvalidValue,
            format!("malformed Iceberg private protobuf: {error}"),
        )
    });
    context.observe_compile_step()?;
    finish_decode(decoded, context)
}

#[derive(Clone, Copy, Debug)]
enum Schema {
    ValueType,
    Decimal,
    Value,
    Bound,
    Range,
    ValueSet,
    Domain,
    ColumnDomain,
    TupleDomain,
    Name,
    Identity,
    Column,
    Transaction,
    ReadView,
    Pinned,
    ReadDomain,
    Table,
    TableFunction,
    TableChangesReadIdentity,
    ChangeWindowHandle,
    SystemTable,
    SystemTableScan,
    Insert,
    Merge,
    ReadTable,
    ReadExecution,
    Decryption,
    Delete,
    DataSplit,
    TableChangesSplit,
    AddedRows,
    VisibilityDifference,
    DeletedDataFileRows,
    ChangeSplit,
    Manifest,
    ManifestSplit,
    RelationSplit,
    ReadSplit,
}

#[derive(Clone, Copy)]
enum WireValue {
    Varint,
    Fixed32,
    Fixed64,
    Scalar,
    Message(Schema),
    PackedVarint,
    MapI32String,
    MapStringString,
}

#[derive(Clone, Copy)]
struct FieldRule {
    value: WireValue,
    element_bytes: Option<usize>,
    oneof: bool,
}

const fn singular(value: WireValue) -> FieldRule {
    FieldRule {
        value,
        element_bytes: None,
        oneof: false,
    }
}
const fn repeated<T>(value: WireValue) -> FieldRule {
    FieldRule {
        value,
        element_bytes: Some(size_of::<T>()),
        oneof: false,
    }
}
const fn oneof(value: WireValue) -> FieldRule {
    FieldRule {
        value,
        element_bytes: None,
        oneof: true,
    }
}

fn field_rule(schema: Schema, field: u32) -> Option<FieldRule> {
    use Schema::*;
    use WireValue::*;
    let rule = match schema {
        ValueType => match field {
            1 => singular(Varint),
            2..=4 => singular(Varint),
            _ => return None,
        },
        Decimal => match field {
            1 => singular(Scalar),
            2 | 3 => singular(Varint),
            _ => return None,
        },
        Value => match field {
            1..=3 | 7..=12 | 17..=19 => oneof(Varint),
            4 => oneof(Fixed32),
            5 => oneof(Fixed64),
            6 => oneof(Message(Decimal)),
            13..=16 => oneof(Scalar),
            _ => return None,
        },
        Bound => match field {
            1 => singular(Varint),
            2 => singular(Message(Value)),
            _ => return None,
        },
        Range => match field {
            1 | 2 => singular(Message(Bound)),
            _ => return None,
        },
        ValueSet => match field {
            1 => singular(Message(ValueType)),
            2 => repeated::<dto::Range>(Message(Range)),
            _ => return None,
        },
        Domain => match field {
            1 => singular(Message(ValueSet)),
            2 => singular(Varint),
            _ => return None,
        },
        ColumnDomain => match field {
            1 => singular(Message(Column)),
            2 => singular(Message(Domain)),
            _ => return None,
        },
        TupleDomain => match field {
            1 => singular(Varint),
            2 => repeated::<dto::ColumnDomain>(Message(ColumnDomain)),
            _ => return None,
        },
        Name => match field {
            1 | 2 => singular(Scalar),
            _ => return None,
        },
        Identity => match field {
            1 | 3 => singular(Varint),
            2 => singular(Scalar),
            4 => repeated::<dto::ColumnIdentity>(Message(Identity)),
            _ => return None,
        },
        Column => match field {
            1 => singular(Message(Identity)),
            2 | 4 | 6 => singular(Scalar),
            3 => repeated::<i32>(PackedVarint),
            5 | 8 => singular(Varint),
            7 => singular(Scalar),
            _ => return None,
        },
        Transaction => match field {
            1 => singular(Varint),
            2 => singular(Scalar),
            _ => return None,
        },
        ReadView => match field {
            1 => singular(Message(Transaction)),
            _ => return None,
        },
        Pinned => match field {
            1 => repeated::<String>(Scalar),
            2 => singular(Varint),
            _ => return None,
        },
        ReadDomain => match field {
            1..=3 | 5 => singular(Scalar),
            4 => singular(Varint),
            6 | 7 => repeated::<(i32, String)>(MapI32String),
            _ => return None,
        },
        Table => match field {
            1 => singular(Message(Name)),
            2 | 4 | 6 | 9 => singular(Varint),
            3 | 11 | 12 | 19 | 20 => singular(Scalar),
            5 | 16 | 18 => repeated::<(i32, String)>(MapI32String),
            7 | 8 => singular(Message(TupleDomain)),
            10 => repeated::<dto::IcebergColumnHandle>(Message(Column)),
            13 => repeated::<(String, String)>(MapStringString),
            14 => singular(Message(Pinned)),
            15 => singular(Message(ReadDomain)),
            _ => return None,
        },
        TableFunction => match field {
            1 => singular(Message(Name)),
            2 | 4 => singular(Scalar),
            7 => singular(Message(TableChangesReadIdentity)),
            8 | 9 => repeated::<(i32, String)>(MapI32String),
            _ => return None,
        },
        TableChangesReadIdentity => match field {
            1 | 2 => singular(Scalar),
            3 | 4 => singular(Varint),
            _ => return None,
        },
        ChangeWindowHandle => match field {
            8 | 9 => singular(Message(ReadDomain)),
            1 => singular(Message(Name)),
            2 | 4 | 11 => singular(Scalar),
            3 => repeated::<dto::IcebergColumnHandle>(Message(Column)),
            5 | 6 => singular(Varint),
            7 | 10 => repeated::<(i32, String)>(MapI32String),
            _ => return None,
        },
        SystemTable => match field {
            1 => singular(Message(Name)),
            2 | 5 => singular(Varint),
            3 | 4 => singular(Scalar),
            _ => return None,
        },
        SystemTableScan => match field {
            1 => singular(Message(SystemTable)),
            2 | 6 => singular(Varint),
            3 => singular(Scalar),
            4 => repeated::<(i32, String)>(MapI32String),
            5 => repeated::<i32>(PackedVarint),
            _ => return None,
        },
        Insert => match field {
            1 => singular(Message(Name)),
            2 | 3 => singular(Scalar),
            4 | 5 => singular(Varint),
            _ => return None,
        },
        Merge => match field {
            1 => singular(Message(Table)),
            2 => singular(Message(Insert)),
            _ => return None,
        },
        ReadTable => match field {
            1 => singular(Message(ReadExecution)),
            10 => oneof(Message(Table)),
            11 => oneof(Message(TableFunction)),
            12 => oneof(Message(ChangeWindowHandle)),
            13 => oneof(Message(SystemTableScan)),
            15 => oneof(Message(Merge)),
            _ => return None,
        },
        ReadExecution => match field {
            1 | 2 | 5 => singular(Varint),
            _ => return None,
        },
        Decryption => match field {
            1 | 2 => singular(Scalar),
            _ => return None,
        },
        Delete => match field {
            1 | 3 | 4 | 5 | 7..=11 | 14 => singular(Varint),
            2 | 13 | 15 => singular(Scalar),
            6 => repeated::<i32>(PackedVarint),
            12 => singular(Message(Decryption)),
            _ => return None,
        },
        DataSplit => match field {
            14 => singular(Message(ReadDomain)),
            1 | 8 => singular(Scalar),
            2..=7 | 11 | 12 => singular(Varint),
            9 => repeated::<dto::IcebergDeleteFile>(Message(Delete)),
            10 => singular(Message(TupleDomain)),
            13 => singular(Message(Decryption)),
            _ => return None,
        },
        TableChangesSplit => match field {
            1..=4 | 6..=11 => singular(Varint),
            5 | 12 | 15 | 16 => singular(Scalar),
            13 => singular(Message(Decryption)),
            14 => singular(Message(TableChangesReadIdentity)),
            _ => return None,
        },
        AddedRows => match field {
            1 => singular(Message(DataSplit)),
            2 => repeated::<i64>(PackedVarint),
            _ => return None,
        },
        VisibilityDifference => match field {
            1 => singular(Message(DataSplit)),
            2 | 3 => repeated::<dto::IcebergDeleteFile>(Message(Delete)),
            _ => return None,
        },
        DeletedDataFileRows => match field {
            1 => singular(Message(DataSplit)),
            _ => return None,
        },
        ChangeSplit => match field {
            10 => oneof(Message(AddedRows)),
            14 => oneof(Message(VisibilityDifference)),
            13 => oneof(Message(DeletedDataFileRows)),
            _ => return None,
        },
        Manifest => match field {
            1 | 15 => singular(Scalar),
            2..=14 => singular(Varint),
            _ => return None,
        },
        ManifestSplit => match field {
            1 => singular(Message(Manifest)),
            9 => singular(Message(SystemTable)),
            _ => return None,
        },
        RelationSplit => match field {
            1 => singular(Message(SystemTable)),
            _ => return None,
        },
        ReadSplit => match field {
            10 => oneof(Message(DataSplit)),
            11 => oneof(Message(TableChangesSplit)),
            12 => oneof(Message(ChangeSplit)),
            13 => oneof(Message(ManifestSplit)),
            15 => oneof(Message(RelationSplit)),
            _ => return None,
        },
    };
    Some(rule)
}

fn scan_message(
    mut input: &[u8],
    context: &mut ConnectorDecodeContext<'_>,
    path: ConnectorFieldPath,
    schema: Schema,
    depth: usize,
) -> Result<(), ConnectorCodecError> {
    context.ledger().check_depth(depth)?;
    let mut seen = BTreeSet::new();
    let mut seen_oneof = false;
    let mut map_keys: BTreeMap<u32, BTreeSet<Vec<u8>>> = BTreeMap::new();
    while !input.is_empty() {
        context.ledger().charge_items(1)?;
        let key = read_varint(&mut input, context, &path)?;
        let field = u32::try_from(key >> 3).map_err(|_| malformed(&path))?;
        let wire = u8::try_from(key & 7).map_err(|_| malformed(&path))?;
        context.observe_compile_step()?;
        let field_path = path.field(format!("field_{field}"));
        let rule = field_rule(schema, field).ok_or_else(|| {
            ConnectorCodecError::new(
                field_path.clone(),
                ConnectorCodecErrorKind::UnknownField,
                "Iceberg private payload contains an unknown field",
            )
        })?;
        let expected = match rule.value {
            WireValue::Varint => 0,
            WireValue::Fixed64 => 1,
            WireValue::Scalar
            | WireValue::Message(_)
            | WireValue::PackedVarint
            | WireValue::MapI32String
            | WireValue::MapStringString => 2,
            WireValue::Fixed32 => 5,
        };
        if wire != expected {
            return Err(ConnectorCodecError::new(
                field_path,
                ConnectorCodecErrorKind::InvalidValue,
                format!("Iceberg private field uses wire type {wire}, expected {expected}"),
            ));
        }
        if (rule.element_bytes.is_none() && !seen.insert(field))
            || (rule.oneof && std::mem::replace(&mut seen_oneof, true))
        {
            return Err(ConnectorCodecError::new(
                path.field(format!("field_{field}")),
                ConnectorCodecErrorKind::DuplicateField,
                "Iceberg private payload repeats a singular or oneof field",
            ));
        }

        if let Some(bytes) = rule.element_bytes
            && !matches!(rule.value, WireValue::PackedVarint)
        {
            context.ledger().charge_retained(bytes)?;
        }
        match rule.value {
            WireValue::Varint => {
                read_varint(&mut input, context, &path)?;
            }
            WireValue::Fixed64 => {
                take(&mut input, 8, &path)?;
            }
            WireValue::Fixed32 => {
                take(&mut input, 4, &path)?;
            }
            WireValue::Scalar => {
                let len = usize::try_from(read_varint(&mut input, context, &path)?)
                    .map_err(|_| malformed(&path))?;
                context.ledger().charge_scalar(len)?;
                context.ledger().charge_retained(len)?;
                take(&mut input, len, &path)?;
            }
            WireValue::PackedVarint => {
                let len = usize::try_from(read_varint(&mut input, context, &path)?)
                    .map_err(|_| malformed(&path))?;
                let mut packed = take(&mut input, len, &path)?;
                let element = rule.element_bytes.expect("packed fields are repeated");
                while !packed.is_empty() {
                    context.ledger().charge_retained(element)?;
                    context.ledger().charge_items(1)?;
                    read_varint(&mut packed, context, &path)?;
                    context.observe_compile_step()?;
                }
            }
            WireValue::Message(child) => {
                let len = usize::try_from(read_varint(&mut input, context, &path)?)
                    .map_err(|_| malformed(&path))?;
                let nested = take(&mut input, len, &path)?;
                // Only Identity recurs. Count its nodes below the Column
                // owner, independently of the finite table or split envelope.
                let child_position = match (schema, child) {
                    (Schema::Column, Schema::Identity) => 2,
                    _ => depth + 1,
                };
                scan_message(
                    nested,
                    context,
                    path.field(format!("field_{field}")),
                    child,
                    child_position,
                )?;
            }
            WireValue::MapI32String | WireValue::MapStringString => {
                let len = usize::try_from(read_varint(&mut input, context, &path)?)
                    .map_err(|_| malformed(&path))?;
                let entry = take(&mut input, len, &path)?;
                let key = scan_map_entry(
                    entry,
                    context,
                    &path,
                    matches!(rule.value, WireValue::MapStringString),
                    depth + 1,
                )?;
                context.flush_compile_control()?;
                let duplicate = !map_keys.entry(field).or_default().insert(key);
                context.observe_compile_step()?;
                if duplicate {
                    return Err(ConnectorCodecError::new(
                        path.field(format!("field_{field}")),
                        ConnectorCodecErrorKind::DuplicateField,
                        "Iceberg private map repeats a key",
                    ));
                }
            }
        }
    }
    Ok(())
}

fn scan_map_entry(
    mut input: &[u8],
    context: &mut ConnectorDecodeContext<'_>,
    path: &ConnectorFieldPath,
    string_key: bool,
    depth: usize,
) -> Result<Vec<u8>, ConnectorCodecError> {
    context.ledger().check_depth(depth)?;
    let mut key_value = None;
    let mut value_seen = false;
    while !input.is_empty() {
        context.ledger().charge_items(1)?;
        let raw_key = read_varint(&mut input, context, path)?;
        let field = u32::try_from(raw_key >> 3).map_err(|_| malformed(path))?;
        let wire = u8::try_from(raw_key & 7).map_err(|_| malformed(path))?;
        context.observe_compile_step()?;
        match field {
            1 if key_value.is_none()
                && ((!string_key && wire == 0) || (string_key && wire == 2)) =>
            {
                if string_key {
                    let len = usize::try_from(read_varint(&mut input, context, path)?)
                        .map_err(|_| malformed(path))?;
                    context.ledger().charge_scalar(len)?;
                    context.ledger().charge_retained(len)?;
                    key_value = Some(copy_slice(take(&mut input, len, path)?, context)?);
                } else {
                    key_value = Some(
                        read_varint(&mut input, context, path)?
                            .to_le_bytes()
                            .to_vec(),
                    );
                }
            }
            2 if !value_seen && wire == 2 => {
                value_seen = true;
                let len = usize::try_from(read_varint(&mut input, context, path)?)
                    .map_err(|_| malformed(path))?;
                context.ledger().charge_scalar(len)?;
                context.ledger().charge_retained(len)?;
                take(&mut input, len, path)?;
            }
            1 | 2 => {
                return Err(ConnectorCodecError::new(
                    path.clone(),
                    ConnectorCodecErrorKind::DuplicateField,
                    "Iceberg private map entry repeats a field or uses the wrong wire type",
                ));
            }
            _ => {
                return Err(ConnectorCodecError::new(
                    path.clone(),
                    ConnectorCodecErrorKind::UnknownField,
                    "Iceberg private map entry contains an unknown field",
                ));
            }
        }
    }
    if !value_seen {
        return Err(ConnectorCodecError::new(
            path.clone(),
            ConnectorCodecErrorKind::MissingField,
            "Iceberg private map entry requires a value",
        ));
    }
    Ok(key_value.unwrap_or_else(|| {
        if string_key {
            Vec::new()
        } else {
            0_u64.to_le_bytes().to_vec()
        }
    }))
}

fn read_varint(
    input: &mut &[u8],
    context: &mut ConnectorDecodeContext<'_>,
    path: &ConnectorFieldPath,
) -> Result<u64, ConnectorCodecError> {
    let mut value = 0_u64;
    for shift in (0..70).step_by(7) {
        let Some((&byte, rest)) = input.split_first() else {
            return Err(malformed(path));
        };
        *input = rest;
        let overflow = shift == 63 && byte > 1;
        if !overflow {
            value |= u64::from(byte & 0x7f) << shift;
        }
        context.observe_compile_step()?;
        if overflow {
            return Err(malformed(path));
        }
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(malformed(path))
}

fn take<'a>(
    input: &mut &'a [u8],
    length: usize,
    path: &ConnectorFieldPath,
) -> Result<&'a [u8], ConnectorCodecError> {
    if input.len() < length {
        return Err(malformed(path));
    }
    let (value, rest) = input.split_at(length);
    *input = rest;
    Ok(value)
}

fn malformed(path: &ConnectorFieldPath) -> ConnectorCodecError {
    ConnectorCodecError::new(
        path.clone(),
        ConnectorCodecErrorKind::InvalidValue,
        "malformed Iceberg private protobuf structure",
    )
}

fn codec_error(
    path: &'static str,
    kind: ConnectorCodecErrorKind,
    detail: impl AsRef<str>,
) -> ConnectorCodecError {
    ConnectorCodecError::new(ConnectorFieldPath::root(path), kind, detail)
}

fn domain_error(path: &'static str, error: impl std::fmt::Display) -> ConnectorCodecError {
    codec_error(
        path,
        ConnectorCodecErrorKind::InvalidValue,
        error.to_string(),
    )
}

fn encode_value_type(value_type: ConnectorValueType) -> dto::ValueType {
    if let ConnectorValueType::Temporal(declaration) = value_type {
        return dto::ValueType {
            kind: dto::ValueTypeKind::Temporal as i32,
            temporal: Some(novarocks_rpc_codec::temporal_type::encode(declaration)),
            ..Default::default()
        };
    }
    let (kind, decimal_precision, decimal_scale, fixed_length) = match value_type {
        ConnectorValueType::Boolean => (dto::ValueTypeKind::Boolean, None, None, None),
        ConnectorValueType::TinyInt => (dto::ValueTypeKind::TinyInt, None, None, None),
        ConnectorValueType::SmallInt => (dto::ValueTypeKind::SmallInt, None, None, None),
        ConnectorValueType::Integer => (dto::ValueTypeKind::Integer, None, None, None),
        ConnectorValueType::BigInt => (dto::ValueTypeKind::BigInt, None, None, None),
        ConnectorValueType::Real => (dto::ValueTypeKind::Real, None, None, None),
        ConnectorValueType::Double => (dto::ValueTypeKind::Double, None, None, None),
        ConnectorValueType::Decimal { precision, scale } => (
            dto::ValueTypeKind::Decimal,
            Some(u32::from(precision)),
            Some(i32::from(scale)),
            None,
        ),
        ConnectorValueType::Date => (dto::ValueTypeKind::Date, None, None, None),
        ConnectorValueType::TimeMicros => (dto::ValueTypeKind::TimeMicros, None, None, None),
        ConnectorValueType::TimestampMicros => {
            (dto::ValueTypeKind::TimestampMicros, None, None, None)
        }
        ConnectorValueType::TimestampMillis => {
            (dto::ValueTypeKind::TimestampMillis, None, None, None)
        }
        ConnectorValueType::TimestampTzMicros => {
            (dto::ValueTypeKind::TimestampTzMicros, None, None, None)
        }
        ConnectorValueType::TimestampNanos => {
            (dto::ValueTypeKind::TimestampNanos, None, None, None)
        }
        ConnectorValueType::TimestampTzNanos => {
            (dto::ValueTypeKind::TimestampTzNanos, None, None, None)
        }
        ConnectorValueType::Varchar => (dto::ValueTypeKind::Varchar, None, None, None),
        ConnectorValueType::Varbinary => (dto::ValueTypeKind::Varbinary, None, None, None),
        ConnectorValueType::Uuid => (dto::ValueTypeKind::Uuid, None, None, None),
        ConnectorValueType::Fixed { length } => {
            (dto::ValueTypeKind::Fixed, None, None, Some(length))
        }
        ConnectorValueType::Temporal(_) => unreachable!("handled above"),
        ConnectorValueType::NonComparable => (dto::ValueTypeKind::NonComparable, None, None, None),
    };
    dto::ValueType {
        kind: kind as i32,
        decimal_precision,
        decimal_scale,
        fixed_length,
        temporal: None,
    }
}

fn decode_value_type(
    raw: &dto::ValueType,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<ConnectorValueType, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        let kind = dto::ValueTypeKind::try_from(raw.kind).map_err(|_| {
            codec_error(
                "value_type.kind",
                ConnectorCodecErrorKind::InvalidEnum,
                "unknown Iceberg predicate value type",
            )
        })?;
        if kind != dto::ValueTypeKind::Temporal && raw.temporal.is_some() {
            return Err(codec_error(
                "value_type.temporal",
                ConnectorCodecErrorKind::InconsistentFields,
                "unexpected Iceberg temporal declaration",
            ));
        }
        let value_type = match kind {
            dto::ValueTypeKind::Unspecified => {
                return Err(codec_error(
                    "value_type.kind",
                    ConnectorCodecErrorKind::InvalidEnum,
                    "Iceberg predicate value type must be specified",
                ));
            }
            dto::ValueTypeKind::Decimal => {
                let precision = raw.decimal_precision.ok_or_else(|| {
                    codec_error(
                        "value_type.decimal_precision",
                        ConnectorCodecErrorKind::MissingField,
                        "decimal precision is required",
                    )
                })?;
                let scale = raw.decimal_scale.ok_or_else(|| {
                    codec_error(
                        "value_type.decimal_scale",
                        ConnectorCodecErrorKind::MissingField,
                        "decimal scale is required",
                    )
                })?;
                if precision == 0 || precision > 38 || scale < 0 || scale > precision as i32 {
                    return Err(codec_error(
                        "value_type",
                        ConnectorCodecErrorKind::InvalidValue,
                        "decimal precision or scale is out of range",
                    ));
                }
                if raw.fixed_length.is_some() {
                    return Err(codec_error(
                        "value_type.fixed_length",
                        ConnectorCodecErrorKind::InconsistentFields,
                        "decimal type must not carry fixed length",
                    ));
                }
                ConnectorValueType::Decimal {
                    precision: precision as u8,
                    scale: scale as i8,
                }
            }
            dto::ValueTypeKind::Fixed => {
                let length = raw.fixed_length.ok_or_else(|| {
                    codec_error(
                        "value_type.fixed_length",
                        ConnectorCodecErrorKind::MissingField,
                        "fixed type length is required",
                    )
                })?;
                if length == 0 || length > 64 * 1024 {
                    return Err(codec_error(
                        "value_type.fixed_length",
                        ConnectorCodecErrorKind::InvalidValue,
                        "fixed type length is out of range",
                    ));
                }
                if raw.decimal_precision.is_some() || raw.decimal_scale.is_some() {
                    return Err(codec_error(
                        "value_type.decimal_precision",
                        ConnectorCodecErrorKind::InconsistentFields,
                        "fixed type must not carry decimal parameters",
                    ));
                }
                ConnectorValueType::Fixed { length }
            }
            dto::ValueTypeKind::Temporal => {
                if raw.decimal_precision.is_some()
                    || raw.decimal_scale.is_some()
                    || raw.fixed_length.is_some()
                {
                    return Err(codec_error(
                        "value_type.temporal",
                        ConnectorCodecErrorKind::InconsistentFields,
                        "Iceberg temporal type carries unrelated parameters",
                    ));
                }
                let temporal = raw.temporal.as_ref().ok_or_else(|| {
                    codec_error(
                        "value_type.temporal",
                        ConnectorCodecErrorKind::MissingField,
                        "missing Iceberg temporal declaration",
                    )
                })?;
                ConnectorValueType::Temporal(
                    novarocks_rpc_codec::temporal_type::decode(temporal)
                        .map_err(|error| domain_error("value_type.temporal", error))?,
                )
            }
            simple => {
                if raw.decimal_precision.is_some()
                    || raw.decimal_scale.is_some()
                    || raw.fixed_length.is_some()
                {
                    return Err(codec_error(
                        "value_type",
                        ConnectorCodecErrorKind::InconsistentFields,
                        "simple value type carries unrelated parameters",
                    ));
                }
                match simple {
                    dto::ValueTypeKind::Boolean => ConnectorValueType::Boolean,
                    dto::ValueTypeKind::TinyInt => ConnectorValueType::TinyInt,
                    dto::ValueTypeKind::SmallInt => ConnectorValueType::SmallInt,
                    dto::ValueTypeKind::Integer => ConnectorValueType::Integer,
                    dto::ValueTypeKind::BigInt => ConnectorValueType::BigInt,
                    dto::ValueTypeKind::Real => ConnectorValueType::Real,
                    dto::ValueTypeKind::Double => ConnectorValueType::Double,
                    dto::ValueTypeKind::Date => ConnectorValueType::Date,
                    dto::ValueTypeKind::TimeMicros => ConnectorValueType::TimeMicros,
                    dto::ValueTypeKind::TimestampMicros => ConnectorValueType::TimestampMicros,
                    dto::ValueTypeKind::TimestampMillis => ConnectorValueType::TimestampMillis,
                    dto::ValueTypeKind::TimestampTzMicros => ConnectorValueType::TimestampTzMicros,
                    dto::ValueTypeKind::TimestampNanos => ConnectorValueType::TimestampNanos,
                    dto::ValueTypeKind::TimestampTzNanos => ConnectorValueType::TimestampTzNanos,
                    dto::ValueTypeKind::Varchar => ConnectorValueType::Varchar,
                    dto::ValueTypeKind::Varbinary => ConnectorValueType::Varbinary,
                    dto::ValueTypeKind::Uuid => ConnectorValueType::Uuid,
                    dto::ValueTypeKind::NonComparable => ConnectorValueType::NonComparable,
                    dto::ValueTypeKind::Unspecified
                    | dto::ValueTypeKind::Decimal
                    | dto::ValueTypeKind::Fixed
                    | dto::ValueTypeKind::Temporal => unreachable!("handled above"),
                }
            }
        };
        Ok(value_type)
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_value(value: &ConnectorValue) -> dto::Value {
    let value = match value {
        ConnectorValue::Boolean(value) => dto::value::Value::Boolean(*value),
        ConnectorValue::TinyInt(value) => dto::value::Value::TinyInt(i32::from(*value)),
        ConnectorValue::SmallInt(value) => dto::value::Value::SmallInt(i32::from(*value)),
        ConnectorValue::Integer(value) => dto::value::Value::Integer(*value),
        ConnectorValue::BigInt(value) => dto::value::Value::BigInt(*value),
        ConnectorValue::Real(value) => dto::value::Value::Real(*value),
        ConnectorValue::Double(value) => dto::value::Value::DoubleValue(*value),
        ConnectorValue::Decimal {
            unscaled,
            precision,
            scale,
        } => dto::value::Value::Decimal(dto::DecimalValue {
            unscaled: unscaled.to_be_bytes().to_vec(),
            precision: u32::from(*precision),
            scale: i32::from(*scale),
        }),
        ConnectorValue::Date(value) => dto::value::Value::Date(*value),
        ConnectorValue::TimeMicros(value) => dto::value::Value::TimeMicros(*value),
        ConnectorValue::TimestampMicros(value) => dto::value::Value::TimestampMicros(*value),
        ConnectorValue::TimestampMillis(value) => dto::value::Value::TimestampMillis(*value),
        ConnectorValue::TimestampTzMicros(value) => dto::value::Value::TimestampTzMicros(*value),
        ConnectorValue::TimestampNanos(value) => dto::value::Value::TimestampNanos(*value),
        ConnectorValue::TimestampTzNanos(value) => dto::value::Value::TimestampTzNanos(*value),
        ConnectorValue::Temporal { data_type, value } => dto::value::Value::Temporal(
            novarocks_rpc_codec::connector_read::encode_temporal_value(*data_type, *value),
        ),
        ConnectorValue::Varchar(value) => dto::value::Value::Varchar(value.to_string()),
        ConnectorValue::Varbinary(value) => dto::value::Value::Varbinary(value.to_vec()),
        ConnectorValue::Uuid(value) => dto::value::Value::Uuid(value.to_vec()),
        ConnectorValue::Fixed(value) => dto::value::Value::Fixed(value.to_vec()),
    };
    dto::Value { value: Some(value) }
}

fn decode_value(
    raw: &dto::Value,
    expected: ConnectorValueType,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<ConnectorValue, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        let raw = raw.value.as_ref().ok_or_else(|| {
            codec_error(
                "value",
                ConnectorCodecErrorKind::MissingField,
                "predicate value is required",
            )
        })?;
        let value = match raw {
            dto::value::Value::Boolean(value) => ConnectorValue::Boolean(*value),
            dto::value::Value::TinyInt(value) => {
                ConnectorValue::TinyInt(i8::try_from(*value).map_err(|_| {
                    codec_error(
                        "value.tiny_int",
                        ConnectorCodecErrorKind::InvalidValue,
                        "tiny integer is out of range",
                    )
                })?)
            }
            dto::value::Value::SmallInt(value) => {
                ConnectorValue::SmallInt(i16::try_from(*value).map_err(|_| {
                    codec_error(
                        "value.small_int",
                        ConnectorCodecErrorKind::InvalidValue,
                        "small integer is out of range",
                    )
                })?)
            }
            dto::value::Value::Integer(value) => ConnectorValue::Integer(*value),
            dto::value::Value::BigInt(value) => ConnectorValue::BigInt(*value),
            dto::value::Value::Real(value) => ConnectorValue::Real(*value),
            dto::value::Value::DoubleValue(value) => ConnectorValue::Double(*value),
            dto::value::Value::Decimal(value) => {
                if value.unscaled.len() != 16 {
                    return Err(codec_error(
                        "value.decimal.unscaled",
                        ConnectorCodecErrorKind::InvalidValue,
                        "decimal unscaled value must contain 16 bytes",
                    ));
                }
                let mut unscaled = [0_u8; 16];
                unscaled.copy_from_slice(&value.unscaled);
                ConnectorValue::try_decimal(
                    i128::from_be_bytes(unscaled),
                    u8::try_from(value.precision).map_err(|_| {
                        codec_error(
                            "value.decimal.precision",
                            ConnectorCodecErrorKind::InvalidValue,
                            "decimal precision is out of range",
                        )
                    })?,
                    i8::try_from(value.scale).map_err(|_| {
                        codec_error(
                            "value.decimal.scale",
                            ConnectorCodecErrorKind::InvalidValue,
                            "decimal scale is out of range",
                        )
                    })?,
                )
                .map_err(|error| domain_error("value.decimal", error))?
            }
            dto::value::Value::Date(value) => ConnectorValue::Date(*value),
            dto::value::Value::TimeMicros(value) => ConnectorValue::TimeMicros(*value),
            dto::value::Value::TimestampMicros(value) => ConnectorValue::TimestampMicros(*value),
            dto::value::Value::TimestampMillis(value) => ConnectorValue::TimestampMillis(*value),
            dto::value::Value::TimestampTzMicros(value) => {
                ConnectorValue::TimestampTzMicros(*value)
            }
            dto::value::Value::TimestampNanos(value) => ConnectorValue::TimestampNanos(*value),
            dto::value::Value::TimestampTzNanos(value) => ConnectorValue::TimestampTzNanos(*value),
            dto::value::Value::Temporal(value) => {
                let (data_type, value) =
                    novarocks_rpc_codec::connector_read::decode_temporal_value(value)
                        .map_err(|error| domain_error("value.temporal", error))?;
                ConnectorValue::Temporal { data_type, value }
            }
            dto::value::Value::Varchar(value) => {
                ConnectorValue::Varchar(Arc::from(copy_string(value, context)?))
            }
            dto::value::Value::Varbinary(value) => {
                ConnectorValue::Varbinary(Arc::from(copy_slice(value, context)?))
            }
            dto::value::Value::Uuid(value) => {
                if value.len() != 16 {
                    return Err(codec_error(
                        "value.uuid",
                        ConnectorCodecErrorKind::InvalidValue,
                        "UUID value must contain 16 bytes",
                    ));
                }
                let mut uuid = [0_u8; 16];
                uuid.copy_from_slice(value);
                ConnectorValue::Uuid(uuid)
            }
            dto::value::Value::Fixed(value) => {
                ConnectorValue::Fixed(Arc::from(copy_slice(value, context)?))
            }
        };
        if value.value_type() != expected || value.payload_bytes() > 64 * 1024 {
            return Err(codec_error(
                "value",
                ConnectorCodecErrorKind::InconsistentFields,
                "predicate value does not match its exact declared type",
            ));
        }
        Ok(value)
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_identity(value: &ColumnIdentity) -> dto::ColumnIdentity {
    dto::ColumnIdentity {
        field_id: value.field_id(),
        name: value.name().to_string(),
        category: match value.category() {
            ColumnIdentityCategory::Primitive => dto::ColumnIdentityCategory::Primitive,
            ColumnIdentityCategory::Struct => dto::ColumnIdentityCategory::Struct,
            ColumnIdentityCategory::Array => dto::ColumnIdentityCategory::Array,
            ColumnIdentityCategory::Map => dto::ColumnIdentityCategory::Map,
        } as i32,
        children: value.children().iter().map(encode_identity).collect(),
    }
}

fn decode_identity(
    raw: &dto::ColumnIdentity,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<ColumnIdentity, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        let category = match dto::ColumnIdentityCategory::try_from(raw.category) {
            Ok(dto::ColumnIdentityCategory::Primitive) => ColumnIdentityCategory::Primitive,
            Ok(dto::ColumnIdentityCategory::Struct) => ColumnIdentityCategory::Struct,
            Ok(dto::ColumnIdentityCategory::Array) => ColumnIdentityCategory::Array,
            Ok(dto::ColumnIdentityCategory::Map) => ColumnIdentityCategory::Map,
            Ok(dto::ColumnIdentityCategory::Unspecified) | Err(_) => {
                return Err(codec_error(
                    "column_identity.category",
                    ConnectorCodecErrorKind::InvalidEnum,
                    "Iceberg column identity category must be known",
                ));
            }
        };
        let children = convert_slice(&raw.children, context, decode_identity)?;
        {
            let opaque_arguments = (raw.field_id, &raw.name, category, children);
            observe_opaque(context, || {
                ColumnIdentity::try_new(
                    opaque_arguments.0,
                    opaque_arguments.1,
                    opaque_arguments.2,
                    opaque_arguments.3,
                )
            })?
        }
        .map_err(|error| domain_error("column_identity", error))
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_column(value: &IcebergColumnHandle) -> dto::IcebergColumnHandle {
    if value.table_changes_role().is_some() {
        return value.to_proto();
    }
    dto::IcebergColumnHandle {
        base_column_identity: Some(encode_identity(value.base_column_identity())),
        base_type_json: value.base_type_json().to_string(),
        field_id_path: value.field_id_path().to_vec(),
        type_json: value.type_json().to_string(),
        nullable: value.nullable(),
        comment: value.comment().map(str::to_string),
        scalar_integer_domain: value
            .scalar_integer_domain()
            .map(|domain| domain.name().to_string()),
        table_changes_role: dto::TableChangesColumnRole::Unspecified as i32,
    }
}

fn decode_column(
    raw: &dto::IcebergColumnHandle,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<IcebergColumnHandle, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        if raw.table_changes_role != dto::TableChangesColumnRole::Unspecified as i32 {
            return observe_opaque(context, || IcebergColumnHandle::from_proto(raw))?
                .map_err(|error| domain_error("iceberg_column.table_changes_role", error));
        }
        let identity = raw.base_column_identity.as_ref().ok_or_else(|| {
            codec_error(
                "iceberg_column.base_column_identity",
                ConnectorCodecErrorKind::MissingField,
                "Iceberg column requires its base identity",
            )
        })?;
        let parameters = IcebergColumnHandleParams {
            base_column_identity: decode_identity(identity, context)?,
            base_type_json: copy_string(&raw.base_type_json, context)?,
            field_id_path: copy_slice(&raw.field_id_path, context)?,
            type_json: copy_string(&raw.type_json, context)?,
            nullable: raw.nullable,
            comment: raw
                .comment
                .as_deref()
                .map(|value| copy_string(value, context))
                .transpose()?,
        };
        let column = observe_opaque(context, || IcebergColumnHandle::try_new(parameters))?
            .map_err(|error| domain_error("iceberg_column", error))?;
        let domain = raw
            .scalar_integer_domain
            .as_deref()
            .map(|value| {
                observe_opaque(context, || {
                    crate::scalar_integer_domain::ScalarIntegerDomain::parse(value)
                })?
                .map_err(|error| domain_error("iceberg_column", error))
            })
            .transpose()?;
        observe_opaque(context, || column.with_scalar_integer_domain(domain))?
            .map_err(|error| domain_error("iceberg_column", error))
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_tuple_domain(value: &TupleDomain<IcebergColumnHandle>) -> dto::TupleDomain {
    match value.domains() {
        None => dto::TupleDomain {
            none: true,
            column_domains: Vec::new(),
        },
        Some(domains) => dto::TupleDomain {
            none: false,
            column_domains: domains
                .iter()
                .map(|(column, domain)| dto::ColumnDomain {
                    column: Some(encode_column(column)),
                    domain: Some(encode_domain(domain)),
                })
                .collect(),
        },
    }
}

fn decode_tuple_domain(
    raw: &dto::TupleDomain,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<TupleDomain<IcebergColumnHandle>, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        if raw.none {
            if !raw.column_domains.is_empty() {
                return Err(codec_error(
                    "tuple_domain.column_domains",
                    ConnectorCodecErrorKind::InconsistentFields,
                    "an empty tuple domain must carry no columns",
                ));
            }
            return Ok(TupleDomain::none());
        }
        let mut domains = BTreeMap::new();
        for entry in &raw.column_domains {
            let column = decode_column(
                entry.column.as_ref().ok_or_else(|| {
                    codec_error(
                        "tuple_domain.column",
                        ConnectorCodecErrorKind::MissingField,
                        "column domain requires a column",
                    )
                })?,
                context,
            )?;
            let domain = decode_domain(
                entry.domain.as_ref().ok_or_else(|| {
                    codec_error(
                        "tuple_domain.domain",
                        ConnectorCodecErrorKind::MissingField,
                        "column domain requires a value domain",
                    )
                })?,
                context,
            )?;
            context.flush_compile_control()?;
            let duplicate = domains.insert(column, domain).is_some();
            context.observe_compile_step()?;
            if duplicate {
                return Err(codec_error(
                    "tuple_domain.column",
                    ConnectorCodecErrorKind::DuplicateField,
                    "tuple domain repeats an Iceberg column",
                ));
            }
        }
        {
            let opaque_arguments = (domains,);
            observe_opaque(context, || {
                TupleDomain::with_column_domains(opaque_arguments.0)
            })?
        }
        .map_err(|error| domain_error("tuple_domain", error))
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_domain(value: &Domain) -> dto::Domain {
    dto::Domain {
        values: Some(dto::ValueSet {
            value_type: Some(encode_value_type(value.values().value_type())),
            ranges: value.values().ranges().iter().map(encode_range).collect(),
        }),
        null_allowed: value.null_allowed(),
    }
}

fn decode_domain(
    raw: &dto::Domain,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<Domain, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        let raw_values = raw.values.as_ref().ok_or_else(|| {
            codec_error(
                "domain.values",
                ConnectorCodecErrorKind::MissingField,
                "domain requires a value set",
            )
        })?;
        let value_type = decode_value_type(
            raw_values.value_type.as_ref().ok_or_else(|| {
                codec_error(
                    "value_set.value_type",
                    ConnectorCodecErrorKind::MissingField,
                    "value set requires an exact type",
                )
            })?,
            context,
        )?;
        let ranges = convert_slice(&raw_values.ranges, context, |range, context| {
            decode_range(range, value_type, context)
        })?;
        let values = {
            let opaque_arguments = (value_type, ranges);
            observe_opaque(context, || {
                ValueSet::of_ranges(opaque_arguments.0, opaque_arguments.1)
            })?
        }
        .map_err(|error| domain_error("value_set", error))?;
        Ok(Domain::new(values, raw.null_allowed))
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_range(value: &Range) -> dto::Range {
    dto::Range {
        low: Some(encode_bound(value.low())),
        high: Some(encode_bound(value.high())),
    }
}

fn decode_range(
    raw: &dto::Range,
    value_type: ConnectorValueType,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<Range, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        {
            let opaque_arguments = (
                value_type,
                decode_bound(
                    raw.low.as_ref().ok_or_else(|| {
                        codec_error(
                            "range.low",
                            ConnectorCodecErrorKind::MissingField,
                            "range requires its low bound",
                        )
                    })?,
                    value_type,
                    context,
                )?,
                decode_bound(
                    raw.high.as_ref().ok_or_else(|| {
                        codec_error(
                            "range.high",
                            ConnectorCodecErrorKind::MissingField,
                            "range requires its high bound",
                        )
                    })?,
                    value_type,
                    context,
                )?,
            );
            observe_opaque(context, || {
                Range::try_new(opaque_arguments.0, opaque_arguments.1, opaque_arguments.2)
            })?
        }
        .map_err(|error| domain_error("range", error))
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_bound(value: &Bound) -> dto::Bound {
    match value {
        Bound::Unbounded => dto::Bound {
            kind: dto::BoundKind::Unbounded as i32,
            value: None,
        },
        Bound::Inclusive(value) => dto::Bound {
            kind: dto::BoundKind::Inclusive as i32,
            value: Some(encode_value(value)),
        },
        Bound::Exclusive(value) => dto::Bound {
            kind: dto::BoundKind::Exclusive as i32,
            value: Some(encode_value(value)),
        },
    }
}

fn decode_bound(
    raw: &dto::Bound,
    value_type: ConnectorValueType,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<Bound, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| match dto::BoundKind::try_from(raw.kind) {
        Ok(dto::BoundKind::Unbounded) => {
            if raw.value.is_some() {
                return Err(codec_error(
                    "bound.value",
                    ConnectorCodecErrorKind::InconsistentFields,
                    "unbounded range bound must not carry a value",
                ));
            }
            Ok(Bound::Unbounded)
        }
        Ok(dto::BoundKind::Inclusive) => Ok(Bound::Inclusive(decode_value(
            raw.value.as_ref().ok_or_else(|| {
                codec_error(
                    "bound.value",
                    ConnectorCodecErrorKind::MissingField,
                    "inclusive range bound requires a value",
                )
            })?,
            value_type,
            context,
        )?)),
        Ok(dto::BoundKind::Exclusive) => Ok(Bound::Exclusive(decode_value(
            raw.value.as_ref().ok_or_else(|| {
                codec_error(
                    "bound.value",
                    ConnectorCodecErrorKind::MissingField,
                    "exclusive range bound requires a value",
                )
            })?,
            value_type,
            context,
        )?)),
        Ok(dto::BoundKind::Unspecified) | Err(_) => Err(codec_error(
            "bound.kind",
            ConnectorCodecErrorKind::InvalidEnum,
            "range bound kind must be known",
        )),
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_schema_name(value: &SchemaTableName) -> dto::SchemaTableName {
    dto::SchemaTableName {
        schema_name: value.schema_name().to_string(),
        table_name: value.table_name().to_string(),
    }
}

fn decode_schema_name(
    raw: &dto::SchemaTableName,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<SchemaTableName, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        {
            let opaque_arguments = (&raw.schema_name, &raw.table_name);
            observe_opaque(context, || {
                SchemaTableName::try_new(opaque_arguments.0, opaque_arguments.1)
            })?
        }
        .map_err(|error| domain_error("schema_table_name", error))
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_transaction(value: &HiveTransactionHandle) -> dto::HiveTransactionHandle {
    dto::HiveTransactionHandle {
        auto_commit: value.auto_commit(),
        uuid: value.uuid().to_vec(),
    }
}

fn decode_transaction(
    raw: &dto::HiveTransactionHandle,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<HiveTransactionHandle, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        let uuid: [u8; 16] = raw.uuid.as_slice().try_into().map_err(|_| {
            codec_error(
                "read_view.transaction.uuid",
                ConnectorCodecErrorKind::InvalidValue,
                "Iceberg transaction UUID must contain exactly 16 bytes",
            )
        })?;
        Ok(HiveTransactionHandle::new(raw.auto_commit, uuid))
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn decode_nominal_declarations(
    raw: &BTreeMap<i32, String>,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<
    crate::schema_mapping::nominal_declaration::NominalSourceDeclarations,
    ConnectorCodecError,
> {
    let mut declarations = BTreeMap::new();
    for (id, name) in raw {
        context.observe_compile_step()?;
        let domain = observe_opaque(context, || {
            crate::schema_mapping::nominal_declaration::NominalSourceDomain::parse(name)
        })?
        .map_err(|error| domain_error("nominal_declarations", error))?;
        declarations.insert(*id, domain);
        context.observe_compile_step()?;
    }
    Ok(declarations)
}

fn decode_scalar_integer_domains(
    raw: &BTreeMap<i32, String>,
    context: &mut ConnectorDecodeContext<'_>,
    path: &'static str,
) -> Result<crate::scalar_integer_domain::ScalarIntegerDomains, ConnectorCodecError> {
    let mut domains = BTreeMap::new();
    for (id, value) in raw {
        let domain = observe_opaque(context, || {
            crate::scalar_integer_domain::ScalarIntegerDomain::parse(value)
        })?
        .map_err(|error| domain_error(path, error))?;
        domains.insert(*id, domain);
        context.observe_compile_step()?;
    }
    Ok(domains)
}

fn encode_table(value: &IcebergTableHandle) -> dto::IcebergTableHandle {
    dto::IcebergTableHandle {
        aggregate_state_owner_uuid: value.aggregate_state_owner().map(|owner| owner.to_string()),
        nominal_declarations: value
            .nominal_declarations()
            .iter()
            .map(|(id, domain)| (*id, domain.name().to_string()))
            .collect(),
        scalar_integer_domains: value
            .scalar_integer_domains()
            .iter()
            .map(|(id, domain)| (*id, domain.name().to_string()))
            .collect(),
        read_domain: value.read_domain().map(|domain| encode_read_domain(domain)),
        schema_table_name: Some(encode_schema_name(value.schema_table_name())),
        snapshot_id: value.snapshot_id(),
        table_schema_json: value.table_schema_json().to_string(),
        mutation_partition_type_json: value.mutation_partition_type_json().map(str::to_owned),
        spec_id: value.spec_id(),
        partition_spec_jsons: value
            .partition_spec_jsons()
            .iter()
            .map(|(key, value)| (*key, value.clone()))
            .collect(),
        format_version: value.format_version(),
        unenforced_predicate: Some(encode_tuple_domain(value.unenforced_predicate())),
        enforced_predicate: Some(encode_tuple_domain(value.enforced_predicate())),
        limit: value.limit(),
        projected_columns: value
            .projected_columns()
            .iter()
            .map(encode_column)
            .collect(),
        name_mapping_json: value.name_mapping_json().map(str::to_string),
        table_location: value.table_location().to_string(),
        storage_properties: value
            .storage_properties()
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        pinned_data_files: value
            .pinned_data_files()
            .map(crate::typed_read::IcebergPinnedDataFileSet::to_proto),
    }
}

fn decode_table(
    raw: &dto::IcebergTableHandle,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<IcebergTableHandle, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        let mut projected_columns = BTreeSet::new();
        for column in &raw.projected_columns {
            let column = decode_column(column, context)?;
            context.flush_compile_control()?;
            projected_columns.insert(column);
            context.observe_compile_step()?;
        }
        let pinned_data_files = raw
            .pinned_data_files
            .as_ref()
            .map(|files| {
                observe_opaque(context, || {
                    crate::typed_read::IcebergPinnedDataFileSet::from_proto(files)
                })?
                .map_err(|error| domain_error("iceberg_table.pinned_data_files", error))
            })
            .transpose()?;
        let parameters = IcebergTableHandleParams {
            read_domain: raw
                .read_domain
                .as_ref()
                .map(|raw| decode_read_domain_observed(raw, context, "iceberg_table.read_domain"))
                .transpose()?,
            schema_table_name: decode_schema_name(
                raw.schema_table_name.as_ref().ok_or_else(|| {
                    codec_error(
                        "iceberg_table.schema_table_name",
                        ConnectorCodecErrorKind::MissingField,
                        "Iceberg table requires a schema table name",
                    )
                })?,
                context,
            )?,
            snapshot_id: raw.snapshot_id,
            table_schema_json: copy_string(&raw.table_schema_json, context)?,
            spec_id: raw.spec_id,
            partition_spec_jsons: copy_i32_string_map(&raw.partition_spec_jsons, context)?,
            format_version: raw.format_version,
            unenforced_predicate: decode_tuple_domain(
                raw.unenforced_predicate.as_ref().ok_or_else(|| {
                    codec_error(
                        "iceberg_table.unenforced_predicate",
                        ConnectorCodecErrorKind::MissingField,
                        "Iceberg table requires an unenforced predicate",
                    )
                })?,
                context,
            )?,
            enforced_predicate: decode_tuple_domain(
                raw.enforced_predicate.as_ref().ok_or_else(|| {
                    codec_error(
                        "iceberg_table.enforced_predicate",
                        ConnectorCodecErrorKind::MissingField,
                        "Iceberg table requires an enforced predicate",
                    )
                })?,
                context,
            )?,
            limit: raw.limit,
            projected_columns,
            name_mapping_json: raw
                .name_mapping_json
                .as_deref()
                .map(|value| copy_string(value, context))
                .transpose()?,
            table_location: copy_string(&raw.table_location, context)?,
            storage_properties: copy_string_map(&raw.storage_properties, context)?,
            pinned_data_files,
        };
        let table = observe_constructor(context, |check| {
            IcebergTableHandle::try_new_checked(parameters, check)
        })?
        .map_err(|error| domain_error("iceberg_table", error))?;
        let owner =
            decode_aggregate_state_owner(raw.aggregate_state_owner_uuid.as_deref(), context)?;
        let table = observe_opaque(context, || table.with_aggregate_state_owner(owner))?
            .map_err(|error| domain_error("iceberg_table.aggregate_state_owner_uuid", error))?;
        let partition_type = raw
            .mutation_partition_type_json
            .as_deref()
            .map(|json| copy_string(json, context))
            .transpose()?;
        let table = observe_opaque(context, || {
            table.with_mutation_partition_type(partition_type)
        })?
        .map_err(|error| domain_error("iceberg_table.mutation_partition_type_json", error))?;
        let scalar_integer_domains =
            decode_scalar_integer_domains(&raw.scalar_integer_domains, context, "iceberg_table")?;
        let table = observe_opaque(context, || {
            table.with_scalar_integer_domains(scalar_integer_domains)
        })?
        .map_err(|error| domain_error("iceberg_table", error))?;
        let nominal = decode_nominal_declarations(&raw.nominal_declarations, context)?;
        let table = observe_opaque(context, || table.with_nominal_declarations(nominal))?
            .map_err(|error| domain_error("iceberg_table.nominal_declarations", error))?;
        Ok(table)
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_table_function(value: &TableChangesFunctionHandle) -> dto::TableChangesFunctionHandle {
    value.to_proto()
}

fn decode_table_function(
    raw: &dto::TableChangesFunctionHandle,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<TableChangesFunctionHandle, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        let handle = {
            let opaque_arguments = (TableChangesFunctionHandleParams {
                schema_table_name: decode_schema_name(
                    raw.schema_table_name.as_ref().ok_or_else(|| {
                        codec_error(
                            "table_changes.schema_table_name",
                            ConnectorCodecErrorKind::MissingField,
                            "table_changes requires a schema table name",
                        )
                    })?,
                    context,
                )?,
                table_schema_json: copy_string(&raw.table_schema_json, context)?,
                name_mapping_json: raw
                    .name_mapping_json
                    .as_deref()
                    .map(|value| copy_string(value, context))
                    .transpose()?,
                read_identity: observe_opaque(context, || {
                    TableChangesReadIdentity::from_proto(raw.read_identity.as_ref())
                })?
                .map_err(|error| domain_error("table_changes.read_identity", error))?,
            },);
            observe_opaque(context, || {
                TableChangesFunctionHandle::try_new(opaque_arguments.0)
            })?
        }
        .map_err(|error| domain_error("table_changes", error))?;
        let domains = decode_scalar_integer_domains(
            &raw.scalar_integer_domains,
            context,
            "table_changes.scalar_integer_domains",
        )?;
        let handle = observe_opaque(context, || handle.with_scalar_integer_domains(domains))?
            .map_err(|error| domain_error("table_changes.scalar_integer_domains", error))?;
        let nominals = decode_nominal_declarations(&raw.nominal_declarations, context)?;
        observe_opaque(context, || handle.with_nominal_declarations(nominals))?
            .map_err(|error| domain_error("table_changes.nominal_declarations", error))
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn decode_aggregate_state_owner(
    raw: Option<&str>,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<Option<uuid::Uuid>, ConnectorCodecError> {
    raw.map(|owner| {
        observe_opaque(context, || {
            crate::document_storage::keyed::aggregate_state::parse_read_storage_owner(owner)
        })?
        .map_err(|error| domain_error("iceberg_read.aggregate_state_owner_uuid", error))
    })
    .transpose()
}

fn encode_change_window(value: &IcebergChangeWindowHandle) -> dto::IcebergChangeWindowHandle {
    dto::IcebergChangeWindowHandle {
        aggregate_state_owner_uuid: value.aggregate_state_owner().map(|owner| owner.to_string()),
        nominal_declarations: value
            .nominal_declarations()
            .iter()
            .map(|(id, domain)| (*id, domain.name().to_string()))
            .collect(),
        from_read_domain: Some(encode_read_domain(value.from_read_domain())),
        to_read_domain: Some(encode_read_domain(value.to_read_domain())),
        schema_table_name: Some(encode_schema_name(value.schema_table_name())),
        table_schema_json: value.table_schema_json().to_string(),
        columns: value.columns().iter().map(encode_column).collect(),
        name_mapping_json: value.name_mapping_json().map(str::to_string),
        from_snapshot_id_exclusive: value.from_snapshot_id_exclusive(),
        to_snapshot_id_inclusive: value.to_snapshot_id_inclusive(),
        partition_spec_jsons: value
            .partition_spec_jsons()
            .iter()
            .map(|(key, value)| (*key, value.clone()))
            .collect(),
    }
}

fn decode_change_window(
    raw: &dto::IcebergChangeWindowHandle,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<IcebergChangeWindowHandle, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        {
            let opaque_arguments = (IcebergChangeWindowHandleParams {
                from_read_domain: decode_read_domain_observed(
                    raw.from_read_domain.as_ref().ok_or_else(|| {
                        codec_error(
                            "change_window.from_read_domain",
                            ConnectorCodecErrorKind::MissingField,
                            "change window requires From domain",
                        )
                    })?,
                    context,
                    "change_window.from_read_domain",
                )?,
                to_read_domain: decode_read_domain_observed(
                    raw.to_read_domain.as_ref().ok_or_else(|| {
                        codec_error(
                            "change_window.to_read_domain",
                            ConnectorCodecErrorKind::MissingField,
                            "change window requires To domain",
                        )
                    })?,
                    context,
                    "change_window.to_read_domain",
                )?,
                schema_table_name: decode_schema_name(
                    raw.schema_table_name.as_ref().ok_or_else(|| {
                        codec_error(
                            "change_window.schema_table_name",
                            ConnectorCodecErrorKind::MissingField,
                            "change window requires a schema table name",
                        )
                    })?,
                    context,
                )?,
                table_schema_json: copy_string(&raw.table_schema_json, context)?,
                columns: convert_slice(&raw.columns, context, decode_column)?,
                name_mapping_json: raw
                    .name_mapping_json
                    .as_deref()
                    .map(|value| copy_string(value, context))
                    .transpose()?,
                from_snapshot_id_exclusive: raw.from_snapshot_id_exclusive,
                to_snapshot_id_inclusive: raw.to_snapshot_id_inclusive,
                partition_spec_jsons: copy_i32_string_map(&raw.partition_spec_jsons, context)?,
            },);
            observe_constructor(context, |check| {
                IcebergChangeWindowHandle::try_new_checked(opaque_arguments.0, check)
            })?
        }
        .map_err(|error| domain_error("change_window", error))
        .and_then(|window| {
            let owner =
                decode_aggregate_state_owner(raw.aggregate_state_owner_uuid.as_deref(), context)?;
            let window = observe_opaque(context, || window.with_aggregate_state_owner(owner))?
                .map_err(|error| domain_error("change_window.aggregate_state_owner_uuid", error))?;
            let nominal = decode_nominal_declarations(&raw.nominal_declarations, context)?;
            observe_opaque(context, || window.with_nominal_declarations(nominal))?
                .map_err(|error| domain_error("change_window.nominal_declarations", error))
        })
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_system_table(value: &IcebergSystemTableReference) -> dto::IcebergSystemTableReference {
    dto::IcebergSystemTableReference {
        schema_table_name: Some(encode_schema_name(value.schema_table_name())),
        system_table_type: match value.system_table_type() {
            IcebergSystemTableType::Files => dto::IcebergSystemTableType::Files,
            IcebergSystemTableType::Entries => dto::IcebergSystemTableType::Entries,
            IcebergSystemTableType::Snapshots => dto::IcebergSystemTableType::Snapshots,
            IcebergSystemTableType::History => dto::IcebergSystemTableType::History,
            IcebergSystemTableType::Refs => dto::IcebergSystemTableType::Refs,
            IcebergSystemTableType::Manifests => dto::IcebergSystemTableType::Manifests,
        } as i32,
        metadata_file_location: value.metadata_file_location().to_string(),
        table_uuid: value.table_uuid().to_string(),
        snapshot_id: value.snapshot_id(),
    }
}

fn decode_system_table(
    raw: &dto::IcebergSystemTableReference,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<IcebergSystemTableReference, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        let system_table_type = match dto::IcebergSystemTableType::try_from(raw.system_table_type) {
            Ok(dto::IcebergSystemTableType::Files) => IcebergSystemTableType::Files,
            Ok(dto::IcebergSystemTableType::Entries) => IcebergSystemTableType::Entries,
            Ok(dto::IcebergSystemTableType::Snapshots) => IcebergSystemTableType::Snapshots,
            Ok(dto::IcebergSystemTableType::History) => IcebergSystemTableType::History,
            Ok(dto::IcebergSystemTableType::Refs) => IcebergSystemTableType::Refs,
            Ok(dto::IcebergSystemTableType::Manifests) => IcebergSystemTableType::Manifests,
            Ok(dto::IcebergSystemTableType::Unspecified) | Err(_) => {
                return Err(codec_error(
                    "system_table.system_table_type",
                    ConnectorCodecErrorKind::InvalidEnum,
                    "Iceberg system table type must be known",
                ));
            }
        };
        {
            let opaque_arguments = (IcebergSystemTableReferenceParams {
                schema_table_name: decode_schema_name(
                    raw.schema_table_name.as_ref().ok_or_else(|| {
                        codec_error(
                            "system_table.schema_table_name",
                            ConnectorCodecErrorKind::MissingField,
                            "system table requires a schema table name",
                        )
                    })?,
                    context,
                )?,
                system_table_type,
                metadata_file_location: copy_string(&raw.metadata_file_location, context)?,
                table_uuid: copy_string(&raw.table_uuid, context)?,
                snapshot_id: raw.snapshot_id,
            },);
            observe_opaque(context, || {
                IcebergSystemTableReference::try_new(opaque_arguments.0)
            })?
        }
        .map_err(|error| domain_error("system_table", error))
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_system_scan(
    scan: &SystemTableScan,
) -> Result<dto::IcebergSystemTableScan, ConnectorCodecError> {
    let error = |error: serde_json::Error| {
        codec_error(
            "system_scan",
            ConnectorCodecErrorKind::InvalidValue,
            error.to_string(),
        )
    };
    let mut partition_spec_jsons = std::collections::BTreeMap::new();
    for (id, spec) in scan.partition_specs() {
        partition_spec_jsons.insert(*id, serde_json::to_string(spec).map_err(error)?);
    }
    Ok(dto::IcebergSystemTableScan {
        reference: Some(encode_system_table(scan.reference())),
        format_version: scan.format_version() as u32,
        table_schema_json: serde_json::to_string(scan.table_schema()).map_err(error)?,
        partition_spec_jsons,
        partition_slot_field_ids: scan.partitions().field_ids(),
        table_has_variant_history: scan.table_has_variant_history(),
    })
}

fn decode_system_scan(
    raw: &dto::IcebergSystemTableScan,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<SystemTableScan, ConnectorCodecError> {
    use crate::iceberg::spec::FormatVersion;
    use crate::typed_read::system_table::{parse_partition_spec, parse_table_schema};

    let reference = decode_system_table(
        raw.reference.as_ref().ok_or_else(|| {
            codec_error(
                "system_scan.reference",
                ConnectorCodecErrorKind::MissingField,
                "Iceberg system scan requires a frozen reference",
            )
        })?,
        context,
    )?;
    let format_version = match raw.format_version {
        1 => FormatVersion::V1,
        2 => FormatVersion::V2,
        3 => FormatVersion::V3,
        _ => {
            return Err(codec_error(
                "system_scan.format_version",
                ConnectorCodecErrorKind::InvalidValue,
                "Iceberg system scan has an unknown format version",
            ));
        }
    };
    if reference.system_table_type() == IcebergSystemTableType::Manifests
        && format_version == FormatVersion::V1
    {
        return Err(codec_error(
            "system_scan.format_version",
            ConnectorCodecErrorKind::InvalidValue,
            "Iceberg manifests scan requires format version 2 or 3",
        ));
    }

    let table_schema = observe_opaque(context, || parse_table_schema(&raw.table_schema_json))?
        .map_err(|error| domain_error("system_scan.table_schema", error))?;
    let mut specs = Vec::new();
    for (&spec_id, json) in &raw.partition_spec_jsons {
        let spec = observe_opaque(context, || parse_partition_spec(json))?
            .map_err(|error| domain_error("system_scan.partition_specs", error))?;
        if spec_id != spec.spec_id() {
            return Err(codec_error(
                "system_scan.partition_specs",
                ConnectorCodecErrorKind::InvalidValue,
                "Iceberg partition spec ID differs from its frozen key",
            ));
        }
        specs.push(spec);
    }
    let scan = observe_opaque(context, || {
        SystemTableScan::from_facts(
            reference,
            format_version,
            table_schema,
            specs,
            raw.table_has_variant_history,
        )
    })?
    .map_err(|error| domain_error("system_scan", error))?;
    if raw.partition_slot_field_ids != scan.partitions().field_ids() {
        return Err(codec_error(
            "system_scan.partition_slot_field_ids",
            ConnectorCodecErrorKind::InvalidValue,
            "Iceberg partition slots differ from the frozen schema and specs",
        ));
    }
    Ok(scan)
}

fn encode_insert_handle(value: &IcebergInsertTableHandle) -> dto::IcebergInsertTableHandle {
    dto::IcebergInsertTableHandle {
        schema_table_name: Some(encode_schema_name(value.schema_table_name())),
        table_schema_json: value.table_schema_json().to_string(),
        table_location: value.table_location().to_string(),
        format_version: value.format_version(),
        spec_id: value.spec_id(),
    }
}

fn decode_insert_handle(
    raw: &dto::IcebergInsertTableHandle,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<IcebergInsertTableHandle, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        {
            let opaque_arguments = (IcebergInsertTableHandleParams {
                schema_table_name: decode_schema_name(
                    raw.schema_table_name.as_ref().ok_or_else(|| {
                        codec_error(
                            "merge.insert.schema_table_name",
                            ConnectorCodecErrorKind::MissingField,
                            "Iceberg insert handle requires a schema table name",
                        )
                    })?,
                    context,
                )?,
                table_schema_json: copy_string(&raw.table_schema_json, context)?,
                table_location: copy_string(&raw.table_location, context)?,
                format_version: raw.format_version,
                spec_id: raw.spec_id,
            },);
            observe_opaque(context, || {
                IcebergInsertTableHandle::try_new(opaque_arguments.0)
            })?
        }
        .map_err(|error| domain_error("merge.insert", error))
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_merge(value: &IcebergMergeTableHandle) -> dto::IcebergMergeTableHandle {
    dto::IcebergMergeTableHandle {
        table_handle: Some(encode_table(value.table_handle())),
        insert_table_handle: Some(encode_insert_handle(value.insert_table_handle())),
    }
}

fn decode_merge(
    raw: &dto::IcebergMergeTableHandle,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<IcebergMergeTableHandle, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        {
            let opaque_arguments = (
                decode_table(
                    raw.table_handle.as_ref().ok_or_else(|| {
                        codec_error(
                            "merge.table_handle",
                            ConnectorCodecErrorKind::MissingField,
                            "Iceberg merge requires a read table handle",
                        )
                    })?,
                    context,
                )?,
                decode_insert_handle(
                    raw.insert_table_handle.as_ref().ok_or_else(|| {
                        codec_error(
                            "merge.insert_table_handle",
                            ConnectorCodecErrorKind::MissingField,
                            "Iceberg merge requires an insert table handle",
                        )
                    })?,
                    context,
                )?,
            );
            observe_opaque(context, || {
                IcebergMergeTableHandle::try_new(opaque_arguments.0, opaque_arguments.1)
            })?
        }
        .map_err(|error| domain_error("merge", error))
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_relation(
    value: &IcebergRuntimeRelation,
) -> Result<dto::IcebergReadTablePayload, ConnectorCodecError> {
    let relation = match value {
        IcebergRuntimeRelation::Table(value) => {
            dto::iceberg_read_table_payload::Relation::Table(encode_table(value))
        }
        IcebergRuntimeRelation::TableFunction(value) => {
            dto::iceberg_read_table_payload::Relation::TableFunction(encode_table_function(value))
        }
        IcebergRuntimeRelation::ChangeWindow(value) => {
            dto::iceberg_read_table_payload::Relation::ChangeWindow(encode_change_window(value))
        }
        IcebergRuntimeRelation::SystemTable(value) => {
            dto::iceberg_read_table_payload::Relation::SystemTable(encode_system_scan(value)?)
        }
        IcebergRuntimeRelation::MergeTable(value) => {
            dto::iceberg_read_table_payload::Relation::MergeTable(encode_merge(value))
        }
    };
    Ok(dto::IcebergReadTablePayload {
        relation: Some(relation),
        execution: None,
    })
}

fn decode_execution(
    raw: &dto::IcebergReadTablePayload,
) -> Result<IcebergReadExecution, ConnectorCodecError> {
    let missing = |field| {
        codec_error(
            field,
            ConnectorCodecErrorKind::MissingField,
            "required Iceberg reader execution field is absent",
        )
    };
    let invalid =
        |field, message| codec_error(field, ConnectorCodecErrorKind::InvalidValue, message);
    let execution = raw
        .execution
        .as_ref()
        .ok_or_else(|| missing("iceberg_read_table.execution"))?;
    let max_read_rows = execution
        .max_read_rows
        .ok_or_else(|| missing("iceberg_read_table.execution.max_read_rows"))?;
    if !(128..=65536).contains(&max_read_rows) {
        return Err(invalid(
            "iceberg_read_table.execution.max_read_rows",
            "Iceberg reader row limit must be between 128 and 65536",
        ));
    }
    let max_read_bytes = execution
        .max_read_bytes
        .ok_or_else(|| missing("iceberg_read_table.execution.max_read_bytes"))?;
    if max_read_bytes < 0 {
        return Err(invalid(
            "iceberg_read_table.execution.max_read_bytes",
            "Iceberg reader size must be nonnegative",
        ));
    }
    Ok(IcebergReadExecution {
        sizing: crate::catalog_config::IcebergCatalogReadConfig {
            max_read_rows,
            max_read_bytes,
        },
        parquet_use_column_index: execution.parquet_use_column_index,
    })
}

fn decode_relation(
    raw: &dto::IcebergReadTablePayload,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<IcebergRuntimeRelation, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| match raw.relation.as_ref().ok_or_else(|| {
        codec_error(
            "iceberg_read_table.relation",
            ConnectorCodecErrorKind::MissingField,
            "Iceberg read table payload requires one relation",
        )
    })? {
        dto::iceberg_read_table_payload::Relation::Table(value) => {
            Ok(IcebergRuntimeRelation::Table(decode_table(value, context)?))
        }
        dto::iceberg_read_table_payload::Relation::TableFunction(value) => Ok(
            IcebergRuntimeRelation::TableFunction(decode_table_function(value, context)?),
        ),
        dto::iceberg_read_table_payload::Relation::ChangeWindow(value) => Ok(
            IcebergRuntimeRelation::ChangeWindow(decode_change_window(value, context)?),
        ),
        dto::iceberg_read_table_payload::Relation::SystemTable(value) => Ok(
            IcebergRuntimeRelation::SystemTable(decode_system_scan(value, context)?),
        ),
        dto::iceberg_read_table_payload::Relation::MergeTable(value) => Ok(
            IcebergRuntimeRelation::MergeTable(decode_merge(value, context)?),
        ),
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_file_format(value: IcebergFileFormat) -> i32 {
    (match value {
        IcebergFileFormat::Orc => dto::IcebergFileFormat::Orc,
        IcebergFileFormat::Parquet => dto::IcebergFileFormat::Parquet,
        IcebergFileFormat::Avro => dto::IcebergFileFormat::Avro,
        IcebergFileFormat::Puffin => dto::IcebergFileFormat::Puffin,
    }) as i32
}

fn decode_file_format(
    raw: i32,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<IcebergFileFormat, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = match dto::IcebergFileFormat::try_from(raw) {
        Ok(dto::IcebergFileFormat::Orc) => Ok(IcebergFileFormat::Orc),
        Ok(dto::IcebergFileFormat::Parquet) => Ok(IcebergFileFormat::Parquet),
        Ok(dto::IcebergFileFormat::Avro) => Ok(IcebergFileFormat::Avro),
        Ok(dto::IcebergFileFormat::Puffin) => Ok(IcebergFileFormat::Puffin),
        Ok(dto::IcebergFileFormat::Unspecified) | Err(_) => Err(codec_error(
            "iceberg_split.file_format",
            ConnectorCodecErrorKind::InvalidEnum,
            "Iceberg file format must be known",
        )),
    };
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_decryption(value: &ParquetFileDecryptionData) -> dto::ParquetFileDecryptionData {
    dto::ParquetFileDecryptionData {
        key_metadata: value.key_metadata().to_vec(),
        aad_prefix: value.aad_prefix().to_vec(),
    }
}

fn decode_decryption(
    raw: &dto::ParquetFileDecryptionData,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<ParquetFileDecryptionData, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        {
            let opaque_arguments = (
                copy_slice(&raw.key_metadata, context)?,
                copy_slice(&raw.aad_prefix, context)?,
            );
            observe_opaque(context, || {
                ParquetFileDecryptionData::try_new(opaque_arguments.0, opaque_arguments.1)
            })?
        }
        .map_err(|error| domain_error("iceberg_split.decryption_data", error))
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_delete(value: &IcebergDeleteFile) -> dto::IcebergDeleteFile {
    dto::IcebergDeleteFile {
        partition_spec_id: Some(value.partition_spec_id()),
        partition_data_json: value.partition_data_json().to_string(),
        content: match value.content() {
            IcebergDeleteFileContent::PositionDeletes => {
                dto::IcebergDeleteFileContent::PositionDeletes
            }
            IcebergDeleteFileContent::EqualityDeletes => {
                dto::IcebergDeleteFileContent::EqualityDeletes
            }
        } as i32,
        path: value.path().to_string(),
        format: encode_file_format(value.format()),
        record_count: value.record_count(),
        file_size_in_bytes: value.file_size_in_bytes(),
        equality_field_ids: value.equality_field_ids().to_vec(),
        row_position_lower_bound: value.row_position_lower_bound(),
        row_position_upper_bound: value.row_position_upper_bound(),
        data_sequence_number: value.data_sequence_number(),
        content_offset: value.content_offset(),
        content_size_in_bytes: value.content_size_in_bytes(),
        decryption_data: value.decryption_data().map(encode_decryption),
        referenced_data_file: value.referenced_data_file().map(str::to_string),
    }
}

fn decode_delete(
    raw: &dto::IcebergDeleteFile,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<IcebergDeleteFile, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        let content = match dto::IcebergDeleteFileContent::try_from(raw.content) {
            Ok(dto::IcebergDeleteFileContent::PositionDeletes) => {
                IcebergDeleteFileContent::PositionDeletes
            }
            Ok(dto::IcebergDeleteFileContent::EqualityDeletes) => {
                IcebergDeleteFileContent::EqualityDeletes
            }
            Ok(dto::IcebergDeleteFileContent::Unspecified) | Err(_) => {
                return Err(codec_error(
                    "iceberg_delete.content",
                    ConnectorCodecErrorKind::InvalidEnum,
                    "Iceberg delete content must be known",
                ));
            }
        };
        {
            let opaque_arguments = (IcebergDeleteFileParams {
                partition_spec_id: raw.partition_spec_id.ok_or_else(|| {
                    codec_error(
                        "iceberg_delete.partition_spec_id",
                        ConnectorCodecErrorKind::MissingField,
                        "Iceberg delete requires its own spec",
                    )
                })?,
                partition_data_json: copy_string(&raw.partition_data_json, context)?,
                content,
                path: copy_string(&raw.path, context)?,
                format: decode_file_format(raw.format, context)?,
                record_count: raw.record_count,
                file_size_in_bytes: raw.file_size_in_bytes,
                equality_field_ids: copy_slice(&raw.equality_field_ids, context)?,
                row_position_lower_bound: raw.row_position_lower_bound,
                row_position_upper_bound: raw.row_position_upper_bound,
                data_sequence_number: raw.data_sequence_number,
                content_offset: raw.content_offset,
                content_size_in_bytes: raw.content_size_in_bytes,
                referenced_data_file: raw
                    .referenced_data_file
                    .as_deref()
                    .map(|value| copy_string(value, context))
                    .transpose()?,
                decryption_data: raw
                    .decryption_data
                    .as_ref()
                    .map(|value| decode_decryption(value, context))
                    .transpose()?,
            },);
            observe_opaque(context, || IcebergDeleteFile::try_new(opaque_arguments.0))?
        }
        .map_err(|error| domain_error("iceberg_delete", error))
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_split_deletes(
    deletes: &crate::typed_read::split::IcebergSplitDeletes,
) -> Result<Vec<dto::IcebergDeleteFile>, ConnectorCodecError> {
    deletes
        .iter()
        .map(|member| {
            member
                .map(|member| encode_delete(&member))
                .map_err(|e| domain_error("iceberg_split.deletes", e))
        })
        .collect()
}

fn encode_data_split(value: &IcebergSplit) -> Result<dto::IcebergSplit, ConnectorCodecError> {
    Ok(dto::IcebergSplit {
        read_domain: Some(encode_read_domain(value.read_domain())),
        path: value.path().to_string(),
        start: value.start(),
        length: value.length(),
        file_size: value.file_size(),
        file_record_count: value.file_record_count(),
        file_format: encode_file_format(value.file_format()),
        partition_spec_id: value.partition_spec_id(),
        partition_data_json: value.partition_data_json().to_string(),
        deletes: encode_split_deletes(value.deletes())?,
        file_statistics_domain: Some(encode_tuple_domain(value.file_statistics_domain())),
        data_sequence_number: value.data_sequence_number(),
        file_first_row_id: value.file_first_row_id(),
        decryption_data: value.decryption_data().map(encode_decryption),
    })
}

fn decode_data_split(
    raw: &dto::IcebergSplit,
    split_weight: SplitWeight,
    affinity_key: Option<String>,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<IcebergSplit, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        {
            let opaque_arguments = (IcebergSplitParams {
                read_domain: decode_read_domain_observed(
                    raw.read_domain.as_ref().ok_or_else(|| {
                        codec_error(
                            "iceberg_split.read_domain",
                            ConnectorCodecErrorKind::MissingField,
                            "Iceberg split requires its domain",
                        )
                    })?,
                    context,
                    "iceberg_split.read_domain",
                )?,
                path: copy_string(&raw.path, context)?,
                start: raw.start,
                length: raw.length,
                file_size: raw.file_size,
                file_record_count: raw.file_record_count,
                file_format: decode_file_format(raw.file_format, context)?,
                partition_spec_id: raw.partition_spec_id,
                partition_data_json: copy_string(&raw.partition_data_json, context)?,
                deletes: convert_slice(&raw.deletes, context, decode_delete)?.into(),
                file_statistics_domain: decode_tuple_domain(
                    raw.file_statistics_domain.as_ref().ok_or_else(|| {
                        codec_error(
                            "iceberg_split.file_statistics_domain",
                            ConnectorCodecErrorKind::MissingField,
                            "Iceberg data split requires a statistics domain",
                        )
                    })?,
                    context,
                )?,
                data_sequence_number: raw.data_sequence_number,
                file_first_row_id: raw.file_first_row_id,
                decryption_data: raw
                    .decryption_data
                    .as_ref()
                    .map(|value| decode_decryption(value, context))
                    .transpose()?,
                split_weight,
                affinity_key,
            },);
            observe_opaque(context, || IcebergSplit::try_new(opaque_arguments.0))?
        }
        .map_err(|error| domain_error("iceberg_split", error))
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_table_changes_split(value: &TableChangesSplit) -> dto::TableChangesSplit {
    value.to_proto()
}

fn decode_table_changes_split(
    raw: &dto::TableChangesSplit,
    split_weight: SplitWeight,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<TableChangesSplit, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        let change_type = match dto::TableChangesChangeType::try_from(raw.change_type) {
            Ok(dto::TableChangesChangeType::AddedFile) => TableChangesChangeType::AddedFile,
            Ok(dto::TableChangesChangeType::DeletedFile) => TableChangesChangeType::DeletedFile,
            Ok(dto::TableChangesChangeType::Unspecified) | Err(_) => {
                return Err(codec_error(
                    "table_changes_split.change_type",
                    ConnectorCodecErrorKind::InvalidEnum,
                    "table_changes split type must be known",
                ));
            }
        };
        {
            let opaque_arguments = (TableChangesSplitParams {
                read_identity: observe_opaque(context, || {
                    TableChangesReadIdentity::from_proto(raw.read_identity.as_ref())
                })?
                .map_err(|error| domain_error("table_changes_split.read_identity", error))?,
                change_type,
                snapshot_id: raw.snapshot_id,
                snapshot_timestamp_millis: raw.snapshot_timestamp_millis,
                change_ordinal: raw.change_ordinal,
                path: copy_string(&raw.path, context)?,
                start: raw.start,
                length: raw.length,
                file_size: raw.file_size,
                file_record_count: raw.file_record_count,
                file_format: decode_file_format(raw.file_format, context)?,
                partition_spec_id: raw.partition_spec_id,
                partition_data_json: copy_string(&raw.partition_data_json, context)?,
                manifest_schema_json: Arc::from(copy_string(&raw.manifest_schema_json, context)?),
                manifest_partition_spec_json: Arc::from(copy_string(
                    &raw.manifest_partition_spec_json,
                    context,
                )?),
                decryption_data: raw
                    .decryption_data
                    .as_ref()
                    .map(|value| decode_decryption(value, context))
                    .transpose()?,
                split_weight,
            },);
            observe_opaque(context, || TableChangesSplit::try_new(opaque_arguments.0))?
        }
        .map_err(|error| domain_error("table_changes_split", error))
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_change_split(
    value: &IcebergChangeSplit,
) -> Result<dto::IcebergChangeSplit, ConnectorCodecError> {
    use dto::iceberg_change_split::Rows;
    let rows = match value {
        IcebergChangeSplit::AddedRows(rows) => Rows::AddedRows(dto::IcebergAddedRows {
            data: Some(encode_data_split(rows.data())?),
            restricted_row_ids: rows.restricted_row_ids().to_vec(),
        }),
        IcebergChangeSplit::VisibilityDifference(rows) => {
            Rows::VisibilityDifference(dto::IcebergVisibilityDifference {
                data: Some(encode_data_split(rows.data())?),
                from_deletes: encode_split_deletes(rows.from_deletes())?,
                to_deletes: encode_split_deletes(rows.to_deletes())?,
            })
        }
        IcebergChangeSplit::DeletedDataFileRows(rows) => {
            Rows::DeletedDataFileRows(dto::IcebergDeletedDataFileRows {
                data: Some(encode_data_split(rows.data())?),
            })
        }
    };
    Ok(dto::IcebergChangeSplit { rows: Some(rows) })
}

fn required_data(
    raw: Option<&dto::IcebergSplit>,
) -> Result<&dto::IcebergSplit, ConnectorCodecError> {
    raw.ok_or_else(|| {
        codec_error(
            "change_window_split.data",
            ConnectorCodecErrorKind::MissingField,
            "Iceberg change split requires its data file",
        )
    })
}

fn decode_change_split(
    raw: &dto::IcebergChangeSplit,
    split_weight: SplitWeight,
    affinity_key: Option<String>,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<IcebergChangeSplit, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        use dto::iceberg_change_split::Rows;
        match raw.rows.as_ref().ok_or_else(|| {
            codec_error(
                "change_window_split.rows",
                ConnectorCodecErrorKind::MissingField,
                "Iceberg change split requires one row variant",
            )
        })? {
            Rows::AddedRows(rows) => Ok(IcebergChangeSplit::AddedRows(
                {
                    let opaque_arguments = (
                        decode_data_split(
                            required_data(rows.data.as_ref())?,
                            split_weight,
                            affinity_key,
                            context,
                        )?,
                        copy_slice(&rows.restricted_row_ids, context)?,
                    );
                    observe_opaque(context, || {
                        IcebergAddedRows::try_new(opaque_arguments.0, opaque_arguments.1)
                    })?
                }
                .map_err(|error| domain_error("change_window_split.added_rows", error))?,
            )),
            Rows::VisibilityDifference(rows) => Ok(IcebergChangeSplit::VisibilityDifference(
                {
                    let opaque_arguments = (
                        decode_data_split(
                            required_data(rows.data.as_ref())?,
                            split_weight,
                            affinity_key,
                            context,
                        )?,
                        convert_slice(&rows.from_deletes, context, decode_delete)?,
                        convert_slice(&rows.to_deletes, context, decode_delete)?,
                    );
                    observe_opaque(context, || {
                        IcebergVisibilityDifferenceRows::try_new(
                            opaque_arguments.0,
                            opaque_arguments.1,
                            opaque_arguments.2,
                        )
                    })?
                }
                .map_err(|error| {
                    domain_error("change_window_split.visibility_difference", error)
                })?,
            )),
            Rows::DeletedDataFileRows(rows) => Ok(IcebergChangeSplit::DeletedDataFileRows(
                {
                    let opaque_arguments = (decode_data_split(
                        required_data(rows.data.as_ref())?,
                        split_weight,
                        affinity_key,
                        context,
                    )?,);
                    observe_opaque(context, || {
                        IcebergDeletedDataFileRows::try_new(opaque_arguments.0)
                    })?
                }
                .map_err(|error| {
                    domain_error("change_window_split.deleted_data_file_rows", error)
                })?,
            )),
        }
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_manifest(value: &TrinoManifestFile) -> dto::TrinoManifestFile {
    dto::TrinoManifestFile {
        path: value.path().to_string(),
        length: value.length(),
        partition_spec_id: value.partition_spec_id(),
        content: value.content().code(),
        sequence_number: value.sequence_number(),
        min_sequence_number: value.min_sequence_number(),
        added_snapshot_id: value.added_snapshot_id(),
        added_files_count: value.added_files_count(),
        existing_files_count: value.existing_files_count(),
        deleted_files_count: value.deleted_files_count(),
        added_rows_count: value.added_rows_count(),
        existing_rows_count: value.existing_rows_count(),
        deleted_rows_count: value.deleted_rows_count(),
        first_row_id: value.first_row_id(),
        key_metadata: Vec::new(),
    }
}

fn decode_manifest(
    raw: &dto::TrinoManifestFile,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<TrinoManifestFile, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        let content = match raw.content {
            0 => TrinoManifestContent::Data,
            1 => TrinoManifestContent::Deletes,
            _ => {
                return Err(codec_error(
                    "files_split.manifest.content",
                    ConnectorCodecErrorKind::InvalidEnum,
                    "Iceberg manifest content must be data or deletes",
                ));
            }
        };
        {
            let opaque_arguments = (TrinoManifestFileParams {
                path: copy_string(&raw.path, context)?,
                length: raw.length,
                partition_spec_id: raw.partition_spec_id,
                content,
                sequence_number: raw.sequence_number,
                min_sequence_number: raw.min_sequence_number,
                added_snapshot_id: raw.added_snapshot_id,
                added_files_count: raw.added_files_count,
                existing_files_count: raw.existing_files_count,
                deleted_files_count: raw.deleted_files_count,
                added_rows_count: raw.added_rows_count,
                existing_rows_count: raw.existing_rows_count,
                deleted_rows_count: raw.deleted_rows_count,
                first_row_id: raw.first_row_id,
                key_metadata: copy_slice(&raw.key_metadata, context)?,
            },);
            observe_opaque(context, || TrinoManifestFile::try_new(opaque_arguments.0))?
        }
        .map_err(|error| domain_error("files_split.manifest", error))
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn encode_files_split(value: &SystemManifestSplit) -> dto::SystemManifestSplit {
    dto::SystemManifestSplit {
        reference: Some(encode_system_table(value.reference())),
        manifest: Some(encode_manifest(value.manifest())),
    }
}

fn decode_files_split(
    raw: &dto::SystemManifestSplit,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<SystemManifestSplit, ConnectorCodecError> {
    let reference = decode_system_table(
        raw.reference.as_ref().ok_or_else(|| {
            codec_error(
                "manifest_split.reference",
                ConnectorCodecErrorKind::MissingField,
                "Iceberg manifest split requires a frozen reference",
            )
        })?,
        context,
    )?;
    let manifest = decode_manifest(
        raw.manifest.as_ref().ok_or_else(|| {
            codec_error(
                "manifest_split.manifest",
                ConnectorCodecErrorKind::MissingField,
                "Iceberg manifest split requires a manifest",
            )
        })?,
        context,
    )?;
    SystemManifestSplit::try_new(reference, manifest)
        .map_err(|error| domain_error("manifest_split", error))
}

fn encode_split(
    value: &IcebergReadSplit,
) -> Result<dto::IcebergReadSplitPayload, ConnectorCodecError> {
    use dto::iceberg_read_split_payload::Split;
    let split = match value {
        IcebergReadSplit::Data(value) => Split::Data(encode_data_split(value)?),
        IcebergReadSplit::TableChanges(value) => {
            Split::TableChanges(encode_table_changes_split(value))
        }
        IcebergReadSplit::ChangeWindow(value) => Split::ChangeWindow(encode_change_split(value)?),
        IcebergReadSplit::SystemManifest(value) => Split::SystemManifest(encode_files_split(value)),
        IcebergReadSplit::SystemRelation(value) => {
            Split::SystemRelation(dto::SystemRelationSplit {
                reference: Some(encode_system_table(value.reference())),
            })
        }
    };
    Ok(dto::IcebergReadSplitPayload { split: Some(split) })
}

fn decode_split(
    raw: &dto::IcebergReadSplitPayload,
    facts: &novarocks_connector_api::connector::read_stack::ConnectorReadSplitFacts,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<IcebergReadSplit, ConnectorCodecError> {
    // Existing serde/domain/library operations remain opaque inside this boundary.
    context.flush_compile_control()?;
    let result = (|| {
        use dto::iceberg_read_split_payload::Split;
        match raw.split.as_ref().ok_or_else(|| {
            codec_error(
                "iceberg_read_split.split",
                ConnectorCodecErrorKind::MissingField,
                "Iceberg private split payload requires one split",
            )
        })? {
            Split::Data(value) => Ok(IcebergReadSplit::Data(decode_data_split(
                value,
                facts.split_weight(),
                facts
                    .affinity_key()
                    .map(|value| copy_string(value, context))
                    .transpose()?,
                context,
            )?)),
            Split::TableChanges(value) => {
                require_no_affinity(facts, "table_changes_split")?;
                Ok(IcebergReadSplit::TableChanges(decode_table_changes_split(
                    value,
                    facts.split_weight(),
                    context,
                )?))
            }
            Split::ChangeWindow(value) => Ok(IcebergReadSplit::ChangeWindow(decode_change_split(
                value,
                facts.split_weight(),
                facts
                    .affinity_key()
                    .map(|value| copy_string(value, context))
                    .transpose()?,
                context,
            )?)),
            Split::SystemManifest(value) => {
                require_no_affinity(facts, "files_split")?;
                if facts.split_weight() != SplitWeight::STANDARD {
                    return Err(codec_error(
                        "files_split.split_weight",
                        ConnectorCodecErrorKind::InconsistentFields,
                        "Iceberg files split requires standard split weight",
                    ));
                }
                Ok(IcebergReadSplit::SystemManifest(decode_files_split(
                    value, context,
                )?))
            }
            Split::SystemRelation(value) => {
                require_no_affinity(facts, "system_relation_split")?;
                if facts.split_weight() != SplitWeight::STANDARD {
                    return Err(codec_error(
                        "system_relation_split.split_weight",
                        ConnectorCodecErrorKind::InconsistentFields,
                        "Iceberg relation split requires standard split weight",
                    ));
                }
                let reference = decode_system_table(
                    value.reference.as_ref().ok_or_else(|| {
                        codec_error(
                            "system_relation_split.reference",
                            ConnectorCodecErrorKind::MissingField,
                            "Iceberg relation split requires a frozen reference",
                        )
                    })?,
                    context,
                )?;
                Ok(IcebergReadSplit::SystemRelation(
                    SystemRelationSplit::try_new(reference)
                        .map_err(|error| domain_error("system_relation_split", error))?,
                ))
            }
        }
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

fn validate_common_split_facts(
    facts: &novarocks_connector_api::connector::read_stack::ConnectorReadSplitFacts,
) -> Result<(), ConnectorCodecError> {
    if !facts.remotely_accessible() || !facts.addresses().is_empty() {
        return Err(codec_error(
            "iceberg_read_split.facts",
            ConnectorCodecErrorKind::InconsistentFields,
            "Iceberg splits are remotely accessible and name no host addresses",
        ));
    }
    Ok(())
}

fn require_no_affinity(
    facts: &novarocks_connector_api::connector::read_stack::ConnectorReadSplitFacts,
    path: &'static str,
) -> Result<(), ConnectorCodecError> {
    if facts.affinity_key().is_some() {
        return Err(codec_error(
            path,
            ConnectorCodecErrorKind::InconsistentFields,
            "Iceberg split category does not accept an affinity key",
        ));
    }
    Ok(())
}

fn validate_materialized_split_facts(
    split: &IcebergReadSplit,
    facts: &novarocks_connector_api::connector::read_stack::ConnectorReadSplitFacts,
) -> Result<(), ConnectorCodecError> {
    if split.is_remotely_accessible() != facts.remotely_accessible()
        || split.addresses() != facts.addresses()
        || split.affinity_key() != facts.affinity_key()
        || split.split_weight() != facts.split_weight()
        || split.retained_size_in_bytes() != facts.retained_size_in_bytes()
    {
        return Err(codec_error(
            "iceberg_read_split.facts",
            ConnectorCodecErrorKind::InconsistentFields,
            "Iceberg private split disagrees with validated public scheduling facts",
        ));
    }
    Ok(())
}

// Copy codec-owned backing cooperatively for both compilation and Task
// decoding. Only callers without an installed control use a bulk copy.
fn copy_slice<T: Copy>(
    values: &[T],
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<Vec<T>, ConnectorCodecError> {
    if !context.is_compile_observed() {
        return Ok(values.to_vec());
    }
    let mut result = Vec::with_capacity(values.len());
    for value in values {
        result.push(*value);
        context.observe_compile_step()?;
    }
    Ok(result)
}
fn copy_string(
    value: &str,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<String, ConnectorCodecError> {
    if !context.is_compile_observed() {
        return Ok(value.to_owned());
    }
    let mut result = String::with_capacity(value.len());
    for character in value.chars() {
        result.push(character);
        context.observe_compile_step()?;
    }
    Ok(result)
}
fn copy_i32_string_map(
    values: &BTreeMap<i32, String>,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<BTreeMap<i32, String>, ConnectorCodecError> {
    if !context.is_compile_observed() {
        return Ok(values.clone());
    }
    let mut result = BTreeMap::new();
    for (key, value) in values {
        let value = copy_string(value, context)?;
        result.insert(*key, value);
        context.observe_compile_step()?;
    }
    Ok(result)
}
fn copy_string_map(
    values: &BTreeMap<String, String>,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<BTreeMap<String, String>, ConnectorCodecError> {
    if !context.is_compile_observed() {
        return Ok(values.clone());
    }
    let mut result = BTreeMap::new();
    for (key, value) in values {
        let key = copy_string(key, context)?;
        let value = copy_string(value, context)?;
        // The standard BTree comparator/allocator is an opaque library owner.
        context.flush_compile_control()?;
        result.insert(key, value);
        context.observe_compile_step()?;
    }
    Ok(result)
}
fn convert_slice<T, U>(
    values: &[T],
    context: &mut ConnectorDecodeContext<'_>,
    mut convert: impl FnMut(&T, &mut ConnectorDecodeContext<'_>) -> Result<U, ConnectorCodecError>,
) -> Result<Vec<U>, ConnectorCodecError> {
    let mut result = Vec::with_capacity(values.len());
    for value in values {
        result.push(convert(value, context)?);
        context.observe_compile_step()?;
    }
    Ok(result)
}
// Opaque domain/library work is bracketed with the original compile control.
// Its own recursive validation, allocation and comparison are not cooperative.
fn observe_opaque<T>(
    context: &mut ConnectorDecodeContext<'_>,
    operation: impl FnOnce() -> T,
) -> Result<T, ConnectorCodecError> {
    context.flush_compile_control()?;
    let result = operation();
    context.observe_compile_step()?;
    context.flush_compile_control()?;
    Ok(result)
}

fn observe_constructor<T>(
    context: &mut ConnectorDecodeContext<'_>,
    construct: impl FnOnce(
        &mut dyn FnMut() -> Result<(), novarocks_connector_types::ConnectorError>,
    ) -> T,
) -> Result<T, ConnectorCodecError> {
    context.flush_compile_control()?;
    let result = construct(&mut || context.check_read_control());
    // A failed inner check is latched. Return that original typed interruption
    // before projecting any ordinary constructor error.
    context.observe_compile_step()?;
    context.flush_compile_control()?;
    Ok(result)
}

fn decode_read_domain_observed(
    raw: &dto::IcebergReadDomain,
    context: &mut ConnectorDecodeContext<'_>,
    path: &'static str,
) -> Result<Arc<crate::delete_semantics::ReadDomain>, ConnectorCodecError> {
    observe_constructor(context, |check| decode_read_domain_checked(raw, check))?
        .map_err(|error| domain_error(path, error))
}

fn finish_decode<T>(
    result: Result<T, ConnectorCodecError>,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<T, ConnectorCodecError> {
    if result
        .as_ref()
        .is_err_and(|error| error.compile_control_error().is_some())
    {
        return result;
    }
    context.flush_compile_control()?;
    result
}

#[cfg(test)]
mod tests;

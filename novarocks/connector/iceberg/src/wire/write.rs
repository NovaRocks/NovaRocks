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

//! Strict decoding for Iceberg-private writer recipes and commit artifacts.
//!
//! The outer connector codec has already proved connector, catalog generation,
//! category, revision, and payload integrity before these functions run. This
//! module owns the remaining trust boundary: private protobuf structure,
//! bounded allocation, and the field relationships that can be checked before
//! the write domain's `try_new` constructors apply Iceberg semantics.

use std::collections::BTreeSet;
use std::mem::size_of;

use novarocks_connector_api::connector::{ConnectorDecodeContext, ConnectorPayloadRetentionGuard};
use novarocks_connector_types::{
    ConnectorCodecError, ConnectorCodecErrorKind, ConnectorDecodeLimits, ConnectorFieldPath,
};
use prost::Message;

use super::dto;

/// Each tag or packed value consumes at least one byte. Scalar ranges are
/// disjoint. Include the decoded container estimate for every possible item.
pub(crate) fn writer_decode_limits(payload_bytes: usize) -> ConnectorDecodeLimits {
    let input = payload_bytes.max(1);
    ConnectorDecodeLimits::try_new(
        input,
        writer_retained_bytes(input, input),
        input,
        input,
        novarocks_connector_types::MAX_CONNECTOR_CODEC_FIELD_PATH_DEPTH,
    )
    .expect("writer decode limits are non-zero")
}

fn writer_retained_bytes(encoded_len: usize, items: usize) -> usize {
    encoded_len
        .saturating_add(size_of::<dto::IcebergWriterHandle>())
        .saturating_add(items.saturating_mul(size_of::<usize>() * 2))
}

pub(crate) fn decode_writer_handle(
    payload: &[u8],
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<dto::IcebergWriterHandle, ConnectorCodecError> {
    let result = (|| {
        let path = ConnectorFieldPath::root("writer_handle").field("iceberg");
        context.ledger().charge_raw(payload.len())?;
        scan_message(payload, MessageKind::WriterHandle, &path, 1, context, None)?;
        let value = observe_opaque(context, || dto::IcebergWriterHandle::decode(payload))?
            .map_err(|error| invalid(path.clone(), format!("malformed protobuf: {error}")))?;
        validate_writer_handle(&value, &path, context)?;
        let items = context.ledger().items();
        let encoded_len = observe_opaque(context, || value.encoded_len())?;
        context
            .ledger()
            .charge_retained(writer_retained_bytes(encoded_len, items))?;
        Ok(value)
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

/// A fragment admitted by the existing private scanner and wire validator.
///
/// Only this module can construct the value. Shared access preserves the exact
/// validated fields through domain projection; this is not a capacity receipt.
#[derive(Debug)]
pub(crate) struct ValidatedCommitFragmentWire {
    value: dto::IcebergCommitFragment,
    backing_bytes: usize,
    retention: Option<ConnectorPayloadRetentionGuard>,
}

impl ValidatedCommitFragmentWire {
    pub(crate) fn as_dto(&self) -> &dto::IcebergCommitFragment {
        &self.value
    }

    pub(crate) fn backing_bytes(&self) -> usize {
        self.backing_bytes
    }

    pub(crate) fn measure_dto(
        self,
        measure: impl FnOnce(dto::IcebergCommitFragment) -> Option<usize>,
    ) -> Option<usize> {
        let Self {
            value, retention, ..
        } = self;
        let out = measure(value);
        drop(retention);
        out
    }
}

/// The private scanner charges each field tag or packed value once, so the
/// input itself bounds those entries and every scalar byte. Use the same
/// retained-size estimate as the scanner, with the input's maximum entry count.
pub(crate) fn fragment_decode_limits(payload_bytes: usize) -> ConnectorDecodeLimits {
    let input = payload_bytes.max(1);
    ConnectorDecodeLimits::try_new(
        input,
        fragment_retained_bytes(input, input),
        input,
        input,
        64,
    )
    .expect("Iceberg commit fragment decode limits are non-zero")
}

fn fragment_retained_bytes(encoded_len: usize, items: usize) -> usize {
    let container_bytes = items.saturating_mul(size_of::<usize>() * 2);
    encoded_len
        .saturating_add(size_of::<dto::IcebergCommitFragment>())
        .saturating_add(container_bytes)
}

#[cfg(test)]
pub(crate) fn decode_commit_fragment(
    payload: &[u8],
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<ValidatedCommitFragmentWire, ConnectorCodecError> {
    decode_fragment_with_author(payload, context, None)
}

pub(crate) fn decode_fragment_prepaid(
    payload: &[u8],
    context: &mut ConnectorDecodeContext<'_>,
    author: &ConnectorPayloadRetentionGuard,
) -> Result<ValidatedCommitFragmentWire, ConnectorCodecError> {
    decode_fragment_with_author(payload, context, Some(author))
}

#[cfg(test)]
std::thread_local! {
    static PRIVATE_FRAGMENT_PROST_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn private_fragment_prost_calls() -> usize {
    PRIVATE_FRAGMENT_PROST_CALLS.with(std::cell::Cell::get)
}

fn decode_fragment_with_author(
    payload: &[u8],
    context: &mut ConnectorDecodeContext<'_>,
    author: Option<&ConnectorPayloadRetentionGuard>,
) -> Result<ValidatedCommitFragmentWire, ConnectorCodecError> {
    let result = (|| {
        let path = ConnectorFieldPath::root("commit_fragment").field("iceberg");
        context.ledger().charge_raw(payload.len())?;
        let mut layout = FragmentWireLayout {
            author,
            ..FragmentWireLayout::default()
        };
        scan_message(
            payload,
            MessageKind::CommitFragment,
            &path,
            1,
            context,
            Some(&mut layout),
        )?;
        let decode = || {
            #[cfg(test)]
            PRIVATE_FRAGMENT_PROST_CALLS.with(|calls| calls.set(calls.get() + 1));
            dto::IcebergCommitFragment::decode(payload)
        };
        let (decoded, retention) = match author {
            Some(author) => {
                let project = |cause| ConnectorCodecError::from_domain(path.clone(), cause);
                let scratch = (layout.scratch != 0)
                    .then(|| author.reserve_owned_bytes(layout.scratch))
                    .transpose()
                    .map_err(project)?;
                let (decoded, retention) =
                    observe_opaque(context, || author.allocate_owned(layout.backing, decode))?
                        .map_err(project)?
                        .into_parts();
                drop(scratch);
                (decoded, Some(retention))
            }
            None => (observe_opaque(context, decode)?, None),
        };
        let value = decoded
            .map_err(|error| invalid(path.clone(), format!("malformed protobuf: {error}")))?;
        validate_commit_fragment(&value, &path, context)?;
        let encoded_len = observe_opaque(context, || value.encoded_len())?;
        let items = context.ledger().items();
        context
            .ledger()
            .charge_retained(fragment_retained_bytes(encoded_len, items))?;
        Ok(ValidatedCommitFragmentWire {
            value,
            backing_bytes: layout.backing,
            retention,
        })
    })();
    context.observe_compile_step()?;
    finish_decode(result, context)
}

#[derive(Clone, Copy)]
enum MessageKind {
    WriterHandle,
    MutationReadRecipe,
    MutationSnapshot,
    CreationScope,
    WriteTable,
    WriterOutput,
    DataRecipe,
    SortKey,
    EqualityRecipe,
    EqualityColumn,
    Partition,
    PartitionDescriptor,
    PartitionValue,
    ContentRange,
    Metrics,
    ColumnStats,
    CommitFragment,
    CreationReceipt,
    CreationWriter,
    FinalDeleteEffect,
    DeleteTargetLocator,
    RemoveDataFile,
    DataFile,
    PositionDeleteFile,
    DeletionVector,
    EqualityDeleteFile,
    MergedDeleteReference,
    DeletionVectorReference,
}

#[derive(Clone, Copy)]
enum FieldKind {
    Varint,
    U32,
    Text,
    Bytes,
    Message(MessageKind),
    PackedVarint,
    MapI32Varint,
    MapI32Bytes,
}

#[derive(Clone, Copy)]
struct FieldRule {
    kind: FieldKind,
    repeated: bool,
    exclusive_group: u8,
}

impl FieldRule {
    const fn singular(kind: FieldKind) -> Self {
        Self {
            kind,
            repeated: false,
            exclusive_group: 0,
        }
    }

    const fn repeated(kind: FieldKind) -> Self {
        Self {
            kind,
            repeated: true,
            exclusive_group: 0,
        }
    }

    const fn oneof(kind: FieldKind) -> Self {
        Self {
            kind,
            repeated: false,
            exclusive_group: 1,
        }
    }

    const fn wire(self) -> u8 {
        match self.kind {
            FieldKind::Varint | FieldKind::U32 => 0,
            FieldKind::Text
            | FieldKind::Bytes
            | FieldKind::Message(_)
            | FieldKind::PackedVarint
            | FieldKind::MapI32Varint
            | FieldKind::MapI32Bytes => 2,
        }
    }
}

fn field_rule(message: MessageKind, field: u32) -> Option<FieldRule> {
    use FieldKind as F;
    use MessageKind as M;
    let singular = FieldRule::singular;
    let repeated = FieldRule::repeated;
    match (message, field) {
        (M::WriterHandle, 1) => Some(singular(F::Varint)),
        (M::WriterHandle, 2) => Some(singular(F::Message(M::WriteTable))),
        (M::WriterHandle, 3) => Some(singular(F::Message(M::WriterOutput))),
        (M::WriterHandle, 4) => Some(singular(F::Message(M::DataRecipe))),
        (M::WriterHandle, 6) => Some(singular(F::Message(M::EqualityRecipe))),
        (M::WriterHandle, 7) => Some(singular(F::Message(M::MutationReadRecipe))),
        (M::WriterHandle, 8) => Some(singular(F::Message(M::CreationScope))),
        (M::WriterHandle, 9 | 11) => Some(singular(F::Bytes)),
        (M::CreationScope, 1..=3) => Some(singular(F::Bytes)),
        (M::MutationReadRecipe, 1 | 2) => Some(singular(F::Text)),
        (M::MutationReadRecipe, 3) => Some(singular(F::Message(M::MutationSnapshot))),
        (M::MutationSnapshot, 1) => Some(singular(F::Text)),
        (M::MutationSnapshot, 2) => Some(singular(F::Varint)),

        (M::WriteTable, 1..=6) => Some(singular(F::Text)),
        (M::WriteTable, 7..=11) => Some(singular(F::Varint)),
        (M::WriterOutput, 1..=4) => Some(singular(F::Varint)),
        (M::WriterOutput, 5) => Some(singular(F::U32)),
        (M::DataRecipe, 1) => Some(singular(F::Text)),
        (M::DataRecipe, 2..=4) => Some(repeated(F::Text)),
        (M::DataRecipe, 5) => Some(singular(F::Varint)),
        (M::DataRecipe, 6) => Some(singular(F::Bytes)),
        (M::DataRecipe, 7) => Some(repeated(F::PackedVarint)),
        (M::DataRecipe, 8) => Some(repeated(F::Message(M::SortKey))),
        (M::DataRecipe, 9 | 11 | 12) => Some(singular(F::Varint)),
        (M::DataRecipe, 10) => Some(repeated(F::Text)),
        (M::SortKey, 1 | 3 | 4) => Some(singular(F::Varint)),
        (M::SortKey, 2) => Some(repeated(F::PackedVarint)),

        (M::EqualityRecipe, 1) => Some(repeated(F::Message(M::EqualityColumn))),
        (M::EqualityRecipe, 2) => Some(singular(F::Text)),
        (M::EqualityColumn, 1) => Some(singular(F::Text)),
        (M::EqualityColumn, 2) => Some(singular(F::Varint)),

        (M::Partition, 1..=2) => Some(singular(F::Text)),
        (M::Partition, 3) => Some(singular(F::Varint)),
        (M::Partition, 4) => Some(singular(F::Message(M::PartitionDescriptor))),
        (M::PartitionDescriptor, 1) => Some(repeated(F::Message(M::PartitionValue))),
        (M::PartitionValue, 1) => Some(singular(F::Varint)),
        (M::PartitionValue, 2) => Some(singular(F::Bytes)),
        (M::ContentRange, 1..=2) => Some(singular(F::Varint)),
        (M::Metrics, 1..=2) => Some(singular(F::Varint)),
        (M::Metrics, 3) => Some(repeated(F::PackedVarint)),
        (M::Metrics, 4) => Some(singular(F::Message(M::ColumnStats))),
        (M::ColumnStats, 1..=4) => Some(repeated(F::MapI32Varint)),
        (M::ColumnStats, 5..=6) => Some(repeated(F::MapI32Bytes)),

        (M::CommitFragment, 1) => Some(FieldRule::oneof(F::Message(M::DataFile))),
        (M::CommitFragment, 2) => Some(FieldRule::oneof(F::Message(M::PositionDeleteFile))),
        (M::CommitFragment, 3) => Some(FieldRule::oneof(F::Message(M::DeletionVector))),
        (M::CommitFragment, 4) => Some(FieldRule::oneof(F::Message(M::EqualityDeleteFile))),
        (M::CommitFragment, 5) => Some(FieldRule::oneof(F::Message(M::FinalDeleteEffect))),
        (M::CommitFragment, 6) => Some(singular(F::Message(M::CreationReceipt))),
        (M::CreationReceipt, 1 | 2 | 4) => Some(singular(F::Bytes)),
        (M::CreationReceipt, 3) => Some(singular(F::Varint)),
        (M::CreationReceipt, 5) => Some(singular(F::Message(M::CreationWriter))),
        (M::CreationWriter, 1 | 3) => Some(singular(F::Bytes)),
        (M::CreationWriter, 2 | 4 | 5) => Some(singular(F::Varint)),
        (M::FinalDeleteEffect, 1) => Some(singular(F::Message(M::DeleteTargetLocator))),
        (M::FinalDeleteEffect, 2) => Some(singular(F::Varint)),
        (M::FinalDeleteEffect, 3) => Some(FieldRule::oneof(F::Message(M::RemoveDataFile))),
        (M::FinalDeleteEffect, 4) => Some(FieldRule::oneof(F::Message(M::DeletionVector))),
        (M::DeleteTargetLocator, 1 | 2 | 6) => Some(singular(F::Text)),
        (M::DeleteTargetLocator, 3..=5 | 7) => Some(singular(F::Varint)),
        (M::RemoveDataFile, 1) => Some(repeated(F::Message(M::MergedDeleteReference))),
        (M::RemoveDataFile, 2) => Some(singular(F::Message(M::Partition))),
        (M::DataFile, 1) => Some(singular(F::Text)),
        (M::DataFile, 2) => Some(singular(F::Varint)),
        (M::DataFile, 3) => Some(singular(F::Message(M::Partition))),
        (M::DataFile, 4) => Some(singular(F::Message(M::Metrics))),
        (M::DataFile, 5 | 6) => Some(singular(F::Varint)),
        (M::PositionDeleteFile, 1) | (M::PositionDeleteFile, 4) => Some(singular(F::Text)),
        (M::PositionDeleteFile, 2) => Some(singular(F::Message(M::Partition))),
        (M::PositionDeleteFile, 3) => Some(singular(F::Message(M::Metrics))),
        (M::PositionDeleteFile, 5) => Some(repeated(F::Message(M::MergedDeleteReference))),
        (M::DeletionVector, 1) | (M::DeletionVector, 4) => Some(singular(F::Text)),
        (M::DeletionVector, 2) => Some(singular(F::Message(M::Partition))),
        (M::DeletionVector, 3) => Some(singular(F::Message(M::Metrics))),
        (M::DeletionVector, 5) => Some(singular(F::Message(M::ContentRange))),
        (M::DeletionVector, 6) => Some(singular(F::Varint)),
        (M::DeletionVector, 7) => Some(repeated(F::Message(M::MergedDeleteReference))),
        (M::MergedDeleteReference, 1) => Some(FieldRule::oneof(F::Text)),
        (M::MergedDeleteReference, 2) => {
            Some(FieldRule::oneof(F::Message(M::DeletionVectorReference)))
        }
        (M::DeletionVectorReference, 1 | 4) => Some(singular(F::Text)),
        (M::DeletionVectorReference, 2 | 3) => Some(singular(F::Varint)),
        (M::EqualityDeleteFile, 1) => Some(singular(F::Text)),
        (M::EqualityDeleteFile, 2) => Some(singular(F::Message(M::Partition))),
        (M::EqualityDeleteFile, 3) => Some(singular(F::Message(M::Metrics))),
        (M::EqualityDeleteFile, 4) => Some(repeated(F::PackedVarint)),
        _ => None,
    }
}

/// Decoded field payloads and the largest simultaneous copy.
/// Nested message values are inline except for the configured final-delete box.
#[derive(Default)]
struct FragmentWireLayout<'a> {
    author: Option<&'a ConnectorPayloadRetentionGuard>,
    backing: usize,
    scratch: usize,
}

impl FragmentWireLayout<'_> {
    fn add(&mut self, bytes: usize, path: &ConnectorFieldPath) -> Result<(), ConnectorCodecError> {
        self.backing = self.backing.checked_add(bytes).ok_or_else(|| {
            capacity(
                path.clone(),
                "Iceberg private fragment decode layout overflows",
            )
        })?;
        Ok(())
    }

    fn scalar(
        &mut self,
        bytes: usize,
        needs_prost_copy: bool,
        path: &ConnectorFieldPath,
    ) -> Result<(), ConnectorCodecError> {
        if bytes == 0 {
            return Ok(());
        }
        // Prost reserves the payload into an empty Vec<u8> or String.
        self.add(bytes, path)?;
        if needs_prost_copy {
            // Prost bytes::merge stages a Bytes copy from &[u8], unlike
            // strings, whose merge path copies directly into the String.
            self.scratch = self.scratch.max(bytes);
        }
        Ok(())
    }

    fn repeated<T>(
        &mut self,
        count: usize,
        path: &ConnectorFieldPath,
    ) -> Result<(), ConnectorCodecError> {
        // All repeated occurrences are present in the validated frame.
        let bytes = std::alloc::Layout::array::<T>(count)
            .map_err(|_| capacity_error(path))?
            .size();
        self.add(bytes, path)
    }

    fn map<V>(
        &mut self,
        count: usize,
        path: &ConnectorFieldPath,
    ) -> Result<(), ConnectorCodecError> {
        let bytes = std::alloc::Layout::array::<(i32, V)>(count)
            .map_err(|_| capacity_error(path))?
            .size();
        self.add(bytes, path)
    }

    fn containers(
        &mut self,
        message: MessageKind,
        counts: [usize; u16::BITS as usize],
        path: &ConnectorFieldPath,
    ) -> Result<(), ConnectorCodecError> {
        use MessageKind as M;
        for (field, count) in counts
            .into_iter()
            .enumerate()
            .filter(|(_, count)| *count != 0)
        {
            match (message, field) {
                (M::PartitionDescriptor, 1) => {
                    self.repeated::<dto::IcebergPartitionValueDescriptor>(count, path)?
                }
                (M::RemoveDataFile, 1) | (M::PositionDeleteFile, 5) | (M::DeletionVector, 7) => {
                    self.repeated::<dto::IcebergMergedDeleteReference>(count, path)?
                }
                (M::Metrics, 3) => self.repeated::<i64>(count, path)?,
                (M::EqualityDeleteFile, 4) => self.repeated::<i32>(count, path)?,
                (M::ColumnStats, 1..=4) => self.map::<i64>(count, path)?,
                (M::ColumnStats, 5..=6) => self.map::<Vec<u8>>(count, path)?,
                _ => unreachable!("all private fragment container fields have a layout"),
            }
        }
        Ok(())
    }
}

fn capacity_error(path: &ConnectorFieldPath) -> ConnectorCodecError {
    capacity(
        path.clone(),
        "Iceberg private fragment decode layout overflows",
    )
}

fn reserve_map_key_scan(
    mut input: &[u8],
    path: &ConnectorFieldPath,
    context: &mut ConnectorDecodeContext<'_>,
    author: &ConnectorPayloadRetentionGuard,
) -> Result<Option<ConnectorPayloadRetentionGuard>, ConnectorCodecError> {
    // ColumnStats consists solely of length-delimited map occurrences.
    // Count their outer frames without copying any values. The main scanner
    // checks field identities, keys, types and scalar values in original order.
    let mut entries = 0usize;
    while !input.is_empty() {
        let key = read_varint(&mut input, path, context)?;
        if key & 7 != 2 {
            break;
        }
        read_length_delimited(&mut input, path, context)?;
        entries += 1;
    }
    if entries == 0 {
        return Ok(None);
    }
    let bytes = std::alloc::Layout::array::<(u32, u64)>(entries)
        .map_err(|_| capacity_error(path))?
        .size();
    author
        .reserve_owned_bytes(bytes)
        .map(Some)
        .map_err(|error| ConnectorCodecError::from_domain(path.clone(), error))
}

fn scan_message(
    mut input: &[u8],
    message: MessageKind,
    path: &ConnectorFieldPath,
    depth: usize,
    context: &mut ConnectorDecodeContext<'_>,
    mut layout: Option<&mut FragmentWireLayout<'_>>,
) -> Result<(), ConnectorCodecError> {
    context.ledger().check_depth(depth)?;
    let mut seen = 0_u16;
    let mut oneof_seen = false;
    let _map_key_scan = if matches!(message, MessageKind::ColumnStats) {
        layout
            .as_ref()
            .and_then(|layout| layout.author)
            .map(|author| reserve_map_key_scan(input, path, context, author))
            .transpose()?
            .flatten()
    } else {
        None
    };
    let mut map_keys = BTreeSet::new();
    // Match the field number space represented by the seen bitset.
    let mut counts = [0usize; u16::BITS as usize];
    while !input.is_empty() {
        let key = read_varint(&mut input, path, context)?;
        let field = u32::try_from(key >> 3)
            .map_err(|_| invalid(path.clone(), "protobuf field number is out of range"))?;
        if field == 0 {
            return Err(invalid(path.clone(), "protobuf field zero is invalid"));
        }
        let wire = (key & 7) as u8;
        context.observe_compile_step()?;
        let rule = field_rule(message, field).ok_or_else(|| {
            error(
                path.field(format!("field_{field}")),
                ConnectorCodecErrorKind::UnknownField,
                "unknown Iceberg private write field",
            )
        })?;
        let field_path = path.field(format!("field_{field}"));
        if wire != rule.wire() {
            return Err(invalid(
                field_path,
                "Iceberg private write field has the wrong protobuf wire type",
            ));
        }
        let field_bit = 1_u16 << field;
        if !rule.repeated && seen & field_bit != 0 {
            return Err(error(
                field_path,
                ConnectorCodecErrorKind::DuplicateField,
                "Iceberg private singular field appears more than once",
            ));
        }
        seen |= field_bit;
        if rule.exclusive_group != 0 && std::mem::replace(&mut oneof_seen, true) {
            return Err(error(
                field_path,
                ConnectorCodecErrorKind::DuplicateField,
                "Iceberg private oneof contains more than one value",
            ));
        }
        context.ledger().charge_items(1)?;
        match rule.kind {
            FieldKind::Varint => {
                read_varint(&mut input, &field_path, context)?;
            }
            FieldKind::U32 => {
                let value = read_varint(&mut input, &field_path, context)?;
                u32::try_from(value)
                    .map_err(|_| invalid(field_path, "protobuf unsigned integer exceeds u32"))?;
            }
            FieldKind::Text | FieldKind::Bytes | FieldKind::PackedVarint => {
                let value = read_length_delimited(&mut input, &field_path, context)?;
                context.ledger().charge_scalar(value.len())?;
                if matches!(rule.kind, FieldKind::PackedVarint) {
                    let mut packed = value;
                    while !packed.is_empty() {
                        let item = read_varint(&mut packed, &field_path, context)?;
                        if matches!((message, field), (MessageKind::SortKey, 2)) {
                            u32::try_from(item).map_err(|_| {
                                invalid(field_path.clone(), "Iceberg sort slot exceeds u32")
                            })?;
                        }
                        context.ledger().charge_items(1)?;
                        context.observe_compile_step()?;
                        counts[field as usize] += 1;
                    }
                } else if let Some(layout) = layout.as_deref_mut() {
                    layout.scalar(
                        value.len(),
                        matches!(rule.kind, FieldKind::Bytes),
                        &field_path,
                    )?;
                }
            }
            FieldKind::Message(nested) => {
                let value = read_length_delimited(&mut input, &field_path, context)?;
                if let Some(layout) = layout.as_deref_mut()
                    && matches!((message, field), (MessageKind::FinalDeleteEffect, 4))
                {
                    layout.add(size_of::<dto::IcebergDeletionVectorArtifact>(), &field_path)?;
                }
                scan_message(
                    value,
                    nested,
                    &field_path,
                    depth + 1,
                    context,
                    layout.as_deref_mut(),
                )?;
                if rule.repeated {
                    counts[field as usize] += 1;
                }
            }
            FieldKind::MapI32Varint | FieldKind::MapI32Bytes => {
                let value = read_length_delimited(&mut input, &field_path, context)?;
                let kind = if matches!(rule.kind, FieldKind::MapI32Bytes) {
                    MapValue::Bytes
                } else {
                    MapValue::Varint
                };
                let (map_key, scalar) =
                    scan_map_entry(value, kind, &field_path, depth + 1, context)?;
                context.flush_compile_control()?;
                let duplicate = !map_keys.insert((field, map_key));
                context.observe_compile_step()?;
                if duplicate {
                    return Err(error(
                        field_path,
                        ConnectorCodecErrorKind::DuplicateField,
                        "Iceberg private map contains a duplicate key",
                    ));
                }
                if let Some(layout) = layout.as_deref_mut() {
                    layout.scalar(scalar, true, &field_path)?;
                }
                counts[field as usize] += 1;
            }
        }
    }
    if let Some(layout) = layout {
        layout.containers(message, counts, path)?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum MapValue {
    Varint,
    Bytes,
}

fn scan_map_entry(
    mut input: &[u8],
    value_kind: MapValue,
    path: &ConnectorFieldPath,
    depth: usize,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<(u64, usize), ConnectorCodecError> {
    context.ledger().check_depth(depth)?;
    let mut key = None;
    let mut value_seen = false;
    let mut scalar = 0;
    while !input.is_empty() {
        let raw_key = read_varint(&mut input, path, context)?;
        let field = (raw_key >> 3) as u32;
        let wire = (raw_key & 7) as u8;
        context.observe_compile_step()?;
        context.ledger().charge_items(1)?;
        match field {
            1 if key.is_none() => {
                if wire != 0 {
                    return Err(invalid(
                        path.field("key"),
                        "map key has the wrong wire type",
                    ));
                }
                key = Some(read_varint(&mut input, &path.field("key"), context)?);
            }
            1 => {
                return Err(error(
                    path.field("key"),
                    ConnectorCodecErrorKind::DuplicateField,
                    "map key appears more than once",
                ));
            }
            2 if !value_seen => {
                value_seen = true;
                match value_kind {
                    MapValue::Varint => {
                        if wire != 0 {
                            return Err(invalid(
                                path.field("value"),
                                "map value has the wrong wire type",
                            ));
                        }
                        read_varint(&mut input, &path.field("value"), context)?;
                    }
                    MapValue::Bytes => {
                        if wire != 2 {
                            return Err(invalid(
                                path.field("value"),
                                "map value has the wrong wire type",
                            ));
                        }
                        let value =
                            read_length_delimited(&mut input, &path.field("value"), context)?;
                        context.ledger().charge_scalar(value.len())?;
                        scalar = value.len();
                    }
                }
            }
            2 => {
                return Err(error(
                    path.field("value"),
                    ConnectorCodecErrorKind::DuplicateField,
                    "map value appears more than once",
                ));
            }
            _ => {
                return Err(error(
                    path.field(format!("field_{field}")),
                    ConnectorCodecErrorKind::UnknownField,
                    "unknown Iceberg private map-entry field",
                ));
            }
        }
    }
    // Prost omits a default zero map key in canonical bytes.
    Ok((key.unwrap_or_default(), scalar))
}

fn read_length_delimited<'a>(
    input: &mut &'a [u8],
    path: &ConnectorFieldPath,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<&'a [u8], ConnectorCodecError> {
    let length = usize::try_from(read_varint(input, path, context)?)
        .map_err(|_| invalid(path.clone(), "protobuf length is out of range"))?;
    if input.len() < length {
        return Err(invalid(path.clone(), "truncated length-delimited field"));
    }
    let (value, rest) = input.split_at(length);
    *input = rest;
    context.observe_compile_step()?;
    Ok(value)
}

fn read_varint(
    input: &mut &[u8],
    path: &ConnectorFieldPath,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<u64, ConnectorCodecError> {
    let mut value = 0u64;
    for shift in (0..70).step_by(7) {
        let (&byte, rest) = input
            .split_first()
            .ok_or_else(|| invalid(path.clone(), "truncated protobuf varint"))?;
        *input = rest;
        let overflow = shift == 63 && byte > 1;
        if !overflow {
            value |= u64::from(byte & 0x7f) << shift;
        }
        context.observe_compile_step()?;
        if overflow {
            return Err(invalid(path.clone(), "protobuf varint overflow"));
        }
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(invalid(path.clone(), "protobuf varint overflow"))
}

fn validate_writer_handle(
    handle: &dto::IcebergWriterHandle,
    path: &ConnectorFieldPath,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<(), ConnectorCodecError> {
    let result = (|| {
        let branch = named_branch(handle.branch, path.field("branch"))?;
        validate_table(handle.table.as_ref(), path.field("table"), context)?;
        validate_output(handle.output.as_ref(), path.field("output"), context)?;
        if let Some(scope) = &handle.creation_scope {
            let field = path.field("creation_scope");
            require_exact_bytes::<16>(&scope.session_id, field.field("session_id"))?;
            require_exact_bytes::<16>(&scope.step_id, field.field("step_id"))?;
            require_exact_bytes::<32>(&scope.endpoint_digest, field.field("endpoint_digest"))?;
        }
        if let Some(group) = &handle.position_group_id {
            require_exact_bytes::<32>(group, path.field("position_group_id"))?;
        }
        let expects_group =
            handle.mutation_read.is_some() && branch == dto::IcebergWriteBranch::DeletionVector;
        if expects_group != handle.position_group_id.is_some() {
            return Err(inconsistent(
                path.field("position_group_id"),
                "group must belong to a fixed position materializer",
            ));
        }
        if let Some(recipe) = &handle.mutation_read {
            let field = path.field("mutation_read");
            if !matches!(
                branch,
                dto::IcebergWriteBranch::PositionDelete | dto::IcebergWriteBranch::DeletionVector
            ) {
                return Err(inconsistent(
                    field,
                    "fixed mutation input conflicts with the writer branch",
                ));
            }
            required_text(&recipe.metadata_location, field.field("metadata_location"))?;
            if recipe.metadata_identity.len() != 71 {
                return Err(invalid(
                    field.field("metadata_identity"),
                    "invalid metadata digest length",
                ));
            }
            if let Some(snapshot) = &recipe.snapshot {
                required_text(
                    &snapshot.manifest_list,
                    field.field("snapshot").field("manifest_list"),
                )?;
                nonnegative(
                    i64::from(snapshot.schema_id),
                    field.field("snapshot").field("schema_id"),
                )?;
            }
            context.observe_compile_step()?;
        }
        match branch {
            dto::IcebergWriteBranch::Data => {
                let recipe = handle.data.as_ref().ok_or_else(|| {
                    inconsistent(path.field("data"), "data branch requires a recipe")
                })?;
                validate_data_recipe(recipe, path.field("data"), context)?;
                if handle.equality.is_some() {
                    return Err(inconsistent(
                        path.clone(),
                        "data branch cannot carry delete recipes",
                    ));
                }
            }
            dto::IcebergWriteBranch::PositionDelete | dto::IcebergWriteBranch::DeletionVector => {
                if handle.data.is_some()
                    || handle.equality.is_some()
                    || handle.mutation_read.is_none()
                {
                    return Err(inconsistent(
                        path.clone(),
                        "position writer requires a fixed mutation input recipe",
                    ));
                }
            }
            dto::IcebergWriteBranch::EqualityDelete => {
                if handle.data.is_some() {
                    return Err(inconsistent(
                        path.clone(),
                        "equality-delete branch cannot carry a data recipe",
                    ));
                }
                validate_equality_recipe(
                    handle.equality.as_ref().ok_or_else(|| {
                        inconsistent(
                            path.field("equality"),
                            "equality-delete branch requires a recipe",
                        )
                    })?,
                    path.field("equality"),
                    context,
                )?;
            }
            dto::IcebergWriteBranch::Unspecified => unreachable!(),
        }
        Ok(())
    })();
    context.observe_compile_step()?;
    result
}

fn validate_table(
    table: Option<&dto::IcebergWriteTableFacts>,
    path: ConnectorFieldPath,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<(), ConnectorCodecError> {
    let result = (|| {
        let table =
            table.ok_or_else(|| missing(path.clone(), "writer handle requires table facts"))?;
        for (field, value) in [
            ("table_uuid", table.table_uuid.as_str()),
            ("namespace", table.namespace.as_str()),
            ("table_name", table.table_name.as_str()),
            ("table_location", table.table_location.as_str()),
            ("data_location", table.data_location.as_str()),
            ("target_ref", table.target_ref.as_str()),
        ] {
            required_text(value, path.field(field))?;

            context.observe_compile_step()?;
        }
        nonnegative(
            table.base_sequence_number,
            path.field("base_sequence_number"),
        )?;
        nonnegative(i64::from(table.schema_id), path.field("schema_id"))?;
        nonnegative(
            i64::from(table.default_partition_spec_id),
            path.field("default_partition_spec_id"),
        )?;
        if !(1..=3).contains(&table.format_version) {
            return Err(invalid(
                path.field("format_version"),
                "Iceberg format version must be in 1..=3",
            ));
        }
        Ok(())
    })();
    context.observe_compile_step()?;
    result
}

fn validate_output(
    output: Option<&dto::IcebergWriterOutput>,
    path: ConnectorFieldPath,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<(), ConnectorCodecError> {
    let result = (|| {
        let output =
            output.ok_or_else(|| missing(path.clone(), "writer handle requires output facts"))?;
        named_file_format(output.file_format, path.field("file_format"))?;
        match dto::IcebergCompression::try_from(output.compression) {
            Ok(dto::IcebergCompression::Unspecified) | Err(_) => {
                return Err(invalid_enum(
                    path.field("compression"),
                    "compression must be named",
                ));
            }
            _ => {}
        }
        if output.parquet_row_group_size_bytes == 0 {
            return Err(invalid(
                path.field("parquet_row_group_size_bytes"),
                "Parquet row group size must be positive",
            ));
        }
        if output.target_file_size_bytes == 0 {
            return Err(invalid(
                path.field("target_file_size_bytes"),
                "target file size must be positive",
            ));
        }
        if output.max_partitions_per_writer == 0 {
            return Err(invalid(
                path.field("max_partitions_per_writer"),
                "maximum open partitions must be positive",
            ));
        }
        Ok(())
    })();
    context.observe_compile_step()?;
    result
}

fn validate_data_recipe(
    recipe: &dto::IcebergDataBranchRecipe,
    path: ConnectorFieldPath,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<(), ConnectorCodecError> {
    let result = (|| {
        require_exact_bytes::<32>(
            &recipe.write_input_identity,
            path.field("write_input_identity"),
        )?;
        context.observe_compile_step()?;
        if let Some(schema) = &recipe.target_schema_json {
            required_text(schema, path.field("target_schema_json"))?;
        }
        if recipe.sort_order_id < 0
            || (recipe.sort_order_id != 0 && recipe.sort_keys.is_empty())
            || (!recipe.sort_keys.is_empty() && !recipe.aggregate_state_sort_fields.is_empty())
        {
            return Err(invalid(
                path.field("sort_order_id"),
                "invalid Iceberg file sort order",
            ));
        }
        for (ordinal, key) in recipe.sort_keys.iter().enumerate() {
            context.observe_compile_step()?;
            if key.field_id <= 0 || key.path.is_empty() {
                return Err(invalid(
                    path.field("sort_keys").index(ordinal),
                    "invalid Iceberg file sort key",
                ));
            }
        }
        for (ordinal, name) in recipe.bloom_columns.iter().enumerate() {
            context.observe_compile_step()?;
            required_text(name, path.field("bloom_columns").index(ordinal))?;
        }
        for (ordinal, field) in recipe.aggregate_state_sort_fields.iter().enumerate() {
            context.observe_compile_step()?;
            if *field <= 0 {
                return Err(invalid(
                    path.field("aggregate_state_sort_fields").index(ordinal),
                    "aggregate state sort field id must be positive",
                ));
            }
        }
        if recipe.partition_source_column_names.len() != recipe.partition_column_names.len()
            || recipe.partition_column_names.len() != recipe.transform_exprs.len()
        {
            return Err(inconsistent(
                path.clone(),
                "partition sources, names, and transforms must be parallel",
            ));
        }
        for (index, value) in recipe
            .partition_source_column_names
            .iter()
            .chain(&recipe.partition_column_names)
            .enumerate()
        {
            required_text(value, path.field("partition_columns").index(index))?;

            context.observe_compile_step()?;
        }
        for (index, value) in recipe.transform_exprs.iter().enumerate() {
            required_text(value, path.field("transform_exprs").index(index))?;

            context.observe_compile_step()?;
        }
        Ok(())
    })();
    context.observe_compile_step()?;
    result
}

fn validate_equality_recipe(
    recipe: &dto::IcebergEqualityDeleteRecipe,
    path: ConnectorFieldPath,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<(), ConnectorCodecError> {
    let result = (|| {
        required_text(&recipe.field_schema_json, path.field("field_schema_json"))?;
        if recipe.columns.is_empty() {
            return Err(inconsistent(
                path.field("columns"),
                "equality key cannot be empty",
            ));
        }
        let mut ids = BTreeSet::new();
        for (index, column) in recipe.columns.iter().enumerate() {
            let column_path = path.field("columns").index(index);
            required_text(&column.name, column_path.field("name"))?;
            nonnegative(i64::from(column.field_id), column_path.field("field_id"))?;
            if !ids.insert(column.field_id) {
                return Err(inconsistent(
                    column_path.field("field_id"),
                    "equality field ids must be unique",
                ));
            }

            context.observe_compile_step()?;
        }
        Ok(())
    })();
    context.observe_compile_step()?;
    result
}

pub(crate) fn require_exact_bytes<const N: usize>(
    value: &[u8],
    path: ConnectorFieldPath,
) -> Result<[u8; N], ConnectorCodecError> {
    value
        .try_into()
        .map_err(|_| invalid(path, format!("expected exactly {N} bytes")))
}

fn validate_commit_fragment(
    fragment: &dto::IcebergCommitFragment,
    path: &ConnectorFieldPath,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<(), ConnectorCodecError> {
    let result = (|| {
        let artifact = fragment
            .artifact
            .as_ref()
            .ok_or_else(|| missing(path.clone(), "commit fragment requires one artifact"))?;
        if let Some(creation) = &fragment.creation {
            let field = path.field("creation");
            require_exact_bytes::<32>(&creation.identity, field.field("identity"))?;
            require_exact_bytes::<32>(&creation.content_sha256, field.field("content_sha256"))?;
            let physical = creation.physical.as_ref().ok_or_else(|| {
                missing(
                    field.field("physical"),
                    "creation receipt requires its physical writer",
                )
            })?;
            require_exact_bytes::<16>(
                &physical.execution_query_id,
                field.field("physical").field("execution_query_id"),
            )?;
            require_exact_bytes::<16>(
                &physical.task_key,
                field.field("physical").field("task_key"),
            )?;
        }
        match artifact {
            dto::iceberg_commit_fragment::Artifact::FinalDelete(effect) => {
                validate_final_delete(
                    effect,
                    fragment.creation.is_some(),
                    path.field("final_delete"),
                    context,
                )?;
            }
            dto::iceberg_commit_fragment::Artifact::DataFile(file) => {
                required_text(&file.path, path.field("data_file").field("path"))?;
                named_file_format(
                    file.file_format,
                    path.field("data_file").field("file_format"),
                )?;
                validate_partition(
                    file.partition.as_ref(),
                    path.field("data_file").field("partition"),
                    context,
                )?;
                validate_metrics(
                    file.metrics.as_ref(),
                    path.field("data_file").field("metrics"),
                    context,
                )?;
                if file.sort_order_id < 0 {
                    return Err(invalid(
                        path.field("data_file").field("sort_order_id"),
                        "negative Iceberg sort order id",
                    ));
                }
                if file.first_row_id.is_some_and(|value| value < 0) {
                    return Err(invalid(
                        path.field("data_file").field("first_row_id"),
                        "first row id must be nonnegative",
                    ));
                }
            }
            dto::iceberg_commit_fragment::Artifact::PositionDeleteFile(file) => {
                let base = path.field("position_delete_file");
                validate_delete_artifact_common(
                    &file.path,
                    file.partition.as_ref(),
                    file.metrics.as_ref(),
                    &file.referenced_data_file,
                    &file.merged_old_references,
                    base,
                    context,
                )?;
            }
            dto::iceberg_commit_fragment::Artifact::DeletionVector(file) => {
                validate_deletion_vector(file, path.field("deletion_vector"), context)?;
            }
            dto::iceberg_commit_fragment::Artifact::EqualityDeleteFile(file) => {
                let base = path.field("equality_delete_file");
                required_text(&file.path, base.field("path"))?;
                validate_partition(file.partition.as_ref(), base.field("partition"), context)?;
                validate_metrics(file.metrics.as_ref(), base.field("metrics"), context)?;
                if file.equality_field_ids.is_empty()
                    || any_observed(file.equality_field_ids.iter(), context, |value| *value < 0)?
                    || any_observed(file.equality_field_ids.windows(2), context, |pair| {
                        pair[0] >= pair[1]
                    })?
                {
                    return Err(inconsistent(
                        base.field("equality_field_ids"),
                        "equality field ids must be nonempty, sorted, unique, and nonnegative",
                    ));
                }
            }
        }
        Ok(())
    })();
    context.observe_compile_step()?;
    result
}

fn validate_deletion_vector(
    file: &dto::IcebergDeletionVectorArtifact,
    base: ConnectorFieldPath,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<(), ConnectorCodecError> {
    validate_delete_artifact_common(
        &file.path,
        file.partition.as_ref(),
        file.metrics.as_ref(),
        &file.referenced_data_file,
        &file.merged_old_references,
        base.clone(),
        context,
    )?;
    validate_content_range(
        file.content_range.as_ref().ok_or_else(|| {
            missing(
                base.field("content_range"),
                "deletion vector requires a range",
            )
        })?,
        base.field("content_range"),
        context,
    )
}

fn validate_final_delete(
    effect: &dto::IcebergFinalDeleteEffect,
    created: bool,
    path: ConnectorFieldPath,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<(), ConnectorCodecError> {
    use dto::iceberg_final_delete_effect::Effect;
    let target = effect
        .target
        .as_ref()
        .ok_or_else(|| missing(path.field("target"), "final delete requires its target"))?;
    for (name, value) in [
        ("manifest_list", target.manifest_list.as_str()),
        ("manifest_path", target.manifest_path.as_str()),
        ("data_file_path", target.data_file_path.as_str()),
    ] {
        required_text(value, path.field("target").field(name))?;
        context.observe_compile_step()?;
    }
    if effect.newly_deleted_rows == 0 || effect.newly_deleted_rows > target.record_count {
        return Err(inconsistent(
            path.field("newly_deleted_rows"),
            "new positions are outside the target row domain",
        ));
    }
    match effect.effect.as_ref() {
        Some(Effect::RemoveDataFile(remove)) if !created => {
            let field = path.field("remove_data_file");
            validate_partition(remove.partition.as_ref(), field.field("partition"), context)?;
            validate_merged_references(
                &remove.old_exclusive_deletes,
                field.field("old_exclusive_deletes"),
                context,
            )
        }
        Some(Effect::ReplacePositions(vector)) if created => {
            validate_deletion_vector(vector, path.field("replace_positions"), context)
        }
        _ => Err(inconsistent(
            path,
            "final delete effect and new-object creation receipt disagree",
        )),
    }
}

fn validate_delete_artifact_common(
    path_value: &str,
    partition: Option<&dto::IcebergArtifactPartition>,
    metrics: Option<&dto::IcebergArtifactMetrics>,
    referenced_data_file: &str,
    merged: &[dto::IcebergMergedDeleteReference],
    path: ConnectorFieldPath,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<(), ConnectorCodecError> {
    let result = (|| {
        required_text(path_value, path.field("path"))?;
        required_text(referenced_data_file, path.field("referenced_data_file"))?;
        validate_partition(partition, path.field("partition"), context)?;
        validate_metrics(metrics, path.field("metrics"), context)?;
        validate_merged_references(merged, path.field("merged_old_references"), context)
    })();
    context.observe_compile_step()?;
    result
}

fn validate_merged_references(
    values: &[dto::IcebergMergedDeleteReference],
    path: ConnectorFieldPath,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<(), ConnectorCodecError> {
    let mut previous: Option<LogicalDeleteReference<'_>> = None;
    for (index, value) in values.iter().enumerate() {
        let entry_path = path.index(index);
        let identity = validate_merged_reference(value, entry_path.clone(), context)?;
        if let Some(previous) = previous
            && previous.compare(identity, context)? != std::cmp::Ordering::Less
        {
            return Err(inconsistent(
                entry_path,
                "merged old references must be sorted and unique",
            ));
        }
        previous = Some(identity);
        context.observe_compile_step()?;
    }
    Ok(())
}

// Match EntryIdentity's variant/field ordering without copying DTO strings.
#[derive(Clone, Copy)]
enum LogicalDeleteReference<'a> {
    File(&'a str),
    Vector {
        path: &'a str,
        offset: i64,
        length: i64,
        referenced_data_file: &'a str,
    },
}
impl LogicalDeleteReference<'_> {
    fn validate(
        self,
        path: ConnectorFieldPath,
        context: &mut ConnectorDecodeContext<'_>,
    ) -> Result<(), ConnectorCodecError> {
        let result = (|| {
            match self {
                Self::File(value) => required_text(value, path.field("path"))?,
                Self::Vector {
                    path: value,
                    offset,
                    length,
                    referenced_data_file,
                } => {
                    required_text(value, path.field("path"))?;
                    required_text(referenced_data_file, path.field("referenced_data_file"))?;
                    nonnegative(offset, path.field("content_offset"))?;
                    if length <= 0 || offset.checked_add(length).is_none() {
                        return Err(inconsistent(
                            path,
                            "DV reference requires a positive, non-overflowing range",
                        ));
                    }
                }
            }
            Ok(())
        })();
        context.observe_compile_step()?;
        result
    }
    fn compare(
        self,
        other: Self,
        context: &mut ConnectorDecodeContext<'_>,
    ) -> Result<std::cmp::Ordering, ConnectorCodecError> {
        use std::cmp::Ordering;
        context.flush_compile_control()?;
        let ordering = match (self, other) {
            (Self::File(left), Self::File(right)) => compare_text(left, right, context)?,
            (Self::File(_), Self::Vector { .. }) => Ordering::Less,
            (Self::Vector { .. }, Self::File(_)) => Ordering::Greater,
            (
                Self::Vector {
                    path: left,
                    offset: lo,
                    length: ll,
                    referenced_data_file: ld,
                },
                Self::Vector {
                    path: right,
                    offset: ro,
                    length: rl,
                    referenced_data_file: rd,
                },
            ) => {
                let mut ordering = compare_text(left, right, context)?;
                if ordering == Ordering::Equal {
                    ordering = lo.cmp(&ro);
                    context.observe_compile_step()?;
                }
                if ordering == Ordering::Equal {
                    ordering = ll.cmp(&rl);
                    context.observe_compile_step()?;
                }
                if ordering == Ordering::Equal {
                    ordering = compare_text(ld, rd, context)?;
                }
                ordering
            }
        };
        context.observe_compile_step()?;
        Ok(ordering)
    }
}
fn validate_merged_reference<'a>(
    value: &'a dto::IcebergMergedDeleteReference,
    path: ConnectorFieldPath,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<LogicalDeleteReference<'a>, ConnectorCodecError> {
    context.flush_compile_control()?;
    let result = (|| {
        let identity = match value.entry.as_ref() {
            Some(dto::iceberg_merged_delete_reference::Entry::DeleteFilePath(value)) => {
                LogicalDeleteReference::File(value)
            }
            Some(dto::iceberg_merged_delete_reference::Entry::DeletionVector(value)) => {
                LogicalDeleteReference::Vector {
                    path: &value.path,
                    offset: value.content_offset,
                    length: value.content_size_in_bytes,
                    referenced_data_file: &value.referenced_data_file,
                }
            }
            None => {
                return Err(inconsistent(
                    path.clone(),
                    "merged old reference requires an exact delete entry",
                ));
            }
        };
        identity.validate(path, context)?;
        Ok(identity)
    })();
    context.observe_compile_step()?;
    result
}

fn validate_partition(
    partition: Option<&dto::IcebergArtifactPartition>,
    path: ConnectorFieldPath,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<(), ConnectorCodecError> {
    let result = (|| {
        let partition =
            partition.ok_or_else(|| missing(path.clone(), "artifact requires partition"))?;
        nonnegative(
            i64::from(partition.partition_spec_id),
            path.field("partition_spec_id"),
        )?;
        let descriptor = partition
            .descriptor
            .as_ref()
            .ok_or_else(|| missing(path.field("descriptor"), "partition requires descriptor"))?;
        for (index, value) in descriptor.values.iter().enumerate() {
            let value_path = path.field("descriptor").field("values").index(index);
            match (value.is_null, value.datum_bytes.as_ref()) {
                (true, Some(_)) | (false, None) => {
                    return Err(inconsistent(
                        value_path,
                        "partition null marker and datum presence disagree",
                    ));
                }
                _ => {}
            }

            context.observe_compile_step()?;
        }
        Ok(())
    })();
    context.observe_compile_step()?;
    result
}

fn validate_metrics(
    metrics: Option<&dto::IcebergArtifactMetrics>,
    path: ConnectorFieldPath,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<(), ConnectorCodecError> {
    let result = (|| {
        let metrics = metrics.ok_or_else(|| missing(path.clone(), "artifact requires metrics"))?;
        if any_observed(metrics.split_offsets.iter(), context, |value| *value < 0)? {
            return Err(invalid(
                path.field("split_offsets"),
                "split offset must be nonnegative",
            ));
        }
        let Some(stats) = &metrics.column_stats else {
            return Ok(());
        };
        for (name, values) in [
            ("column_sizes", &stats.column_sizes),
            ("value_counts", &stats.value_counts),
            ("null_value_counts", &stats.null_value_counts),
            ("nan_value_counts", &stats.nan_value_counts),
        ] {
            if any_observed(values.values(), context, |value| *value < 0)? {
                return Err(invalid(
                    path.field("column_stats").field(name),
                    "column statistic count must be nonnegative",
                ));
            }

            context.observe_compile_step()?;
        }
        Ok(())
    })();
    context.observe_compile_step()?;
    result
}

fn validate_content_range(
    range: &dto::IcebergContentRange,
    path: ConnectorFieldPath,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<(), ConnectorCodecError> {
    let result = (|| {
        nonnegative(range.offset, path.field("offset"))?;
        if range.size_in_bytes <= 0 {
            return Err(invalid(
                path.field("size_in_bytes"),
                "content range size must be positive",
            ));
        }
        Ok(())
    })();
    context.observe_compile_step()?;
    result
}

fn named_branch(
    value: i32,
    path: ConnectorFieldPath,
) -> Result<dto::IcebergWriteBranch, ConnectorCodecError> {
    match dto::IcebergWriteBranch::try_from(value) {
        Ok(dto::IcebergWriteBranch::Unspecified) | Err(_) => {
            Err(invalid_enum(path, "write branch must be named"))
        }
        Ok(value) => Ok(value),
    }
}

fn named_file_format(
    value: i32,
    path: ConnectorFieldPath,
) -> Result<dto::IcebergWriteFileFormat, ConnectorCodecError> {
    match dto::IcebergWriteFileFormat::try_from(value) {
        Ok(dto::IcebergWriteFileFormat::Unspecified) | Err(_) => {
            Err(invalid_enum(path, "file format must be named"))
        }
        Ok(value) => Ok(value),
    }
}

fn required_text(value: &str, path: ConnectorFieldPath) -> Result<(), ConnectorCodecError> {
    if value.is_empty() {
        return Err(invalid(path, "text value must not be empty"));
    }
    Ok(())
}

fn nonnegative(value: i64, path: ConnectorFieldPath) -> Result<(), ConnectorCodecError> {
    if value < 0 {
        return Err(invalid(path, "value must be nonnegative"));
    }
    Ok(())
}

fn error(
    path: ConnectorFieldPath,
    kind: ConnectorCodecErrorKind,
    detail: impl AsRef<str>,
) -> ConnectorCodecError {
    ConnectorCodecError::new(path, kind, detail)
}

fn missing(path: ConnectorFieldPath, detail: impl AsRef<str>) -> ConnectorCodecError {
    error(path, ConnectorCodecErrorKind::MissingField, detail)
}

fn invalid(path: ConnectorFieldPath, detail: impl AsRef<str>) -> ConnectorCodecError {
    error(path, ConnectorCodecErrorKind::InvalidValue, detail)
}

fn invalid_enum(path: ConnectorFieldPath, detail: impl AsRef<str>) -> ConnectorCodecError {
    error(path, ConnectorCodecErrorKind::InvalidEnum, detail)
}

fn inconsistent(path: ConnectorFieldPath, detail: impl AsRef<str>) -> ConnectorCodecError {
    error(path, ConnectorCodecErrorKind::InconsistentFields, detail)
}

fn capacity(path: ConnectorFieldPath, detail: impl AsRef<str>) -> ConnectorCodecError {
    error(path, ConnectorCodecErrorKind::Capacity, detail)
}

fn any_observed<I: IntoIterator>(
    values: I,
    context: &mut ConnectorDecodeContext<'_>,
    mut predicate: impl FnMut(I::Item) -> bool,
) -> Result<bool, ConnectorCodecError> {
    for value in values {
        let matched = predicate(value);
        context.observe_compile_step()?;
        if matched {
            return Ok(true);
        }
    }
    Ok(false)
}
fn compare_text(
    left: &str,
    right: &str,
    context: &mut ConnectorDecodeContext<'_>,
) -> Result<std::cmp::Ordering, ConnectorCodecError> {
    if !context.is_compile_observed() {
        return Ok(left.cmp(right));
    }
    for (left, right) in left.bytes().zip(right.bytes()) {
        let ordering = left.cmp(&right);
        context.observe_compile_step()?;
        if ordering != std::cmp::Ordering::Equal {
            return Ok(ordering);
        }
    }
    let ordering = left.len().cmp(&right.len());
    context.observe_compile_step()?;
    Ok(ordering)
}
// The original limits bound opaque library input. This boundary does not
// claim cooperative Prost/encoded_len internals or a host memory grant.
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
mod compile_control_tests {
    use super::*;
    use std::sync::Mutex;

    use novarocks_connector_types::{
        CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorDecodeLedger,
        ConnectorDecodeLimits, ConnectorEnvelopeHeader, ConnectorName,
    };
    use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
    use parquet::basic::Compression;

    use crate::commit::report::IcebergColumnStats;
    use crate::commit::write_stack::codec::IcebergWriteValueCodec;
    use crate::commit::write_stack::domain::*;
    use crate::commit::write_stack::test_support::table_facts;
    use crate::delete_file::IcebergFileFormat;
    use crate::write_descriptor::{IcebergPartitionDescriptor, IcebergPartitionValueDescriptor};

    #[derive(Default)]
    struct Control {
        trace: Mutex<Vec<(CompilePhase, u32)>>,
        refuse: Option<(usize, CompileControlError)>,
    }
    impl PureCompileControl for Control {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            let mut trace = self.trace.lock().unwrap();
            trace.push((phase, units));
            if let Some((index, cause)) = self.refuse.clone()
                && trace.len() == index
            {
                return Err(cause);
            }
            Ok(())
        }
    }
    fn causes() -> [CompileControlError; 3] {
        [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ]
    }
    fn header(category: ConnectorCodecCategory) -> ConnectorEnvelopeHeader {
        ConnectorEnvelopeHeader::new(
            ConnectorName::parse(crate::CONNECTOR_NAME).unwrap(),
            CatalogHandle::new(
                CatalogName::try_from_canonical("lake").unwrap(),
                CatalogVersion::from_bytes([7; 32]),
            ),
            category,
        )
    }
    fn ledger() -> ConnectorDecodeLedger {
        ConnectorDecodeLedger::new(
            ConnectorDecodeLimits::try_new(usize::MAX, usize::MAX, usize::MAX, usize::MAX, 64)
                .unwrap(),
        )
    }
    fn output(format: IcebergFileFormat) -> IcebergWriterOutput {
        IcebergWriterOutput::for_test(format, Compression::SNAPPY)
    }
    fn handles() -> Vec<dto::IcebergWriterHandle> {
        handles_with_columns(321)
    }
    fn handles_with_columns(count: i32) -> Vec<dto::IcebergWriterHandle> {
        let data = IcebergWriterHandle::try_new_data(
            table_facts(),
            output(IcebergFileFormat::Parquet),
            IcebergDataBranchRecipe::try_new(
                None,
                (0..count).map(|i| format!("source_{i}")).collect(),
                (0..count).map(|i| format!("partition_{i}")).collect(),
                vec!["identity(k1)".into(); count as usize],
                false,
            )
            .unwrap()
            .with_write_input_identity(
                crate::commit::write_stack::domain::data_write_input_identity(
                    &crate::commit::write_stack::test_support::data_input_shape(),
                )
                .expect("original fixture input identity"),
            ),
        )
        .unwrap();
        let equality = IcebergWriterHandle::try_new_equality_delete(
            table_facts(),
            output(IcebergFileFormat::Parquet),
            IcebergEqualityDeleteRecipe::try_new(
                (1..=count)
                    .map(|i| {
                        IcebergEqualityDeleteColumnFacts::try_new(
                            format!("k{i}"),
                            i,
                        )
                        .unwrap()
                    })
                    .collect(),
                serde_json::json!({"type":"struct","schema-id":1,"fields":(1..=count).map(|i| serde_json::json!({"id":i,"name":format!("k{i}"),"required":false,"type":"long"})).collect::<Vec<_>>()}).to_string(),
            )
            .unwrap(),
        )
        .unwrap();
        let table = table_facts();
        let mutation = IcebergMutationReadRecipe::try_new(
            &table,
            "s3://b/wh/db/t/metadata/v4.metadata.json".to_owned(),
            format!("sha256:{}", "a".repeat(64)),
            Some(
                IcebergMutationSnapshot::try_new(
                    "s3://b/wh/db/t/metadata/snap-77.avro".to_owned(),
                    1,
                )
                .unwrap(),
            ),
        )
        .unwrap();
        let position = IcebergWriterHandle::try_new_delete(
            IcebergWriteBranch::PositionDelete,
            table.clone(),
            output(IcebergFileFormat::Parquet),
        )
        .unwrap()
        .try_with_mutation_read(mutation.clone(), None)
        .unwrap();
        let vector = IcebergWriterHandle::try_new_delete(
            IcebergWriteBranch::DeletionVector,
            table,
            output(IcebergFileFormat::Puffin),
        )
        .unwrap()
        .try_with_mutation_read(
            mutation,
            Some(
                novarocks_connector_types::ConnectorMutationContributionGroupId::from_bytes(
                    [1; 32],
                ),
            ),
        )
        .unwrap();
        let codec = IcebergWriteValueCodec::new("catalog.iceberg");
        [data, equality, position, vector]
            .iter()
            .map(|handle| codec.encode_writer_handle_value(handle).unwrap())
            .collect()
    }
    fn metrics() -> IcebergArtifactMetrics {
        let mut stats = IcebergColumnStats::default();
        for i in 1..=321 {
            stats.column_sizes.insert(i, 1024);
            stats.value_counts.insert(i, 1000);
            stats.null_value_counts.insert(i, 0);
            stats.nan_value_counts.insert(i, 0);
            stats.lower_bounds.insert(i, vec![0, 1, 255]);
            stats.upper_bounds.insert(i, vec![255, 7]);
        }
        IcebergArtifactMetrics::try_new(1000, 8192, (0..321).collect(), Some(stats)).unwrap()
    }
    fn partition() -> IcebergArtifactPartition {
        IcebergArtifactPartition::try_new(
            "p=1".into(),
            "nonnull".into(),
            0,
            IcebergPartitionDescriptor {
                values: (0..321)
                    .map(|i| IcebergPartitionValueDescriptor {
                        is_null: i % 2 == 0,
                        datum_bytes: (i % 2 != 0).then_some(vec![i as u8, 255]),
                    })
                    .collect(),
            },
        )
        .unwrap()
    }
    fn fragments() -> Vec<dto::IcebergCommitFragment> {
        let merged = || {
            (0..321)
                .map(|i| crate::commit::model::EntryIdentity::DeleteFile {
                    path: format!("s3://b/data/old-{i:04}.parquet"),
                })
                .collect()
        };
        let artifacts = [
            IcebergCommitFragment::data_file(
                IcebergDataFileArtifact::try_new(
                    "s3://b/data/new.parquet".into(),
                    IcebergFileFormat::Parquet,
                    partition(),
                    metrics(),
                    Some(7),
                )
                .unwrap(),
            ),
            IcebergCommitFragment::position_delete_file(
                IcebergPositionDeleteFileArtifact::try_new(
                    "s3://b/data/new-pos.parquet".into(),
                    partition(),
                    metrics(),
                    "s3://b/data/source.parquet".into(),
                    merged(),
                )
                .unwrap(),
            ),
            IcebergCommitFragment::deletion_vector(
                IcebergDeletionVectorArtifact::try_new(
                    "s3://b/data/new.puffin".into(),
                    partition(),
                    metrics(),
                    "s3://b/data/source.parquet".into(),
                    IcebergContentRange::try_new(4, 64).unwrap(),
                    1000,
                    merged(),
                )
                .unwrap(),
            ),
            IcebergCommitFragment::equality_delete_file(
                IcebergEqualityDeleteFileArtifact::try_new(
                    "s3://b/data/new-eq.parquet".into(),
                    partition(),
                    metrics(),
                    (1..=321).collect(),
                )
                .unwrap(),
            ),
        ];
        let codec = IcebergWriteValueCodec::new("catalog.iceberg");
        artifacts
            .iter()
            .map(|artifact| codec.encode_commit_fragment_value(artifact).unwrap())
            .collect()
    }
    fn run_writer(
        bytes: &[u8],
        control: &Control,
    ) -> Result<dto::IcebergWriterHandle, ConnectorCodecError> {
        let expected = header(ConnectorCodecCategory::WriteHandle);
        let mut budget = ConnectorDecodeLedger::new(writer_decode_limits(bytes.len()));
        let mut context =
            ConnectorDecodeContext::try_new_for_compile(&expected, &mut budget, control)?;
        decode_writer_handle(bytes, &mut context)
    }
    fn run_fragment(
        bytes: &[u8],
        control: &Control,
    ) -> Result<ValidatedCommitFragmentWire, ConnectorCodecError> {
        let expected = header(ConnectorCodecCategory::CommitFragment);
        let mut budget = ledger();
        let mut context =
            ConnectorDecodeContext::try_new_for_compile(&expected, &mut budget, control)?;
        decode_commit_fragment(bytes, &mut context)
    }
    fn assert_ledger_same(old: &ConnectorDecodeLedger, new: &ConnectorDecodeLedger) {
        assert_eq!(old.raw_bytes(), new.raw_bytes());
        assert_eq!(old.scalar_bytes(), new.scalar_bytes());
        assert_eq!(old.items(), new.items());
        assert_eq!(old.retained_bytes(), new.retained_bytes());
    }
    fn representative_checkpoints(trace: &[(CompilePhase, u32)]) -> Vec<usize> {
        assert!(
            trace
                .iter()
                .all(|(phase, units)| *phase == CompilePhase::ConnectorValidation && *units <= 256)
        );
        let positives: Vec<_> = trace
            .iter()
            .enumerate()
            .filter_map(|(i, (_, units))| (*units == 256).then_some(i + 1))
            .collect();
        if positives.is_empty() {
            return vec![1, trace.len()];
        }
        let mut positions = vec![
            1,
            positives[0],
            positives[positives.len() / 2],
            *positives.last().unwrap(),
            trace.len(),
        ];
        positions.sort_unstable();
        positions.dedup();
        positions
    }

    #[test]
    fn all_actual_writer_branches_preserve_legacy_dtos_and_ledger_charges() {
        let expected = header(ConnectorCodecCategory::WriteHandle);
        for raw in handles() {
            let bytes = raw.encode_to_vec();
            let mut old_budget = ledger();
            let old = decode_writer_handle(
                &bytes,
                &mut ConnectorDecodeContext::new(&expected, &mut old_budget),
            )
            .unwrap();
            let control = Control::default();
            let mut new_budget = ledger();
            let new = decode_writer_handle(
                &bytes,
                &mut ConnectorDecodeContext::try_new_for_compile(
                    &expected,
                    &mut new_budget,
                    &control,
                )
                .unwrap(),
            )
            .unwrap();
            assert_eq!(old, raw);
            assert_eq!(new, raw);
            assert_ledger_same(&old_budget, &new_budget);
            let trace = control.trace.lock().unwrap();
            if raw.mutation_read.is_none() {
                assert!(trace.iter().any(|(_, units)| *units == 256));
            }
            representative_checkpoints(&trace);
            assert_eq!(trace.last().unwrap().1, 1);
        }
    }
    #[test]
    fn all_actual_commit_artifacts_preserve_legacy_dtos_and_ledger_charges() {
        let expected = header(ConnectorCodecCategory::CommitFragment);
        for raw in fragments() {
            let bytes = raw.encode_to_vec();
            let mut old_budget = ledger();
            let old = decode_commit_fragment(
                &bytes,
                &mut ConnectorDecodeContext::new(&expected, &mut old_budget),
            )
            .unwrap();
            let control = Control::default();
            let mut new_budget = ledger();
            let new = decode_commit_fragment(
                &bytes,
                &mut ConnectorDecodeContext::try_new_for_compile(
                    &expected,
                    &mut new_budget,
                    &control,
                )
                .unwrap(),
            )
            .unwrap();
            assert_eq!(old.as_dto(), &raw);
            assert_eq!(new.as_dto(), &raw);
            assert_ledger_same(&old_budget, &new_budget);
            let trace = control.trace.lock().unwrap();
            assert!(trace.iter().any(|(_, units)| *units == 256));
            representative_checkpoints(&trace);
            assert_eq!(trace.last().unwrap().1, 1);
        }
    }
    #[test]
    fn a_fragment_can_carry_more_than_4096_offsets_and_column_statistics() {
        use dto::iceberg_commit_fragment::Artifact;
        let mut raw = fragments().remove(0);
        let Some(Artifact::DataFile(file)) = raw.artifact.as_mut() else {
            panic!("expected the data-file fixture");
        };
        let metrics = file.metrics.as_mut().unwrap();
        metrics.split_offsets = (0..4097).collect();
        metrics.column_stats.as_mut().unwrap().column_sizes =
            (1..=4097).map(|id| (id, 512)).collect();
        let wire = raw.encode_to_vec();
        let expected = header(ConnectorCodecCategory::CommitFragment);
        let mut budget = ConnectorDecodeLedger::new(fragment_decode_limits(wire.len()));
        let decoded = decode_commit_fragment(
            &wire,
            &mut ConnectorDecodeContext::new(&expected, &mut budget),
        )
        .expect("large valid commit fragment");
        assert_eq!(decoded.as_dto(), &raw);

        let Some(Artifact::DataFile(file)) = raw.artifact.as_mut() else {
            unreachable!();
        };
        file.metrics.as_mut().unwrap().split_offsets[4096] = -1;
        let invalid_wire = raw.encode_to_vec();
        let mut budget = ConnectorDecodeLedger::new(fragment_decode_limits(invalid_wire.len()));
        let error = decode_commit_fragment(
            &invalid_wire,
            &mut ConnectorDecodeContext::new(&expected, &mut budget),
        )
        .unwrap_err();
        assert_eq!(error.kind(), &ConnectorCodecErrorKind::InvalidValue);
        assert!(error.path().to_string().contains("split_offsets"));
    }

    #[test]
    fn actual_writer_scanner_validation_and_publication_keep_each_original_control() {
        for raw in handles() {
            let bytes = raw.encode_to_vec();
            let baseline = Control::default();
            run_writer(&bytes, &baseline).unwrap();
            let trace = baseline.trace.lock().unwrap().clone();
            for index in representative_checkpoints(&trace) {
                for cause in causes() {
                    let control = Control {
                        trace: Default::default(),
                        refuse: Some((index, cause.clone())),
                    };
                    let error = run_writer(&bytes, &control).unwrap_err();
                    assert_eq!(error.compile_control_error(), Some(&cause));
                    assert_eq!(
                        error.kind(),
                        &ConnectorCodecErrorKind::CompileControl(cause)
                    );
                    assert_eq!(*control.trace.lock().unwrap(), trace[..index]);
                }
            }
        }
    }
    #[test]
    fn actual_commit_packed_maps_metrics_and_publication_keep_each_original_control() {
        for raw in fragments() {
            let bytes = raw.encode_to_vec();
            let baseline = Control::default();
            run_fragment(&bytes, &baseline).unwrap();
            let trace = baseline.trace.lock().unwrap().clone();
            for index in representative_checkpoints(&trace) {
                for cause in causes() {
                    let control = Control {
                        trace: Default::default(),
                        refuse: Some((index, cause.clone())),
                    };
                    assert_eq!(
                        run_fragment(&bytes, &control)
                            .unwrap_err()
                            .compile_control_error(),
                        Some(&cause)
                    );
                    assert_eq!(*control.trace.lock().unwrap(), trace[..index]);
                }
            }
        }
    }
    #[test]
    fn dto_validation_actual_short_circuit_loops_observe_the_final_scalar_and_original_error() {
        let mut metrics = dto::IcebergArtifactMetrics {
            split_offsets: vec![0; 321],
            ..Default::default()
        };
        metrics.split_offsets[320] = -1;
        let expected = header(ConnectorCodecCategory::CommitFragment);
        let baseline = Control::default();
        let mut budget = ledger();
        let mut context =
            ConnectorDecodeContext::try_new_for_compile(&expected, &mut budget, &baseline).unwrap();
        let old_error = validate_metrics(
            Some(&metrics),
            ConnectorFieldPath::root("metrics"),
            &mut context,
        )
        .unwrap_err();
        finish_decode::<()>(Err(old_error), &mut context).unwrap_err();
        assert_eq!(
            baseline
                .trace
                .lock()
                .unwrap()
                .iter()
                .map(|(_, n)| *n)
                .collect::<Vec<_>>(),
            vec![0, 256, 66]
        );
        for cause in causes() {
            for index in [2, 3] {
                let control = Control {
                    trace: Default::default(),
                    refuse: Some((index, cause.clone())),
                };
                let mut budget = ledger();
                let mut context =
                    ConnectorDecodeContext::try_new_for_compile(&expected, &mut budget, &control)
                        .unwrap();
                let result = validate_metrics(
                    Some(&metrics),
                    ConnectorFieldPath::root("metrics"),
                    &mut context,
                );
                assert_eq!(
                    finish_decode(result, &mut context)
                        .unwrap_err()
                        .compile_control_error(),
                    Some(&cause)
                );
                let count = control.trace.lock().unwrap().len();
                assert_eq!(
                    context
                        .flush_compile_control()
                        .unwrap_err()
                        .compile_control_error(),
                    Some(&cause)
                );
                assert_eq!(control.trace.lock().unwrap().len(), count);
            }
        }
        let mut budget = ledger();
        let mut context = ConnectorDecodeContext::new(&expected, &mut budget);
        let error = validate_metrics(
            Some(&metrics),
            ConnectorFieldPath::root("metrics"),
            &mut context,
        )
        .unwrap_err();
        assert_eq!(error.kind(), &ConnectorCodecErrorKind::InvalidValue);
        assert_eq!(error.detail(), "split offset must be nonnegative");
    }
    #[test]
    fn ordinary_validation_and_malformed_prost_utf8_observe_tail_without_text_inference() {
        let mut ordinary = handles().remove(0);
        ordinary.data.as_mut().unwrap().partition_column_names.pop();
        let cases = [ordinary.encode_to_vec(), vec![0x12, 3, 0x0a, 1, 0xff]];
        for bytes in cases {
            let baseline = Control::default();
            let error = run_writer(&bytes, &baseline).unwrap_err();
            assert_eq!(error.compile_control_error(), None);
            let trace = baseline.trace.lock().unwrap().clone();
            for cause in causes() {
                let control = Control {
                    trace: Default::default(),
                    refuse: Some((trace.len(), cause.clone())),
                };
                assert_eq!(
                    run_writer(&bytes, &control)
                        .unwrap_err()
                        .compile_control_error(),
                    Some(&cause)
                );
                assert_eq!(*control.trace.lock().unwrap(), trace);
            }
            let expected = header(ConnectorCodecCategory::WriteHandle);
            let mut budget = ledger();
            let old = decode_writer_handle(
                &bytes,
                &mut ConnectorDecodeContext::new(&expected, &mut budget),
            )
            .unwrap_err();
            assert_eq!(old.kind(), error.kind());
            assert_eq!(old.detail(), error.detail());
        }
        assert_eq!(
            super::invalid(
                ConnectorFieldPath::root("ordinary"),
                "cancelled deadline resource exhausted"
            )
            .compile_control_error(),
            None
        );
    }
    #[test]
    fn long_path_comparison_is_observed_and_matches_ordering() {
        let expected = header(ConnectorCodecCategory::WriteHandle);
        for cause in causes() {
            let control = Control {
                trace: Default::default(),
                refuse: Some((2, cause.clone())),
            };
            let mut budget = ledger();
            let mut context =
                ConnectorDecodeContext::try_new_for_compile(&expected, &mut budget, &control)
                    .unwrap();
            let value = "x".repeat(321);
            let error = compare_text(&value, &value, &mut context).unwrap_err();
            assert_eq!(error.compile_control_error(), Some(&cause));
            assert_eq!(control.trace.lock().unwrap()[1].1, 256);
        }
        let mut budget = ledger();
        let mut context = ConnectorDecodeContext::new(&expected, &mut budget);
        for (left, right) in [
            ("é", "文"),
            ("é", "éa"),
            ("ab", "a"),
            ("", ""),
            ("abc", "abd"),
        ] {
            assert_eq!(
                compare_text(left, right, &mut context).unwrap(),
                left.cmp(right)
            );
        }
    }
    #[test]
    fn logical_vector_reference_comparison_observes_the_complete_last_data_path() {
        let expected = header(ConnectorCodecCategory::CommitFragment);
        let data_left = format!("s3://b/{}a", "x".repeat(768));
        let data_right = format!("s3://b/{}b", "x".repeat(768));
        let left = LogicalDeleteReference::Vector {
            path: "s3://b/shared.puffin",
            offset: 4,
            length: 64,
            referenced_data_file: &data_left,
        };
        let right = LogicalDeleteReference::Vector {
            path: "s3://b/shared.puffin",
            offset: 4,
            length: 64,
            referenced_data_file: &data_right,
        };
        let baseline = Control::default();
        let mut budget = ledger();
        let mut context =
            ConnectorDecodeContext::try_new_for_compile(&expected, &mut budget, &baseline).unwrap();
        assert_eq!(
            left.compare(right, &mut context).unwrap(),
            std::cmp::Ordering::Less
        );
        context.flush_compile_control().unwrap();
        let trace = baseline.trace.lock().unwrap().clone();
        // Constructor and comparison-entry checks can observe zero units.
        // The short Puffin path and scalar range fields cannot fill a slice;
        // the first full slice therefore reaches the final data-file field.
        let refuse_at = trace
            .iter()
            .position(|(_, units)| *units == 256)
            .expect("long referenced data path must perform a full observed slice")
            + 1;
        for cause in causes() {
            let control = Control {
                trace: Default::default(),
                refuse: Some((refuse_at, cause.clone())),
            };
            let mut budget = ledger();
            let mut context =
                ConnectorDecodeContext::try_new_for_compile(&expected, &mut budget, &control)
                    .unwrap();
            let error = left.compare(right, &mut context).unwrap_err();
            assert_eq!(error.compile_control_error(), Some(&cause));
            assert_eq!(*control.trace.lock().unwrap(), trace[..refuse_at]);
            assert_eq!(control.trace.lock().unwrap().last().unwrap().1, 256);
            let count = control.trace.lock().unwrap().len();
            assert_eq!(
                context
                    .flush_compile_control()
                    .unwrap_err()
                    .compile_control_error(),
                Some(&cause)
            );
            assert_eq!(control.trace.lock().unwrap().len(), count);
        }
        let mut budget = ledger();
        let mut context = ConnectorDecodeContext::new(&expected, &mut budget);
        assert_eq!(
            left.compare(right, &mut context).unwrap(),
            std::cmp::Ordering::Less
        );
        assert_eq!(
            right.compare(left, &mut context).unwrap(),
            std::cmp::Ordering::Greater
        );
        assert_eq!(
            left.compare(left, &mut context).unwrap(),
            std::cmp::Ordering::Equal
        );
    }

    #[test]
    fn file_layout_and_published_order_round_trip_through_both_wire_scanners() {
        use dto::iceberg_commit_fragment::Artifact;
        let mut raw = handles().remove(0);
        let recipe = raw.data.as_mut().unwrap();
        recipe.sort_keys = vec![dto::IcebergSortKey {
            field_id: 7,
            path: vec![0, 131],
            descending: true,
            nulls_first: true,
        }];
        recipe.sort_order_id = 3;
        recipe.bloom_columns = vec!["id".into(), "amount".into()];
        recipe.object_store = true;
        recipe.omit_partition_paths = true;
        assert_eq!(
            run_writer(&raw.encode_to_vec(), &Control::default()).unwrap(),
            raw
        );
        raw.data.as_mut().unwrap().sort_keys[0].path.clear();
        assert_eq!(
            run_writer(&raw.encode_to_vec(), &Control::default())
                .unwrap_err()
                .kind(),
            &ConnectorCodecErrorKind::InvalidValue
        );

        let mut fragment = fragments().remove(0);
        let Some(Artifact::DataFile(file)) = fragment.artifact.as_mut() else {
            panic!("expected the data-file fixture");
        };
        file.sort_order_id = 3;
        assert_eq!(
            run_fragment(&fragment.encode_to_vec(), &Control::default())
                .unwrap()
                .as_dto(),
            &fragment
        );
    }

    #[test]
    fn aggregate_state_sort_fields_round_trip_in_original_writer_wire_order() {
        let mut raw = handles().remove(0);
        let ordinary = run_writer(&raw.encode_to_vec(), &Control::default()).unwrap();
        assert!(
            ordinary
                .data
                .unwrap()
                .aggregate_state_sort_fields
                .is_empty()
        );

        raw.data.as_mut().unwrap().aggregate_state_sort_fields = vec![21, 5, 130];
        let decoded = run_writer(&raw.encode_to_vec(), &Control::default()).unwrap();
        assert_eq!(
            decoded.data.unwrap().aggregate_state_sort_fields,
            [21, 5, 130]
        );

        raw.data.as_mut().unwrap().aggregate_state_sort_fields = vec![21, 0];
        let error = run_writer(&raw.encode_to_vec(), &Control::default()).unwrap_err();
        assert_eq!(error.kind(), &ConnectorCodecErrorKind::InvalidValue);
    }

    #[test]
    fn wide_writer_recipes_preserve_column_relationships() {
        let mut handles = handles_with_columns(4097);
        for handle in &mut handles[..2] {
            if let Some(data) = &mut handle.data {
                data.transform_exprs[0] = format!("identity({})", "x".repeat(65536));
                data.partition_column_names[0] = "p".repeat(2048);
            }
            assert_eq!(
                &run_writer(&handle.encode_to_vec(), &Control::default()).unwrap(),
                handle
            );
        }
        handles[0]
            .data
            .as_mut()
            .unwrap()
            .partition_source_column_names
            .pop();
        let keys = &mut handles[1].equality.as_mut().unwrap().columns;
        keys[4096].field_id = keys[0].field_id;
        for handle in &handles[..2] {
            run_writer(&handle.encode_to_vec(), &Control::default()).unwrap_err();
        }
    }

    #[test]
    fn writer_recipes_carry_one_table_credential_reference() {
        let set = novarocks_connector_types::CredentialSetId::new();
        for mut writer in handles() {
            writer.credential_set_id = Some(set.as_bytes().to_vec());
            let mut bytes = writer.encode_to_vec();
            let decoded = run_writer(&bytes, &Control::default()).unwrap();
            assert_eq!(decoded.credential_set_id, writer.credential_set_id);

            // Duplicate the reference only, leaving the rest of the recipe intact.
            bytes.extend_from_slice(&[0x5a, 16]);
            bytes.extend_from_slice(set.as_bytes());
            let error = run_writer(&bytes, &Control::default()).unwrap_err();
            assert_eq!(error.kind(), &ConnectorCodecErrorKind::DuplicateField);
        }
    }

    #[test]
    fn unknown_and_duplicate_refusals_keep_their_original_categories() {
        let mut unknown = handles().remove(0).encode_to_vec();
        unknown.extend_from_slice(&[0xf8, 7, 1]);
        let raw = handles().remove(0).encode_to_vec();
        let mut duplicate = raw.clone();
        duplicate.extend_from_slice(&raw);
        let expected = header(ConnectorCodecCategory::WriteHandle);
        for (bytes, kind) in [
            (unknown, ConnectorCodecErrorKind::UnknownField),
            (duplicate, ConnectorCodecErrorKind::DuplicateField),
        ] {
            let control = Control::default();
            let error = run_writer(&bytes, &control).unwrap_err();
            let mut budget = ledger();
            let legacy = decode_writer_handle(
                &bytes,
                &mut ConnectorDecodeContext::new(&expected, &mut budget),
            )
            .unwrap_err();
            assert_eq!(error.kind(), &kind);
            assert_eq!(legacy.kind(), &kind);
            assert_eq!(error.detail(), legacy.detail());
            assert_eq!(error.compile_control_error(), None);
        }
    }
    #[test]
    fn varint_observation_follows_consumed_byte_and_never_rechecks_primary_control() {
        let expected = header(ConnectorCodecCategory::WriteHandle);
        for cause in causes() {
            let control = Control {
                trace: Default::default(),
                refuse: Some((2, cause.clone())),
            };
            let mut budget = ledger();
            let mut context =
                ConnectorDecodeContext::try_new_for_compile(&expected, &mut budget, &control)
                    .unwrap();
            for _ in 0..255 {
                context.observe_compile_step().unwrap();
            }
            let mut bytes: &[u8] = &[7];
            let error = read_varint(
                &mut bytes,
                &ConnectorFieldPath::root("varint"),
                &mut context,
            )
            .unwrap_err();
            assert!(bytes.is_empty());
            assert_eq!(error.compile_control_error(), Some(&cause));
            assert_eq!(
                finish_decode::<u64>(Err(error), &mut context)
                    .unwrap_err()
                    .compile_control_error(),
                Some(&cause)
            );
            assert_eq!(control.trace.lock().unwrap().len(), 2);
        }
    }
}

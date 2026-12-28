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

// Design: ADR-0221 (docs/adr/ADR-0221-schema-free-online-units-and-prepared-layout-recipes.md)
use std::{alloc::Layout, collections::HashMap, sync::Arc};

use arrow::{
    array::{ArrayRef, RecordBatch},
    buffer::Buffer,
    datatypes::Schema,
    error::ArrowError,
    ipc::{
        MessageHeader, MetadataVersion,
        reader::{RecordBatchDecoder, read_dictionary_impl},
        writer::{
            DictionaryTracker, IpcDataGenerator, IpcWriteContext, IpcWriteOptions, write_message,
        },
    },
};
use arrow_data::UnsafeFlag;
use novarocks_arrow_ipc_frame::{ContinuationPrefix, VerifierOptions};
use novarocks_scalar_types::ValueTypeError;

use crate::{
    BatchRecipe, RecipeField,
    recipe::{UnitRecipe, reserve},
};

mod flat_view;

const MAGIC: &[u8; 4] = b"NRU1";
const HEADER_BYTES: usize = 36;
pub const UNIT_IPC_ALIGNMENT: usize = 64;

/// Padding before a complete NRU1 unit in an aligned allocation. The writer
/// pads each IPC message relative to the end of the recipe header.
pub fn unit_alignment_prefix(recipe: &BatchRecipe) -> usize {
    let header_remainder =
        (HEADER_BYTES + recipe.schema().fields().len() % UNIT_IPC_ALIGNMENT) % UNIT_IPC_ALIGNMENT;
    (UNIT_IPC_ALIGNMENT - header_remainder) % UNIT_IPC_ALIGNMENT
}

#[derive(Debug)]
pub enum CodecError<E> {
    Observer(E),
    Invalid(&'static str),
    ValueType(ValueTypeError),
    Arrow(ArrowError),
    Metadata(flatbuffers::InvalidFlatbuffer),
    Allocation(std::collections::TryReserveError),
    Layout(novarocks_scalar_types::owned_resources::layout::LayoutResourceError),
    Carrier(novarocks_scalar_types::CarrierParameterError),
    Construction(novarocks_scalar_types::ControlResourceError),
}
impl<E> From<ValueTypeError> for CodecError<E> {
    fn from(value: ValueTypeError) -> Self {
        Self::ValueType(value)
    }
}
impl<E> From<novarocks_scalar_types::CarrierParameterError> for CodecError<E> {
    fn from(e: novarocks_scalar_types::CarrierParameterError) -> Self {
        Self::Carrier(e)
    }
}
impl<E> From<novarocks_scalar_types::ControlResourceError> for CodecError<E> {
    fn from(e: novarocks_scalar_types::ControlResourceError) -> Self {
        Self::Construction(e)
    }
}
impl<E: std::fmt::Display> std::fmt::Display for CodecError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Observer(e) => e.fmt(f),
            Self::Invalid(e) => f.write_str(e),
            Self::ValueType(e) => write!(f, "invalid Arrow unit value type: {e:?}"),
            Self::Arrow(e) => e.fmt(f),
            Self::Metadata(e) => e.fmt(f),
            Self::Allocation(e) => e.fmt(f),
            Self::Layout(e) => e.fmt(f),
            Self::Carrier(e) => e.fmt(f),
            Self::Construction(e) => e.fmt(f),
        }
    }
}
impl<E: std::error::Error + 'static> std::error::Error for CodecError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Observer(error) => Some(error),
            Self::ValueType(error) => Some(error),
            Self::Arrow(error) => Some(error),
            Self::Metadata(error) => Some(error),
            Self::Allocation(error) => Some(error),
            Self::Layout(error) => Some(error),
            Self::Carrier(error) => Some(error),
            Self::Construction(error) => Some(error),
            Self::Invalid(_) => None,
        }
    }
}

/// Actual roles adapt their original resource/control owners here. The shared
/// geometry callback is compulsory and must check the entire fields forest,
/// exact FieldNode/Buffer/variadic consumption and described body extents before
/// Arrow's decoder. It is not a permissive fallback or a capacity author.
pub trait UnitObserver {
    type Error;
    fn checkpoint(&mut self) -> Result<(), Self::Error>;
    fn before_allocation(&mut self, layout: Layout) -> Result<(), Self::Error>;
    fn before_metadata_verification(&mut self, metadata: &[u8]) -> Result<(), Self::Error>;
    /// The original role creates the body and attaches retained capacity to its
    /// actual aliases. The backing uses the pinned Arrow allocation alignment
    /// and stays in custody until the last returned-buffer alias exits.
    fn copy_body(&mut self, body: &[u8]) -> Result<Buffer, Self::Error>;
    /// The actual body owner may align a verified descriptor by adding prefix
    /// padding. The returned slice must still represent the exact input body.
    fn copy_verified_body(
        &mut self,
        body: &[u8],
        _schema: &Schema,
        _batch: arrow::ipc::RecordBatch<'_>,
        _kind: DecodeKind,
    ) -> Result<Buffer, Self::Error> {
        self.copy_body(body)
    }
    fn before_arrow_decode(
        &mut self,
        schema: &Schema,
        batch: arrow::ipc::RecordBatch<'_>,
        body: &Buffer,
        dictionaries: &HashMap<i64, ArrayRef>,
        kind: DecodeKind,
    ) -> Result<(), Self::Error>;
    /// Observe the fixed array headers before remapping the flat view. An
    /// owner with no model for this construction uses the original reader.
    fn before_flat_view_remap(&mut self, _schema: &Schema) -> Result<bool, Self::Error> {
        Ok(false)
    }
    fn before_recipe(&mut self, fields: &[RecipeField<'_>]) -> Result<(), Self::Error>;
    fn before_unit_recipe(&mut self, recipe: &BatchRecipe, tags: &[u8]) -> Result<(), Self::Error>;
    /// The actual role's existing metadata projection author. This cannot
    /// change values, scalar parameters, logical identity or representation.
    fn project_carrier(
        &mut self,
        ordinal: usize,
        source: &ArrayRef,
        target: &arrow::datatypes::DataType,
    ) -> Result<ArrayRef, Self::Error>;
    fn before_encode_batch(
        &mut self,
        recipe: &BatchRecipe,
        batch: &RecordBatch,
    ) -> Result<(), Self::Error>;
    fn before_decode_message(
        &mut self,
        schema: &Schema,
        batch: arrow::ipc::RecordBatch<'_>,
        body: &[u8],
    ) -> Result<(), Self::Error>;
}

#[derive(Clone, Copy, Debug)]
pub enum DecodeKind {
    Dictionary { id: i64 },
    RecordBatch,
}

/// Borrowed framing information. No array construction or byte copy occurs.
pub struct DecodeMessage<'a> {
    pub message: arrow::ipc::Message<'a>,
    pub body: &'a [u8],
    pub next: usize,
}

fn checked_add<E>(left: usize, right: usize) -> Result<usize, CodecError<E>> {
    left.checked_add(right)
        .ok_or(CodecError::Invalid("Arrow unit extent overflow"))
}
fn read_message<'a, O: UnitObserver>(
    bytes: &'a [u8],
    offset: usize,
    observer: &mut O,
) -> Result<DecodeMessage<'a>, CodecError<O::Error>> {
    let (start, len) = match novarocks_arrow_ipc_frame::continuation_prefix(bytes, offset)
        .map_err(|_| CodecError::Invalid("Arrow unit continuation framing is invalid"))?
    {
        ContinuationPrefix::Metadata { start, len } => (start, len),
        ContinuationPrefix::End { .. } => {
            return Err(CodecError::Invalid(
                "Arrow unit contains an unexpected End marker",
            ));
        }
    };
    let metadata = novarocks_arrow_ipc_frame::metadata_slice(bytes, start, len)
        .map_err(|_| CodecError::Invalid("Arrow unit metadata extent is invalid"))?;
    observer
        .before_metadata_verification(metadata)
        .map_err(CodecError::Observer)?;
    let message =
        novarocks_arrow_ipc_frame::verified_message(metadata, &VerifierOptions::default())
            .map_err(CodecError::Metadata)?;
    if message.version() != MetadataVersion::V5
        || message.custom_metadata().is_some_and(|m| !m.is_empty())
    {
        return Err(CodecError::Invalid(
            "Arrow unit metadata profile is invalid",
        ));
    }
    let body_len = novarocks_arrow_ipc_frame::nonnegative_length(message.bodyLength())
        .map_err(|_| CodecError::Invalid("Arrow unit body length is invalid"))?;
    let body_start = checked_add(start, len)?;
    let body_end = checked_add(body_start, body_len)?;
    let body = bytes
        .get(body_start..body_end)
        .ok_or(CodecError::Invalid("Arrow unit body is truncated"))?;
    Ok(DecodeMessage {
        message,
        body,
        next: body_end,
    })
}
pub fn encode_unit<O: UnitObserver>(
    recipe: &BatchRecipe,
    batch: &RecordBatch,
    observer: &mut O,
) -> Result<Vec<u8>, CodecError<O::Error>> {
    observer.checkpoint().map_err(CodecError::Observer)?;
    let tags = recipe.representation_tags(batch, observer)?;
    let unit = recipe.unit_recipe(&tags, observer)?;
    let mut columns = Vec::new();
    reserve(&mut columns, batch.num_columns(), observer)?;
    for (ordinal, (source, field)) in batch.columns().iter().zip(unit.schema.fields()).enumerate() {
        observer.checkpoint().map_err(CodecError::Observer)?;
        let column = if source.data_type() == field.data_type() {
            Arc::clone(source)
        } else {
            observer
                .project_carrier(ordinal, source, field.data_type())
                .map_err(CodecError::Observer)?
        };
        columns.push(column);
    }
    let canonical = RecordBatch::try_new_with_options(
        Arc::clone(&unit.schema),
        columns,
        &arrow::array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(CodecError::Arrow)?;
    observer
        .before_encode_batch(recipe, &canonical)
        .map_err(CodecError::Observer)?;
    let mut tracker = DictionaryTracker::new(true);
    for dictionary in &unit.dictionaries {
        observer.checkpoint().map_err(CodecError::Observer)?;
        if tracker.next_dict_id() != dictionary.id {
            return Err(CodecError::Invalid(
                "Arrow unit dictionary sequence is invalid",
            ));
        }
    }
    // The geometry author covers the pinned generator/context's complete opaque
    // operation before this call. Cancellation next becomes visible on return.
    let options = IpcWriteOptions::try_new(UNIT_IPC_ALIGNMENT, false, MetadataVersion::V5)
        .map_err(CodecError::Arrow)?;
    let (dictionaries, record) = IpcDataGenerator::default()
        .encode(
            &canonical,
            &mut tracker,
            &options,
            &mut IpcWriteContext::default(),
        )
        .map_err(CodecError::Arrow)?;
    observer.checkpoint().map_err(CodecError::Observer)?;
    let mut output = Vec::new();
    reserve(
        &mut output,
        checked_add(HEADER_BYTES, tags.len())?,
        observer,
    )?;
    output.extend_from_slice(MAGIC);
    output.extend_from_slice(recipe.digest());
    output.extend_from_slice(&tags);
    for message in dictionaries.into_iter().chain(std::iter::once(record)) {
        observer.checkpoint().map_err(CodecError::Observer)?;
        // Cover both framing/metadata and body padding so write_message never grows the Vec.
        let upper = checked_add(
            checked_add(message.ipc_message.len(), message.arrow_data.len())?,
            2 * UNIT_IPC_ALIGNMENT,
        )?;
        reserve(&mut output, upper, observer)?;
        write_message(&mut output, message, &options).map_err(CodecError::Arrow)?;
    }
    observer.checkpoint().map_err(CodecError::Observer)?;
    Ok(output)
}

/// Every message of one completely checked unit, borrowed from the checked
/// bytes. Only `preflight` creates it, after the whole unit has passed.
struct CheckedUnit<'a> {
    recipe: UnitRecipe,
    dictionaries: Vec<DecodeMessage<'a>>,
    batch: DecodeMessage<'a>,
}

/// Validate every message before invoking any Arrow decoder. Each dictionary
/// must occur once, in the recipe's postorder, followed by exactly one batch.
/// The decoder consumes the returned messages without reading the framing again.
fn preflight<'a, O: UnitObserver>(
    recipe: &BatchRecipe,
    bytes: &'a [u8],
    observer: &mut O,
) -> Result<CheckedUnit<'a>, CodecError<O::Error>> {
    observer.checkpoint().map_err(CodecError::Observer)?;
    if bytes.get(..4) != Some(MAGIC.as_slice())
        || bytes.get(4..HEADER_BYTES) != Some(recipe.digest().as_slice())
    {
        return Err(CodecError::Invalid(
            "Arrow unit recipe digest or version differs",
        ));
    }
    let tags_end = checked_add(HEADER_BYTES, recipe.schema().fields().len())?;
    let tags = bytes
        .get(HEADER_BYTES..tags_end)
        .ok_or(CodecError::Invalid("unit representation tags are missing"))?;
    let unit = recipe.unit_recipe(tags, observer)?;
    let mut dictionaries = Vec::new();
    reserve(&mut dictionaries, unit.dictionaries.len(), observer)?;
    let mut offset = tags_end;
    for expected in &unit.dictionaries {
        observer.checkpoint().map_err(CodecError::Observer)?;
        let parsed = read_message(bytes, offset, observer)?;
        if parsed.message.header_type() != MessageHeader::DictionaryBatch {
            return Err(CodecError::Invalid("Arrow unit dictionary is missing"));
        }
        let dictionary = parsed
            .message
            .header_as_dictionary_batch()
            .ok_or(CodecError::Invalid(
                "Arrow unit dictionary header is missing",
            ))?;
        if dictionary.id() != expected.id || dictionary.isDelta() {
            return Err(CodecError::Invalid(
                "Arrow unit dictionary ID, order or delta profile differs",
            ));
        }
        let batch = dictionary
            .data()
            .ok_or(CodecError::Invalid("Arrow unit dictionary data is missing"))?;
        if batch.compression().is_some() {
            return Err(CodecError::Invalid("Arrow unit compression is unsupported"));
        }
        observer
            .before_decode_message(&expected.schema, batch, parsed.body)
            .map_err(CodecError::Observer)?;
        offset = parsed.next;
        dictionaries.push(parsed);
    }
    observer.checkpoint().map_err(CodecError::Observer)?;
    let parsed = read_message(bytes, offset, observer)?;
    if parsed.message.header_type() != MessageHeader::RecordBatch {
        return Err(CodecError::Invalid("Arrow unit RecordBatch is missing"));
    }
    let batch = parsed
        .message
        .header_as_record_batch()
        .ok_or(CodecError::Invalid(
            "Arrow unit RecordBatch header is missing",
        ))?;
    if batch.compression().is_some() {
        return Err(CodecError::Invalid("Arrow unit compression is unsupported"));
    }
    observer
        .before_decode_message(&unit.schema, batch, parsed.body)
        .map_err(CodecError::Observer)?;
    if parsed.next != bytes.len() {
        return Err(CodecError::Invalid(
            "Arrow unit contains trailing messages or bytes",
        ));
    }
    Ok(CheckedUnit {
        recipe: unit,
        dictionaries,
        batch: parsed,
    })
}

pub fn decode_unit<O: UnitObserver>(
    recipe: &BatchRecipe,
    bytes: &[u8],
    observer: &mut O,
) -> Result<RecordBatch, CodecError<O::Error>> {
    decode_unit_input(recipe, UnitInput::Copy(bytes), observer)
}

/// Decode the verified message extents as slices of the original wire
/// allocation. The caller aligned the complete unit with unit_alignment_prefix.
pub fn decode_unit_from_aligned_backing<O: UnitObserver>(
    recipe: &BatchRecipe,
    backing: &Buffer,
    observer: &mut O,
) -> Result<RecordBatch, CodecError<O::Error>> {
    decode_unit_input(recipe, UnitInput::Aligned(backing), observer)
}

#[derive(Clone, Copy)]
enum UnitInput<'a> {
    Copy(&'a [u8]),
    Aligned(&'a Buffer),
}

impl<'a> UnitInput<'a> {
    fn as_slice(self) -> &'a [u8] {
        match self {
            Self::Copy(bytes) => bytes,
            Self::Aligned(backing) => backing.as_slice(),
        }
    }

    fn requires_alignment(self) -> bool {
        matches!(self, Self::Aligned(_))
    }

    fn body<O: UnitObserver>(
        self,
        parsed: &DecodeMessage<'_>,
        schema: &Schema,
        batch: arrow::ipc::RecordBatch<'_>,
        kind: DecodeKind,
        observer: &mut O,
    ) -> Result<Buffer, CodecError<O::Error>> {
        match self {
            Self::Copy(_) => observer
                .copy_verified_body(parsed.body, schema, batch, kind)
                .map_err(CodecError::Observer),
            Self::Aligned(backing) => {
                if !parsed
                    .body
                    .as_ptr()
                    .addr()
                    .is_multiple_of(UNIT_IPC_ALIGNMENT)
                {
                    return Err(CodecError::Invalid("Arrow unit IPC body is unaligned"));
                }
                Ok(backing.slice_with_length(parsed.next - parsed.body.len(), parsed.body.len()))
            }
        }
    }
}

fn decode_unit_input<O: UnitObserver>(
    recipe: &BatchRecipe,
    input: UnitInput<'_>,
    observer: &mut O,
) -> Result<RecordBatch, CodecError<O::Error>> {
    let CheckedUnit {
        recipe: unit,
        dictionaries: messages,
        batch: parsed,
    } = preflight(recipe, input.as_slice(), observer)?;
    let mut dictionaries = HashMap::<i64, ArrayRef>::new();
    for parsed in &messages {
        observer.checkpoint().map_err(CodecError::Observer)?;
        let dictionary = parsed
            .message
            .header_as_dictionary_batch()
            .ok_or(CodecError::Invalid(
                "Arrow unit dictionary header is missing",
            ))?;
        let batch = dictionary
            .data()
            .ok_or(CodecError::Invalid("Arrow unit dictionary data is missing"))?;
        let kind = DecodeKind::Dictionary {
            id: dictionary.id(),
        };
        let buffer = input.body(parsed, &unit.schema, batch, kind, observer)?;
        observer
            .before_arrow_decode(&unit.schema, batch, &buffer, &dictionaries, kind)
            .map_err(CodecError::Observer)?;
        read_dictionary_impl(
            &buffer,
            dictionary,
            &unit.schema,
            &mut dictionaries,
            &MetadataVersion::V5,
            input.requires_alignment(),
            UnsafeFlag::new(),
        )
        .map_err(CodecError::Arrow)?;
        observer.checkpoint().map_err(CodecError::Observer)?;
    }
    observer.checkpoint().map_err(CodecError::Observer)?;
    let batch = parsed
        .message
        .header_as_record_batch()
        .ok_or(CodecError::Invalid(
            "Arrow unit RecordBatch header is missing",
        ))?;
    let buffer = input.body(
        &parsed,
        &unit.schema,
        batch,
        DecodeKind::RecordBatch,
        observer,
    )?;
    let output = if flat_view::can_remap(&unit.schema, batch, buffer.len())
        && observer
            .before_flat_view_remap(&unit.schema)
            .map_err(CodecError::Observer)?
    {
        flat_view::decode(
            unit.schema,
            batch,
            &buffer,
            input.requires_alignment(),
            observer,
        )?
    } else {
        observer
            .before_arrow_decode(
                &unit.schema,
                batch,
                &buffer,
                &dictionaries,
                DecodeKind::RecordBatch,
            )
            .map_err(CodecError::Observer)?;
        RecordBatchDecoder::try_new(
            &buffer,
            batch,
            unit.schema,
            &dictionaries,
            &MetadataVersion::V5,
        )
        .map_err(CodecError::Arrow)?
        .with_require_alignment(input.requires_alignment())
        .read_record_batch()
        .map_err(CodecError::Arrow)?
    };
    observer.checkpoint().map_err(CodecError::Observer)?;
    Ok(output)
}

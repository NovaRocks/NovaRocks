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

use std::{alloc::Layout, sync::Arc};

use arrow::{
    array::{ArrayRef, RecordBatch, make_array},
    buffer::Buffer,
    datatypes::{DataType, Schema},
    ipc,
};
use arrow_data::{ArrayData, ByteView, MAX_INLINE_VIEW_LEN};
use flatbuffers::Vector;

use super::{CodecError, UnitObserver};

pub(super) fn can_remap(schema: &Schema, batch: ipc::RecordBatch<'_>, body_bytes: usize) -> bool {
    crate::construction::flat_view_remap_fits(body_bytes)
        && matches!(schema.fields().as_ref(), [id, text]
            if id.data_type() == &DataType::Int64 && text.data_type() == &DataType::Utf8View)
        && batch
            .variadicBufferCounts()
            .is_some_and(|counts| counts.len() == 1 && counts.get(0) > 1)
}

pub(super) fn decode<O: UnitObserver>(
    schema: Arc<Schema>,
    batch: ipc::RecordBatch<'_>,
    body: &Buffer,
    require_alignment: bool,
    observer: &mut O,
) -> Result<RecordBatch, CodecError<O::Error>> {
    // The original geometry preflight has checked the complete descriptors,
    // including unused ones. Keep the original relative range checks for
    // each reference before rebasing it onto the original body.
    let descriptors = batch
        .buffers()
        .filter(|buffers| buffers.len() > 4)
        .ok_or(CodecError::Invalid("flat IPC view is missing its buffers"))?;
    let nodes = batch
        .nodes()
        .filter(|nodes| nodes.len() == 2)
        .ok_or(CodecError::Invalid(
            "flat IPC view is missing its field nodes",
        ))?;
    let id = primitive(
        &DataType::Int64,
        nodes.get(0),
        body_slice(body, descriptors.get(0))?,
        vec![body_slice(body, descriptors.get(1))?],
        require_alignment,
    )?;
    let view_node = nodes.get(1);
    let rows = usize::try_from(view_node.length())
        .map_err(|_| CodecError::Invalid("flat IPC view has an invalid row count"))?;
    let request = Layout::array::<u128>(rows)
        .map_err(|_| CodecError::Invalid("flat IPC view records overflow"))?;
    let views = body_slice(body, descriptors.get(3))?;
    let original = views
        .as_slice()
        .get(..request.size())
        .ok_or(CodecError::Invalid("flat IPC view records are truncated"))?;
    observer
        .before_allocation(request)
        .map_err(CodecError::Observer)?;
    let mut rewritten = Vec::new();
    rewritten
        .try_reserve_exact(rows)
        .map_err(CodecError::Allocation)?;
    for records in original.as_chunks::<16>().0.chunks(256) {
        observer.checkpoint().map_err(CodecError::Observer)?;
        for record in records {
            rewritten.push(remap(u128::from_le_bytes(*record), descriptors)?);
        }
    }
    let text = primitive(
        &DataType::Utf8View,
        view_node,
        body_slice(body, descriptors.get(2))?,
        vec![Buffer::from_vec(rewritten), body.clone()],
        require_alignment,
    )?;
    RecordBatch::try_new(schema, vec![id, text]).map_err(CodecError::Arrow)
}

fn primitive<E>(
    ty: &DataType,
    node: &ipc::FieldNode,
    validity: Buffer,
    values: Vec<Buffer>,
    require_alignment: bool,
) -> Result<ArrayRef, CodecError<E>> {
    let len = usize::try_from(node.length())
        .map_err(|_| CodecError::Invalid("flat IPC array has an invalid row count"))?;
    let nulls = usize::try_from(node.null_count())
        .map_err(|_| CodecError::Invalid("flat IPC array has an invalid null count"))?;
    let array = ArrayData::builder(ty.clone())
        .len(len)
        .null_count(nulls)
        .null_bit_buffer((nulls != 0).then_some(validity))
        .buffers(values)
        .align_buffers(!require_alignment)
        .build()
        .map_err(CodecError::Arrow)?;
    Ok(make_array(array))
}

fn body_slice<E>(body: &Buffer, desc: &ipc::Buffer) -> Result<Buffer, CodecError<E>> {
    let start = usize::try_from(desc.offset())
        .map_err(|_| CodecError::Invalid("flat IPC buffer has an invalid offset"))?;
    let len = usize::try_from(desc.length())
        .map_err(|_| CodecError::Invalid("flat IPC buffer has an invalid length"))?;
    body.try_slice_with_length(start, len)
        .map_err(|_| CodecError::Invalid("flat IPC buffer exceeds its body"))
}

fn remap<E>(raw: u128, descriptors: Vector<'_, ipc::Buffer>) -> Result<u128, CodecError<E>> {
    if raw as u32 <= MAX_INLINE_VIEW_LEN {
        return Ok(raw);
    }
    let view = ByteView::from(raw);
    // The first four descriptors contain the two validity and value pairs.
    let index = (view.buffer_index as usize)
        .checked_add(4)
        .filter(|index| *index < descriptors.len())
        .ok_or(CodecError::Invalid(
            "flat IPC view references an invalid buffer",
        ))?;
    let descriptor = descriptors.get(index);
    if i64::from(view.offset) + i64::from(view.length) > descriptor.length() {
        return Err(CodecError::Invalid("flat IPC view exceeds its buffer"));
    }
    let start = descriptor
        .offset()
        .checked_add(i64::from(view.offset))
        .and_then(|offset| u32::try_from(offset).ok())
        .ok_or(CodecError::Invalid(
            "flat IPC view offset is unrepresentable",
        ))?;
    Ok(ByteView {
        buffer_index: 0,
        offset: start,
        ..view
    }
    .as_u128())
}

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

//! Source-bound request facts for the original Arrow custody continuation.
//! Typed facts describe actual host layouts. Global facts estimate the
//! metadata payloads without assigning allocator or shared-pointer overhead.
use crate::kernel_control::invalid;
use crate::{KernelFailure, ScalarResourceError};
use arrow_array::{ArrayRef, DictionaryArray, StringArray, StringViewArray, types::Int32Type};
use arrow_buffer::{Buffer, NullBuffer};
use arrow_data::{ArrayData, BufferSpec};
use arrow_schema::{DataType, UnionMode};
use novarocks_scalar_types::owned_resources::layout::arc_layout;
use std::alloc::Layout;

/// Cumulative payload bytes and nonzero request count. Replacement
/// allocations count again. Preexisting input stock is excluded.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SourceCustodyAllocationFacts {
    bytes: usize,
    requests: usize,
}
impl SourceCustodyAllocationFacts {
    pub const fn bytes(self) -> usize {
        self.bytes
    }
    pub const fn requests(self) -> usize {
        self.requests
    }
    pub(crate) const fn empty() -> Self {
        Self {
            bytes: 0,
            requests: 0,
        }
    }
    pub(crate) const fn layout(layout: Layout) -> Self {
        Self {
            bytes: layout.size(),
            requests: if layout.size() == 0 { 0 } else { 1 },
        }
    }
    fn plus(self, other: Self) -> Result<Self, KernelFailure> {
        Ok(Self {
            bytes: add(self.bytes, other.bytes)?,
            requests: add(self.requests, other.requests)?,
        })
    }
    fn times(self, count: usize) -> Result<Self, KernelFailure> {
        Ok(Self {
            bytes: multiply(self.bytes, count)?,
            requests: multiply(self.requests, count)?,
        })
    }
}

/// Pure preparation prefix. The caller funds this BEFORE the first flush.
/// Actual callback and destructor requests remain the caller's own premise.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SourceCustodyPrefixFacts {
    requests: SourceCustodyAllocationFacts,
    failure_retained_upper: usize,
}
impl SourceCustodyPrefixFacts {
    pub const fn requests(self) -> SourceCustodyAllocationFacts {
        self.requests
    }
    pub const fn failure_retained_upper(self) -> usize {
        self.failure_retained_upper
    }
}
pub const fn source_custody_prefix_facts() -> SourceCustodyPrefixFacts {
    SourceCustodyPrefixFacts {
        requests: SourceCustodyAllocationFacts {
            bytes: crate::MAX_ROW_ERROR_MESSAGE_BYTES,
            requests: 1,
        },
        failure_retained_upper: crate::MAX_ROW_ERROR_MESSAGE_BYTES,
    }
}

/// Typed host requests and GLOBAL requests are separately paid responsibilities.
/// Construction includes temporary descriptor tables. Only owner records
/// that follow the resulting buffers or the bufferless root stay charged.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SourceCustodyRequestFacts {
    typed: SourceCustodyAllocationFacts,
    global: SourceCustodyAllocationFacts,
    typed_peak_upper: usize,
    typed_retained_upper: usize,
    global_peak_upper: usize,
    global_retained_upper: usize,
}
impl SourceCustodyRequestFacts {
    pub const fn typed(self) -> SourceCustodyAllocationFacts {
        self.typed
    }
    pub const fn global(self) -> SourceCustodyAllocationFacts {
        self.global
    }
    pub const fn typed_peak_upper(self) -> usize {
        self.typed_peak_upper
    }
    pub const fn typed_retained_upper(self) -> usize {
        self.typed_retained_upper
    }
    pub const fn global_peak_upper(self) -> usize {
        self.global_peak_upper
    }
    pub const fn global_retained_upper(self) -> usize {
        self.global_retained_upper
    }

    pub(crate) fn from_parts(
        typed: SourceCustodyAllocationFacts,
        global: SourceCustodyAllocationFacts,
        retained: usize,
    ) -> Result<Self, KernelFailure> {
        // Check the complete operation even though each payer remains separate.
        let _ = typed.plus(global)?;
        Ok(Self {
            typed,
            global,
            typed_peak_upper: typed.bytes,
            typed_retained_upper: typed.bytes,
            global_peak_upper: global.bytes,
            global_retained_upper: retained,
        })
    }
    pub(crate) fn owned(
        layout: Layout,
        allocator_bytes: usize,
    ) -> Result<Self, ScalarResourceError> {
        let bytes = layout
            .size()
            .checked_add(allocator_bytes)
            .ok_or(ScalarResourceError::Arithmetic)?;
        Ok(Self {
            typed: SourceCustodyAllocationFacts { bytes, requests: 2 },
            global: SourceCustodyAllocationFacts::empty(),
            typed_peak_upper: bytes,
            typed_retained_upper: bytes,
            global_peak_upper: 0,
            global_retained_upper: 0,
        })
    }
}

pub(crate) fn model_failure(cause: ScalarResourceError) -> KernelFailure {
    match cause {
        ScalarResourceError::Arithmetic => KernelFailure::ResourceExhausted,
        ScalarResourceError::SourceModel(detail) | ScalarResourceError::Invariant(detail) => {
            invalid(detail)
        }
    }
}
fn add(left: usize, right: usize) -> Result<usize, KernelFailure> {
    left.checked_add(right)
        .ok_or(KernelFailure::ResourceExhausted)
}
fn multiply(left: usize, right: usize) -> Result<usize, KernelFailure> {
    left.checked_mul(right)
        .ok_or(KernelFailure::ResourceExhausted)
}
fn table<T>(count: usize) -> Result<SourceCustodyAllocationFacts, KernelFailure> {
    Layout::array::<T>(count)
        .map(SourceCustodyAllocationFacts::layout)
        .map_err(|_| KernelFailure::ResourceExhausted)
}
fn shared(payload: Layout) -> Result<SourceCustodyAllocationFacts, KernelFailure> {
    arc_layout(payload)
        .map(SourceCustodyAllocationFacts::layout)
        .map_err(|_| KernelFailure::ResourceExhausted)
}

#[derive(Clone, Copy)]
pub(crate) enum SourceNodeRole {
    Root,
    Rebox,
    MapEntries,
    RunEnds,
}
pub(crate) struct RequestSourceNode<'a> {
    pub(crate) data_type: &'a DataType,
    pub(crate) data_buffers: usize,
    pub(crate) child_count: usize,
    pub(crate) nulls: Option<&'a NullBuffer>,
    pub(crate) header_fields: usize,
    pub(crate) body: Option<Layout>,
    pub(crate) role: SourceNodeRole,
}
/// Layouts originate from the custody author's actual private types.
pub(crate) struct SourceRequestPricing {
    pub(crate) group: Layout,
    pub(crate) custodian: Layout,
    pub(crate) bufferless: Layout,
}

/// Child summaries live on the same source visitor's call stack. No heap
/// stack, address deduplication, ArrayData, or value interpretation is needed.
#[derive(Clone, Copy)]
pub(crate) struct RequestSummary {
    clone_data: SourceCustodyAllocationFacts,
    cheap_validation: SourceCustodyAllocationFacts,
    to_data: SourceCustodyAllocationFacts,
    wrap: SourceCustodyAllocationFacts,
    make: SourceCustodyAllocationFacts,
    retained: usize,
}
impl RequestSummary {
    pub(crate) const fn empty() -> Self {
        let empty = SourceCustodyAllocationFacts::empty();
        Self {
            clone_data: empty,
            cheap_validation: empty,
            to_data: empty,
            wrap: empty,
            make: empty,
            retained: 0,
        }
    }
    pub(crate) fn plus(self, child: Self) -> Result<Self, KernelFailure> {
        Ok(Self {
            clone_data: self.clone_data.plus(child.clone_data)?,
            cheap_validation: self.cheap_validation.plus(child.cheap_validation)?,
            to_data: self.to_data.plus(child.to_data)?,
            wrap: self.wrap.plus(child.wrap)?,
            make: self.make.plus(child.make)?,
            retained: add(self.retained, child.retained)?,
        })
    }
    pub(crate) fn finish(
        self,
        pricing: &SourceRequestPricing,
        bufferless_root: bool,
    ) -> Result<SourceCustodyRequestFacts, KernelFailure> {
        let mut global = self.to_data.plus(self.wrap)?.plus(self.make)?;
        let mut retained = self.retained;
        if bufferless_root {
            global = global.plus(shared(pricing.bufferless)?)?;
            retained = add(retained, pricing.bufferless.size())?;
        }
        SourceCustodyRequestFacts::from_parts(
            SourceCustodyAllocationFacts::layout(pricing.group),
            global,
            retained,
        )
    }
}

fn datatype_clone<W: crate::array_backing_geometry::MetadataWork>(
    data_type: &DataType,
    work: &mut W,
) -> Result<SourceCustodyAllocationFacts, W::Error> {
    work.step()?;
    Ok(match data_type {
        DataType::Dictionary(key, value) => {
            SourceCustodyAllocationFacts::layout(Layout::new::<DataType>())
                .times(2)?
                .plus(datatype_clone(key, work)?)?
                .plus(datatype_clone(value, work)?)?
        }
        _ => SourceCustodyAllocationFacts::empty(),
    })
}
fn validation_table(data_type: &DataType) -> Result<SourceCustodyAllocationFacts, KernelFailure> {
    let count = match data_type {
        DataType::Null
        | DataType::Struct(_)
        | DataType::FixedSizeList(..)
        | DataType::RunEndEncoded(..) => 0,
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::ListView(_)
        | DataType::LargeListView(_)
        | DataType::Union(_, UnionMode::Dense) => 2,
        DataType::Dictionary(key, _) => return validation_table(key),
        _ => 1,
    };
    table::<BufferSpec>(count)
}

pub(crate) fn summarize_source_node<W: crate::array_backing_geometry::MetadataWork>(
    node: RequestSourceNode<'_>,
    children: RequestSummary,
    pricing: &SourceRequestPricing,
    work: &mut W,
) -> Result<RequestSummary, W::Error> {
    let has_validity = node.nulls.is_some_and(|n| {
        n.null_count() != 0
            || (matches!(node.role, SourceNodeRole::Root) && node.data_type.is_primitive())
    });
    summarize_source_node_with_validity(node, children, pricing, has_validity, work)
}

fn summarize_source_node_with_validity<W: crate::array_backing_geometry::MetadataWork>(
    node: RequestSourceNode<'_>,
    children: RequestSummary,
    pricing: &SourceRequestPricing,
    has_validity: bool,
    work: &mut W,
) -> Result<RequestSummary, W::Error> {
    let buffers = table::<Buffer>(node.data_buffers)?;
    let child_table = table::<ArrayData>(node.child_count)?;
    let kind_clone = datatype_clone(node.data_type, work)?;
    let clone_data = kind_clone
        .plus(buffers)?
        .plus(child_table)?
        .plus(children.clone_data)?;
    let cheap_validation = validation_table(node.data_type)?.plus(children.cheap_validation)?;
    // Include force_validate's lawful superset. Cheap child validation recurses;
    // only this build root runs its full null/value checks.
    let mut validation = cheap_validation;
    if let DataType::FixedSizeList(field, width) = node.data_type
        && !field.is_nullable()
        && let Some(nulls) = node.nulls
    {
        let width = usize::try_from(*width)
            .map_err(|_| invalid("source FixedSizeList has a negative Arrow width"))?;
        let bits = multiply(nulls.len(), width)?;
        let bytes = bits / 8 + usize::from(bits % 8 != 0);
        validation = validation.plus(table::<u8>(bytes)?)?;
    }
    if matches!(node.data_type, DataType::RunEndEncoded(..)) {
        validation = validation.plus(table::<Buffer>(1)?)?;
    }

    let mut header = kind_clone;
    match node.data_type {
        DataType::Struct(_) => header = header.plus(table::<ArrayRef>(node.child_count)?)?,
        DataType::Map(..) => header = header.plus(table::<ArrayRef>(node.header_fields)?)?,
        DataType::Union(fields, _) => {
            for (id, _) in fields.iter() {
                work.step()?;
                if id < 0 {
                    return Err(invalid("source Union has a negative Arrow field id").into());
                }
            }
        }
        _ => {}
    }
    let into_data = buffers.plus(child_table)?;
    let mut to_data = header
        .plus(into_data)?
        .plus(children.to_data)?
        .plus(validation)?;
    if let DataType::Dictionary(key, _) = node.data_type {
        to_data = to_data.plus(validation_table(key)?)?;
    }

    let customs = SourceCustodyAllocationFacts::layout(pricing.custodian)
        .times(add(node.data_buffers, usize::from(has_validity))?)?;
    let retained = add(children.retained, customs.bytes)?;
    let wrap = buffers
        .plus(child_table)?
        .plus(customs)?
        .plus(clone_data)?
        .plus(children.wrap)?
        .plus(validation)?;

    let make = if matches!(node.role, SourceNodeRole::RunEnds) {
        SourceCustodyAllocationFacts::empty()
    } else {
        let mut make = children.make;
        if matches!(node.role, SourceNodeRole::Root | SourceNodeRole::Rebox) {
            let body = node
                .body
                .ok_or_else(|| invalid("source custody lacks its actual Arrow rebox layout"))?;
            make = make.plus(shared(body)?)?;
        }
        match node.data_type {
            DataType::Struct(_) => {
                make = make.plus(table::<ArrayRef>(node.child_count)?)?;
            }
            DataType::FixedSizeList(..) => make = make.plus(children.clone_data)?,
            DataType::Utf8View | DataType::BinaryView => {
                let count = node
                    .data_buffers
                    .checked_sub(1)
                    .ok_or(KernelFailure::ResourceExhausted)?;
                let table =
                    Layout::array::<Buffer>(count).map_err(|_| KernelFailure::ResourceExhausted)?;
                make = make.plus(shared(table)?)?;
            }
            _ => {}
        }
        make
    };
    Ok(RequestSummary {
        clone_data,
        cheap_validation,
        to_data,
        wrap,
        make,
        retained,
    })
}

struct FlatIpcMetadataWork;

impl crate::array_backing_geometry::MetadataWork for FlatIpcMetadataWork {
    type Error = KernelFailure;

    fn step(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }
}

pub(crate) fn flat_ipc_request_upper(
    data_type: &DataType,
    max_variadic_buffers: usize,
    global_minimum_size: usize,
    pricing: &SourceRequestPricing,
) -> Result<SourceCustodyRequestFacts, KernelFailure> {
    let summarize = |data_type, data_buffers, child_count, body, children| {
        // These layouts only rewrap a possible validity buffer. They do not
        // construct a bitmap from a parent row span.
        summarize_source_node_with_validity(
            RequestSourceNode {
                data_type,
                data_buffers,
                child_count,
                nulls: None,
                header_fields: 0,
                body: Some(body),
                role: SourceNodeRole::Rebox,
            },
            children,
            pricing,
            true,
            &mut FlatIpcMetadataWork,
        )
    };
    let mut summary = match data_type {
        DataType::Utf8View => summarize(
            data_type,
            add(1, max_variadic_buffers)?,
            0,
            Layout::new::<StringViewArray>(),
            RequestSummary::empty(),
        )?,
        DataType::Dictionary(keys, values)
            if keys.as_ref() == &DataType::Int32
                && values.as_ref() == &DataType::Utf8
                && max_variadic_buffers == 0 =>
        {
            let values = summarize(
                values.as_ref(),
                2,
                0,
                Layout::new::<StringArray>(),
                RequestSummary::empty(),
            )?;
            summarize(
                data_type,
                1,
                1,
                Layout::new::<DictionaryArray<Int32Type>>(),
                values,
            )?
        }
        _ => return Err(invalid("unsupported flat IPC source custody layout")),
    };
    if data_type == &DataType::Utf8View && pricing.custodian.size() < global_minimum_size {
        // Skip process-only owner records in the size-banded IPC estimate.
        let excluded = SourceCustodyAllocationFacts::layout(pricing.custodian)
            .times(add(max_variadic_buffers, 2)?)?;
        summary.wrap.bytes -= excluded.bytes;
        summary.wrap.requests -= excluded.requests;
        summary.retained -= excluded.bytes;
    }
    summary.finish(pricing, false)
}

#[cfg(test)]
mod tests;

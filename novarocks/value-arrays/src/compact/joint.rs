// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Storage shared across view leaves within a single retained row set.

use super::{
    Group, Reference, RegionKey, Row, append_reference_range, array_layout, arrow_raw,
    copied_region, extent, merge_reference_ranges, reserve, sort, validate_address,
    validate_region_count,
};
use crate::{
    ByteLayout, ValueError, ValueFailure, ValueViolation,
    control::{Growth, Work},
    storage::OwnerFacts,
};
use arrow_array::{ArrayRef, BinaryViewArray, StringViewArray};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use novarocks_type_contract::owned_resources::layout::arc_layout;
use std::alloc::Layout;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RetainedViewGeometry {
    /// Capacity of the reachable view objects' entire body buffer tables.
    /// None means at least one allocation is foreign with unknown capacity.
    pub backing_capacity: Option<u128>,
    /// Union of all referenced long-value byte intervals, counted by allocation.
    pub referenced_bytes: u128,
    /// Capacity of view descriptors, validity, and buffer tables.
    pub view_structure_capacity: Option<u128>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ViewBackingRetention {
    BorrowUsed,
    CopyReferenced,
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum StorageKind {
    Body,
    Structure,
    BufferTable,
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Storage {
    kind: StorageKind,
    address: usize,
    capacity: Option<usize>,
}

impl Storage {
    fn buffer(kind: StorageKind, buffer: &Buffer, owner: OwnerFacts) -> Result<Self, ValueError> {
        let end = buffer
            .ptr_offset()
            .checked_add(buffer.len())
            .ok_or_else(|| extent(None))?;
        if owner.full_capacity.is_some_and(|capacity| end > capacity) {
            return Err(ValueError::Invariant(ValueViolation::Bounds));
        }
        Ok(Self {
            kind,
            address: buffer.data_ptr().as_ptr() as usize,
            capacity: owner.full_capacity,
        })
    }
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Use {
    leaf: usize,
    key: RegionKey,
    row: usize,
    offset: usize,
}

/// Joint plan for dense, already selected view leaves of one retention object.
/// The caller owns container reachability and the choice of whether to copy.
/// Planning owns no runtime permission. Each output owns its new descriptors,
/// bitmap and buffer table, and a copied body can be shared across all leaves.
pub struct CompactViewLeaves {
    sources: Vec<ArrayRef>,
    references: Vec<Reference>,
    groups: Vec<Group>,
    geometry: RetainedViewGeometry,
}

impl CompactViewLeaves {
    /// Capacity comes from the actual allocation author. An Arrow buffer's
    /// declared capacity can describe only the accessible prefix of a foreign
    /// allocation, so it cannot establish the full capacity here.
    pub fn plan_observed<E>(
        sources: &[ArrayRef],
        mut owner_facts: impl FnMut(&Buffer) -> OwnerFacts,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<Self, ValueFailure<E>> {
        let mut held = Vec::new();
        reserve(&mut held, sources.len(), growth)?;
        let mut rows = 0usize;
        let mut storage_count = 0usize;
        for source in sources {
            work(1).map_err(ValueFailure::Caller)?;
            let (_, buffers) = arrow_raw::view_parts(source.as_ref())?;
            rows = rows.checked_add(source.len()).ok_or_else(|| extent(None))?;
            storage_count = storage_count
                .checked_add(buffers.len())
                .and_then(|n| n.checked_add(3))
                .ok_or_else(|| extent(None))?;
            held.push(source.clone());
        }
        let mut storage = Vec::new();
        reserve(&mut storage, storage_count, growth)?;
        let mut references = Vec::new();
        reserve(&mut references, rows, growth)?;
        for (leaf, source) in held.iter().enumerate() {
            let (descriptors, buffers) = arrow_raw::view_parts(source.as_ref())?;
            storage.push(Storage::buffer(
                StorageKind::Structure,
                descriptors.inner(),
                owner_facts(descriptors.inner()),
            )?);
            if let Some(nulls) = source.nulls() {
                storage.push(Storage::buffer(
                    StorageKind::Structure,
                    nulls.buffer(),
                    owner_facts(nulls.buffer()),
                )?);
            }
            storage.push(Storage {
                kind: StorageKind::BufferTable,
                address: buffers.as_ptr() as usize,
                capacity: Some(holder(array_layout::<Buffer>(buffers.len())?)?.size()),
            });
            for buffer in buffers {
                work(1).map_err(ValueFailure::Caller)?;
                storage.push(Storage::buffer(
                    StorageKind::Body,
                    buffer,
                    owner_facts(buffer),
                )?);
            }
            for row in 0..source.len() {
                work(1).map_err(ValueFailure::Caller)?;
                if let Some((region, offset, len)) =
                    arrow_raw::view_external_location(source.as_ref(), row)?
                {
                    let buffer = &buffers[region];
                    let start = buffer
                        .ptr_offset()
                        .checked_add(offset)
                        .ok_or_else(|| extent(None))?;
                    references.push(Reference {
                        base: buffer.data_ptr().as_ptr() as usize,
                        start,
                        end: start.checked_add(len).ok_or_else(|| extent(None))?,
                        leaf,
                        row,
                        region,
                    });
                }
            }
        }
        sort(&mut storage, growth, work)?;
        sort(&mut references, growth, work)?;
        let groups = merge_reference_ranges(&references, growth, work)?;
        let mut referenced_bytes = 0u128;
        for group in &groups {
            work(1).map_err(ValueFailure::Caller)?;
            referenced_bytes += (group.end - group.start) as u128;
        }
        let (body, structure) = capacity(&storage, work)?;
        Ok(Self {
            sources: held,
            references,
            groups,
            geometry: RetainedViewGeometry {
                backing_capacity: body,
                referenced_bytes,
                view_structure_capacity: structure,
            },
        })
    }

    pub fn geometry(&self) -> RetainedViewGeometry {
        self.geometry
    }

    pub fn execute_observed<E>(
        &self,
        retention: ViewBackingRetention,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<Vec<ArrayRef>, ValueFailure<E>> {
        let mut uses = Vec::new();
        reserve(&mut uses, self.references.len(), growth)?;
        let copies = match retention {
            ViewBackingRetention::CopyReferenced => {
                self.copy_referenced(&mut uses, growth, work)?
            }
            ViewBackingRetention::BorrowUsed => {
                for reference in &self.references {
                    work(1).map_err(ValueFailure::Caller)?;
                    let (_, buffers) =
                        arrow_raw::view_parts(self.sources[reference.leaf].as_ref())?;
                    let original = &buffers[reference.region];
                    uses.push(Use {
                        leaf: reference.leaf,
                        key: RegionKey {
                            copied: false,
                            source: reference.region,
                            offset: 0,
                            len: original.len(),
                        },
                        row: reference.row,
                        offset: reference.start - original.ptr_offset(),
                    });
                }
                Vec::new()
            }
        };
        sort(&mut uses, growth, work)?;
        let mut output = Vec::new();
        reserve(&mut output, self.sources.len(), growth)?;
        let mut uses = uses.as_slice();
        for (leaf, source) in self.sources.iter().enumerate() {
            let count = uses.partition_point(|usage| usage.leaf == leaf);
            let (leaf_uses, remaining) = uses.split_at(count);
            uses = remaining;
            output.push(compact_leaf(source, leaf_uses, &copies, growth, work)?);
        }
        Ok(output)
    }

    fn copy_referenced<E>(
        &self,
        uses: &mut Vec<Use>,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<Vec<Buffer>, ValueFailure<E>> {
        // Pack disjoint ranges without copying gaps. A compact page may
        // otherwise expose one Arrow buffer header per selected row to
        // downstream gather, custody, and exchange. Use a separate block
        // when rebasing the next range would exceed the signed view offset.
        const MAX_PACKED_BYTES: usize = i32::MAX as usize;
        let mut copies = Vec::new();
        let mut remaining = self.groups.as_slice();
        while let Some((first, following)) = remaining.split_first() {
            let mut bytes = first.end - first.start;
            let mut group_count = 1;
            for group in following {
                work(1).map_err(ValueFailure::Caller)?;
                let size = group.end - group.start;
                if bytes > MAX_PACKED_BYTES || size > MAX_PACKED_BYTES - bytes {
                    break;
                }
                bytes += size;
                group_count += 1;
            }
            let (groups, rest) = remaining.split_at(group_count);
            remaining = rest;
            let copy_index = copies.len();
            if copy_index == copies.capacity() {
                let capacity = copy_index.saturating_mul(2).max(1);
                reserve(&mut copies, capacity, growth)?;
            }
            let mut output = Vec::new();
            reserve(&mut output, bytes, growth)?;
            for group in groups {
                let references = &self.references[group.first..group.past];
                let start_in_block = output.len();
                append_reference_range(
                    group,
                    references,
                    |reference| {
                        arrow_raw::byte_span(self.sources[reference.leaf].as_ref(), reference.row)
                    },
                    &mut output,
                    work,
                )?;
                for reference in references {
                    work(1).map_err(ValueFailure::Caller)?;
                    let (key, offset) = if bytes <= MAX_PACKED_BYTES {
                        (
                            RegionKey {
                                copied: true,
                                source: copy_index,
                                offset: 0,
                                len: bytes,
                            },
                            start_in_block + (reference.start - group.start),
                        )
                    } else {
                        // One original group can span more than the offset
                        // limit while every value's original window fits.
                        let (_, buffers) =
                            arrow_raw::view_parts(self.sources[reference.leaf].as_ref())?;
                        copied_region(copy_index, group, &buffers[reference.region], reference)
                    };
                    uses.push(Use {
                        leaf: reference.leaf,
                        key,
                        row: reference.row,
                        offset,
                    });
                }
            }
            copies.push(Buffer::from_vec(output));
        }
        Ok(copies)
    }
}

fn holder(payload: Layout) -> Result<Layout, ValueError> {
    arc_layout(payload).map_err(|_| extent(None))
}

fn capacity<E>(
    sorted: &[Storage],
    work: &mut Work<'_, E>,
) -> Result<(Option<u128>, Option<u128>), ValueFailure<E>> {
    let mut body = Some(0u128);
    let mut structure = Some(0u128);
    for allocation in sorted.chunk_by(|a, b| a.kind == b.kind && a.address == b.address) {
        let mut maximum = 0;
        let mut known = true;
        for owner in allocation {
            work(1).map_err(ValueFailure::Caller)?;
            match owner.capacity {
                Some(bytes) => maximum = maximum.max(bytes),
                None => known = false,
            }
        }
        let sum = match allocation[0].kind {
            StorageKind::Body => &mut body,
            StorageKind::Structure | StorageKind::BufferTable => &mut structure,
        };
        *sum = sum.filter(|_| known).map(|total| total + maximum as u128);
    }
    Ok((body, structure))
}

fn compact_leaf<E>(
    source: &ArrayRef,
    uses: &[Use],
    copies: &[Buffer],
    growth: &mut Growth<'_, E>,
    work: &mut Work<'_, E>,
) -> Result<ArrayRef, ValueFailure<E>> {
    let layout = ByteLayout::from_data_type(source.data_type())
        .filter(|layout| layout.is_view())
        .ok_or(ValueError::Invariant(ValueViolation::Layout))?;
    let (_, original) = arrow_raw::view_parts(source.as_ref())?;
    let mut rows = Vec::new();
    reserve(&mut rows, source.len(), growth)?;
    while rows.len() < source.len() {
        let end = rows.len().saturating_add(super::SORT_RUN).min(source.len());
        work(end - rows.len()).map_err(ValueFailure::Caller)?;
        rows.resize(end, Row::default());
    }
    let mut regions = Vec::new();
    for region in uses.chunk_by(|a, b| a.key == b.key) {
        let key = region[0].key;
        let buffer = if key.copied {
            &copies[key.source]
        } else {
            &original[key.source]
        };
        let count = regions.len().checked_add(1).ok_or_else(|| extent(None))?;
        validate_region_count(count)?;
        // The final table keeps exactly one entry per effective byte window.
        if count > regions.capacity() {
            let next = regions.capacity().saturating_mul(2).max(count);
            reserve(&mut regions, next, growth)?;
        }
        regions.push(buffer.slice_with_length(key.offset, key.len));
        for usage in region {
            work(1).map_err(ValueFailure::Caller)?;
            rows[usage.row] = Row {
                region: count - 1,
                offset: usage.offset,
            };
        }
    }
    let mut views = Vec::new();
    reserve(&mut views, source.len(), growth)?;
    let mut validity = Vec::new();
    let nulls = source.null_count();
    if nulls > 0 {
        reserve(&mut validity, source.len().div_ceil(8), growth)?;
    }
    for (row, plan) in rows.iter().enumerate() {
        work(1).map_err(ValueFailure::Caller)?;
        if nulls > 0 {
            if row % 8 == 0 {
                validity.push(0u8);
            }
            if !source.is_null(row) {
                validity[row / 8] |= 1 << (row % 8);
            }
        }
        views.push(match arrow_raw::byte_span(source.as_ref(), row)? {
            None => arrow_raw::inline_view(&[])?,
            Some(arrow_raw::ByteSpan::Inline(bytes)) => arrow_raw::inline_view(bytes)?,
            Some(span) => {
                validate_address(layout, span.bytes().len(), plan.offset)?;
                arrow_raw::external_view(layout, span.bytes(), plan.region, plan.offset)?
            }
        });
    }
    let validity = if nulls > 0 {
        let bits = BooleanBuffer::new(Buffer::from_vec(validity), 0, source.len());
        // SAFETY: copied each logical validity bit from the same source.
        Some(unsafe { NullBuffer::new_unchecked(bits, nulls) })
    } else {
        None
    };
    growth(holder(array_layout::<Buffer>(regions.len())?)?).map_err(ValueFailure::Caller)?;
    let object = match layout {
        ByteLayout::Utf8View => Layout::new::<StringViewArray>(),
        ByteLayout::BinaryView => Layout::new::<BinaryViewArray>(),
        _ => return Err(ValueError::Invariant(ValueViolation::Layout).into()),
    };
    growth(holder(object)?).map_err(ValueFailure::Caller)?;
    // SAFETY: each descriptor names the same bytes as its valid source row
    // within a checked borrowed or copied region. Validity has exactly that
    // row domain, and NULL and inlined slots have legal descriptors.
    unsafe { arrow_raw::make_view_unchecked(layout, views.into(), regions, validity) }
        .map_err(Into::into)
}

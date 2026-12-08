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

//! Storage shared across view and dictionary leaves of a retained row set.

use super::{
    Group, Reference, RegionKey, Row, append_reference_range, array_layout, arrow_raw,
    copied_region, dictionary, extent, merge_reference_ranges, reserve, sort, validate_address,
    validate_region_count,
};
use crate::{
    ByteLayout, ValueError, ValueFailure, ValueViolation,
    control::{Growth, Work},
    storage::OwnerFacts,
};
use arrow_array::{Array, ArrayRef, BinaryViewArray, StringViewArray};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use novarocks_type_contract::owned_resources::layout::arc_layout;
use std::alloc::Layout;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RetainedViewGeometry {
    /// Capacity of the held value body allocations, deduplicated across leaves.
    /// None means at least one allocation is foreign with unknown capacity.
    pub backing_capacity: Option<u128>,
    /// Union of all referenced non-inline byte intervals, counted by allocation.
    pub referenced_bytes: u128,
    /// Capacity of keys, offsets, descriptors, validity, and buffer tables.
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

struct DictionaryViewCopies {
    sourced: Vec<(Reference, dictionary::PackedRange)>,
    remaining: Vec<Reference>,
    groups: Vec<Group>,
}

/// Joint plan for dense, already selected leaves of one retention object.
/// The caller owns container reachability and the choice of whether to copy.
/// Planning owns no runtime permission. Each output owns its new descriptors,
/// bitmap and buffer table, and a copied body can be shared across all leaves.
pub struct CompactViewLeaves {
    sources: Vec<ArrayRef>,
    references: Vec<Reference>,
    groups: Vec<Group>,
    dictionaries: Vec<dictionary::BottomPlan>,
    dictionary_view_copies: Option<DictionaryViewCopies>,
    geometry: RetainedViewGeometry,
    copied_body_bytes: u128,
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
            let buffers = if dictionary::is_string_dictionary(source.data_type()) {
                2
            } else {
                arrow_raw::view_parts(source.as_ref())?.1.len()
            };
            rows = rows.checked_add(source.len()).ok_or_else(|| extent(None))?;
            storage_count = storage_count
                .checked_add(buffers)
                .and_then(|n| n.checked_add(3))
                .ok_or_else(|| extent(None))?;
            held.push(source.clone());
        }
        let mut storage = Vec::new();
        reserve(&mut storage, storage_count, growth)?;
        let mut references = Vec::new();
        reserve(&mut references, rows, growth)?;
        let mut contains_dictionaries = false;
        for (leaf, source) in held.iter().enumerate() {
            if dictionary::is_string_dictionary(source.data_type()) {
                contains_dictionaries = true;
                let (keys, values) = arrow_raw::source_dictionary(source)?;
                let (offsets, body) = dictionary::offset_buffers(values)?;
                for buffer in [keys.values().inner(), offsets]
                    .into_iter()
                    .chain(keys.nulls().map(NullBuffer::buffer))
                    .chain(values.nulls().map(NullBuffer::buffer))
                {
                    work(1).map_err(ValueFailure::Caller)?;
                    storage.push(Storage::buffer(
                        StorageKind::Structure,
                        buffer,
                        owner_facts(buffer),
                    )?);
                }
                storage.push(Storage::buffer(StorageKind::Body, body, owner_facts(body))?);
                for (row, key) in keys.iter().enumerate() {
                    work(1).map_err(ValueFailure::Caller)?;
                    let Some(key) = key else { continue };
                    let key = usize::try_from(key)
                        .map_err(|_| ValueError::Invariant(ValueViolation::Bounds))?;
                    if let Some(arrow_raw::ByteSpan::Region { offset, len, .. }) =
                        arrow_raw::byte_span(values.as_ref(), key)?
                        && len != 0
                    {
                        references.push(reference(body, offset, len, leaf, row, 0)?);
                    }
                }
                continue;
            }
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
                    references.push(reference(buffer, offset, len, leaf, row, region)?);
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
        // View compaction uses its existing region packing. Dictionary
        // offsets require contiguous per-bottom bytes, rebuilt separately
        // in original key order for every alias of that bottom.
        let groups = if contains_dictionaries {
            let mut past = 0;
            for index in 0..references.len() {
                work(1).map_err(ValueFailure::Caller)?;
                if !dictionary::is_string_dictionary(held[references[index].leaf].data_type()) {
                    references[past] = references[index];
                    past += 1;
                }
            }
            references.truncate(past);
            merge_reference_ranges(&references, growth, work)?
        } else {
            groups
        };
        let (body, structure) = capacity(&storage, work)?;
        let (dictionaries, dictionary_ranges) = if contains_dictionaries {
            dictionary::plan_bottoms(&held, growth, work)?
        } else {
            (Vec::new(), Vec::new())
        };
        let dictionary_view_copies =
            dictionary_view_copies(&references, &dictionary_ranges, growth, work)?;
        let mut copied_body_bytes = 0u128;
        for bottom in &dictionaries {
            work(1).map_err(ValueFailure::Caller)?;
            copied_body_bytes += bottom.copied_body_bytes() as u128;
        }
        let new_view_groups = dictionary_view_copies
            .as_ref()
            .map_or(groups.as_slice(), |plan| plan.groups.as_slice());
        for group in new_view_groups {
            work(1).map_err(ValueFailure::Caller)?;
            copied_body_bytes += (group.end - group.start) as u128;
        }
        Ok(Self {
            sources: held,
            references,
            groups,
            dictionaries,
            dictionary_view_copies,
            geometry: RetainedViewGeometry {
                backing_capacity: body,
                referenced_bytes,
                view_structure_capacity: structure,
            },
            copied_body_bytes,
        })
    }

    pub fn geometry(&self) -> RetainedViewGeometry {
        self.geometry
    }

    /// The exact copied body length required by CopyReferenced, after sharing
    /// dictionary bottoms and supplying covered view intervals from them. The
    /// actual output can hold more capacity once structures are included.
    pub const fn copied_body_bytes(&self) -> u128 {
        self.copied_body_bytes
    }

    pub fn execute_observed<E>(
        &self,
        retention: ViewBackingRetention,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<Vec<ArrayRef>, ValueFailure<E>> {
        let mut uses = Vec::new();
        reserve(&mut uses, self.references.len(), growth)?;
        let bottoms = if retention == ViewBackingRetention::CopyReferenced {
            Some(dictionary::copy_bottoms(
                &self.sources,
                &self.dictionaries,
                growth,
                work,
            )?)
        } else {
            None
        };
        let copies = match retention {
            ViewBackingRetention::CopyReferenced => {
                let mut copies = Vec::new();
                let (references, groups) = if let Some(plan) = &self.dictionary_view_copies {
                    let bottoms = bottoms.as_deref().expect("copy mode has built its bottoms");
                    reserve(&mut copies, bottoms.len(), growth)?;
                    for bottom in bottoms {
                        work(1).map_err(ValueFailure::Caller)?;
                        copies.push(dictionary::offset_buffers(bottom)?.1.clone());
                    }
                    for (reference, range) in &plan.sourced {
                        work(1).map_err(ValueFailure::Caller)?;
                        let body = &copies[range.bottom];
                        let start = range.destination + (reference.start - range.start);
                        let (offset, len, relative) = if start <= i32::MAX as usize {
                            (0, body.len(), start)
                        } else {
                            (start, reference.end - reference.start, 0)
                        };
                        uses.push(Use {
                            leaf: reference.leaf,
                            key: RegionKey {
                                copied: true,
                                source: range.bottom,
                                offset,
                                len,
                            },
                            row: reference.row,
                            offset: relative,
                        });
                    }
                    (plan.remaining.as_slice(), plan.groups.as_slice())
                } else {
                    (self.references.as_slice(), self.groups.as_slice())
                };
                self.copy_referenced(references, groups, copies, &mut uses, growth, work)?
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
            if dictionary::is_string_dictionary(source.data_type()) {
                let copied = bottoms
                    .as_deref()
                    .map(|bottoms| (self.dictionaries.as_slice(), bottoms));
                output.push(dictionary::compact_leaf(source, copied, growth, work)?);
            } else {
                output.push(compact_leaf(source, leaf_uses, &copies, growth, work)?);
            }
        }
        Ok(output)
    }

    fn copy_referenced<E>(
        &self,
        references: &[Reference],
        groups: &[Group],
        mut copies: Vec<Buffer>,
        uses: &mut Vec<Use>,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<Vec<Buffer>, ValueFailure<E>> {
        // Pack disjoint ranges without copying gaps. A compact page may
        // otherwise expose one Arrow buffer header per selected row to
        // downstream gather, custody, and exchange. Use a separate block
        // when rebasing the next range would exceed the signed view offset.
        const MAX_PACKED_BYTES: usize = i32::MAX as usize;
        let mut remaining = groups;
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
                let references = &references[group.first..group.past];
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

/// A view covering a complete interval already copied for a dictionary can
/// use that actual allocation. Partial overlaps remain on the view packing
/// path because one descriptor requires one contiguous region.
fn dictionary_view_copies<E>(
    references: &[Reference],
    ranges: &[dictionary::PackedRange],
    growth: &mut Growth<'_, E>,
    work: &mut Work<'_, E>,
) -> Result<Option<DictionaryViewCopies>, ValueFailure<E>> {
    if references.is_empty() || ranges.is_empty() {
        return Ok(None);
    }
    let mut sourced = Vec::new();
    let mut ranges = ranges.iter().copied().peekable();
    let mut widest: Option<dictionary::PackedRange> = None;
    for reference in references {
        work(1).map_err(ValueFailure::Caller)?;
        while let Some(candidate) =
            ranges.next_if(|range| (range.base, range.start) <= (reference.base, reference.start))
        {
            work(1).map_err(ValueFailure::Caller)?;
            if widest.is_none_or(|old| old.base != candidate.base || old.end < candidate.end) {
                widest = Some(candidate);
            }
        }
        if let Some(range) = widest
            && range.base == reference.base
            && reference.end <= range.end
        {
            if sourced.len() == sourced.capacity() {
                let capacity = sourced.len().saturating_mul(2).max(1).min(references.len());
                reserve(&mut sourced, capacity, growth)?;
            }
            sourced.push((*reference, range));
        }
    }
    if sourced.is_empty() {
        return Ok(None);
    }
    let mut remaining = Vec::new();
    reserve(&mut remaining, references.len() - sourced.len(), growth)?;
    let mut covered = sourced.iter().peekable();
    for &reference in references {
        work(1).map_err(ValueFailure::Caller)?;
        if covered
            .next_if(|(expected, _)| *expected == reference)
            .is_none()
        {
            remaining.push(reference);
        }
    }
    let groups = merge_reference_ranges(&remaining, growth, work)?;
    Ok(Some(DictionaryViewCopies {
        sourced,
        remaining,
        groups,
    }))
}

fn reference(
    buffer: &Buffer,
    offset: usize,
    len: usize,
    leaf: usize,
    row: usize,
    region: usize,
) -> Result<Reference, ValueError> {
    let start = buffer
        .ptr_offset()
        .checked_add(offset)
        .ok_or_else(|| extent(None))?;
    Ok(Reference {
        base: buffer.data_ptr().as_ptr() as usize,
        start,
        end: start.checked_add(len).ok_or_else(|| extent(None))?,
        leaf,
        row,
        region,
    })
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

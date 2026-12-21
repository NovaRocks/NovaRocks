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

//! Frozen-layout byte construction. A row is published only by commit; every
//! refused operation rolls back that entire row. Scheduling belongs to callers.
use crate::arrow_raw::{self, ByteSpan};
use crate::control::{Allocation, Growth, Work, allocate_direct, allocate_observed};
use crate::error::field_representation;
use crate::{ByteLayout, ValueError, ValueFailure, ValueViolation};
use allocator_api2::alloc::{Allocator, Global};
use allocator_api2::vec::Vec as AllocVec;
use arrow_array::{Array, ArrayRef};
use arrow_buffer::Buffer;
use novarocks_failure_types::RepresentationBoundary;
use std::alloc::Layout;
use std::ops::Range;

mod region_index;
use region_index::RegionIndex;

const BLOCK_TARGET: usize = 64 * 1024;
const COPY_CHECKPOINT: usize = 64 * 1024;

/// A bounded inline plan for the builder's own storage. It includes the view
/// publication-region table: reserve_planned_observed allocates and holds that
/// table before appending, and finish_observed consumes it without another
/// growth request. Arrow's private wrapping metadata remains outside this plan.
#[derive(Clone, Debug, Default)]
pub struct PlannedLayouts {
    layouts: [Option<Layout>; 6],
    len: usize,
}

impl PlannedLayouts {
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn iter(&self) -> impl Iterator<Item = &Layout> {
        self.layouts.iter().flatten()
    }

    fn push<T>(&mut self, count: usize) -> Result<(), ValueError> {
        if count != 0 {
            self.layouts[self.len] = Some(planned_layout::<T>(count)?);
            self.len += 1;
        }
        Ok(())
    }
}

impl IntoIterator for PlannedLayouts {
    type Item = Layout;
    type IntoIter = std::iter::Flatten<std::array::IntoIter<Option<Layout>, 6>>;

    fn into_iter(self) -> Self::IntoIter {
        self.layouts.into_iter().flatten()
    }
}

#[derive(Debug)]
pub enum WriteFailure<E> {
    /// The current row fits an empty output, but not this output's real fields.
    Full,
    Failure(ValueFailure<E>),
}
impl<E> From<ValueError> for WriteFailure<E> {
    fn from(error: ValueError) -> Self {
        Self::Failure(error.into())
    }
}
impl<E> From<ValueFailure<E>> for WriteFailure<E> {
    fn from(error: ValueFailure<E>) -> Self {
        Self::Failure(error)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct BuildFacts {
    pub rows: usize,
    /// Logical volume includes repeated adopted values and can exceed the
    /// volume of all addressable payload storage.
    pub logical_bytes: u128,
    /// Actual bytes copied by writes, excluding rolled-back rows.
    pub copied_bytes: u128,
    /// Bytes copied from foreign-allocator buffers into standard Arrow
    /// buffers during publication, including offsets/descriptors/validity.
    pub publication_copied_bytes: u128,
    pub adopted_regions: usize,
    /// Sum of the mounted payload regions' declared capacities. Shared
    /// allocations may appear more than once; unknown owner capacity stays
    /// unknown and this is never a physical-retention ledger.
    pub declared_payload_capacity: u128,
}

pub struct BuiltArray {
    pub array: ArrayRef,
    pub facts: BuildFacts,
}

enum Region<A: Allocator> {
    Owned(AllocVec<u8, A>),
    Shared(Buffer),
}

/// Its actual mutable allocations use A. Publication transfers Global buffers
/// to standard Arrow storage; a foreign A is released after a standard copy.
pub struct ValueBuilder<A: Allocator + Clone + 'static = Global> {
    layout: ByteLayout,
    allocator: A,
    payload: AllocVec<u8, A>,
    offsets32: AllocVec<i32, A>,
    offsets64: AllocVec<i64, A>,
    views: AllocVec<u128, A>,
    validity: AllocVec<u8, A>,
    // Only the active prefix participates in Arrow addressing. Every slot
    // after it contains a cleared owned block available to a later row.
    regions: AllocVec<Region<A>, A>,
    active: usize,
    adopted: RegionIndex<A>,
    group: Option<RowMark>,
    single_output: bool,
    current: Option<usize>,
    rows: usize,
    null_count: usize,
    logical_bytes: u128,
    copied_bytes: u128,
    planned_payload_region: Option<usize>,
    publication_regions: Option<Vec<Buffer>>,
    _serial: std::marker::PhantomData<std::cell::Cell<()>>,
}

impl ValueBuilder<Global> {
    pub fn new(layout: ByteLayout) -> Self {
        Self::new_in(layout, Global)
    }

    /// Backing capacity that the Global builder transfers to a published view.
    /// Shared regions keep their original owners. The caller covers structure
    /// through `finish_structured_observed` and reconciles only after it returns.
    pub fn owned_view_backing_bytes_observed<E>(
        &self,
        work: &mut Work<'_, E>,
    ) -> Result<usize, ValueFailure<E>> {
        if !self.layout.is_view() {
            return Err(ValueError::Invariant(ValueViolation::Layout).into());
        }
        self.owned_backing_bytes_observed(work)
    }

    /// Bytes transferred by ordinary Global publication, excluding borrowed
    /// regions and independently observed publication structure.
    pub fn owned_backing_bytes_observed<E>(
        &self,
        work: &mut Work<'_, E>,
    ) -> Result<usize, ValueFailure<E>> {
        use novarocks_scalar_types::owned_resources::layout::LayoutResourceError;
        let add = |left: usize, right: usize| {
            left.checked_add(right)
                .ok_or(ValueError::Layout(LayoutResourceError::Arithmetic))
        };
        let validity = if self.null_count == 0 {
            0
        } else {
            self.validity.capacity()
        };
        if !self.layout.is_view() {
            let offsets = if matches!(self.layout, ByteLayout::Utf8 | ByteLayout::Binary) {
                Layout::array::<i32>(self.offsets32.capacity().max(1))
            } else {
                Layout::array::<i64>(self.offsets64.capacity().max(1))
            }
            .map_err(|_| ValueError::Layout(LayoutResourceError::Arithmetic))?;
            let payload = if self.payload.is_empty() {
                0
            } else {
                self.payload.capacity()
            };
            return Ok(add(add(offsets.size(), validity)?, payload)?);
        }
        if self.rows == 0 {
            return Ok(0);
        }
        let descriptors = Layout::array::<u128>(self.views.capacity())
            .map_err(|_| ValueError::Layout(LayoutResourceError::Arithmetic))?;
        let mut capacity = add(descriptors.size(), validity)?;
        for region in &self.regions[..self.active] {
            work(1).map_err(ValueFailure::Caller)?;
            if let Region::Owned(bytes) = region {
                capacity = add(capacity, bytes.capacity())?;
            }
        }
        Ok(capacity)
    }
}

impl<A: Allocator + Clone + 'static> ValueBuilder<A> {
    pub fn new_in(layout: ByteLayout, allocator: A) -> Self {
        Self {
            _serial: std::marker::PhantomData,
            layout,
            payload: AllocVec::new_in(allocator.clone()),
            offsets32: AllocVec::new_in(allocator.clone()),
            offsets64: AllocVec::new_in(allocator.clone()),
            views: AllocVec::new_in(allocator.clone()),
            validity: AllocVec::new_in(allocator.clone()),
            regions: AllocVec::new_in(allocator.clone()),
            active: 0,
            adopted: RegionIndex::new(allocator.clone()),
            group: None,
            single_output: false,
            allocator,
            current: None,
            rows: 0,
            null_count: 0,
            logical_bytes: 0,
            copied_bytes: 0,
            planned_payload_region: None,
            publication_regions: None,
        }
    }

    pub fn layout(&self) -> ByteLayout {
        self.layout
    }
    pub fn len(&self) -> usize {
        self.rows
    }
    /// Borrow a committed view row. The loan ends before any subsequent
    /// append or rollback and never exposes uncommitted row storage.
    pub fn view_value(&self, row: usize) -> Result<Option<&[u8]>, ValueError> {
        if !self.layout.is_view() {
            return Err(ValueError::Invariant(ValueViolation::Layout));
        }
        let raw = self
            .views
            .get(row)
            .ok_or(ValueError::Invariant(ValueViolation::Bounds))?;
        if self.validity[row / 8] & (1 << (row % 8)) == 0 {
            return Ok(None);
        }
        arrow_raw::view_value(raw, |index| {
            self.regions.get(index).map(|region| match region {
                Region::Owned(bytes) => bytes.as_slice(),
                Region::Shared(buffer) => buffer.as_slice(),
            })
        })
        .map(Some)
    }

    /// Copy a private view for a concurrent immutable reader. A refused
    /// snapshot leaves every committed row in the original builder intact.
    pub fn copy_view_observed<E>(
        &self,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<ValueBuilder, WriteFailure<E>> {
        if !self.layout.is_view() {
            return Err(ValueError::Invariant(ValueViolation::Layout).into());
        }
        let mut copy = ValueBuilder::new(self.layout);
        for row in 0..self.len() {
            if let Some(value) = self.view_value(row)? {
                let mut writer = copy.begin_row();
                // The source and destination share the same admitted layout.
                writer.write_admitted(value, growth, work)?;
                writer.commit(growth, work)?;
            } else {
                copy.append_null(growth, work)?;
            }
        }
        Ok(copy)
    }

    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// Plan exact initial capacity requests for append_array_value conversion.
    /// Offsets use the sum of output bytes. Views adopt long source regions;
    /// payload_bytes is the sum of copied inline bytes and region_bound bounds
    /// distinct adopted regions. One additional owned inline region is included
    /// automatically. The plan itself has no heap storage. Foreign-allocator
    /// publication copies remain separate finalization growth observations;
    /// their ordinary destination storage is not held by this mutable plan.
    pub fn planned_layouts(
        layout: ByteLayout,
        rows: usize,
        payload_bytes: usize,
        adopted_region_bound: usize,
    ) -> Result<PlannedLayouts, ValueError> {
        let counts = planned_counts(layout, rows, payload_bytes, adopted_region_bound)?;
        let mut plan = PlannedLayouts::default();
        if layout.is_view() {
            plan.push::<u128>(rows)?;
        } else if matches!(layout, ByteLayout::Utf8 | ByteLayout::Binary) {
            plan.push::<i32>(counts.offsets)?;
        } else {
            plan.push::<i64>(counts.offsets)?;
        }
        plan.push::<u8>(counts.validity)?;
        plan.push::<u8>(payload_bytes)?;
        if layout.is_view() {
            plan.push::<Region<A>>(counts.regions)?;
            plan.push::<region_index::Slot>(counts.regions.saturating_sub(1))?;
            plan.push::<Buffer>(counts.regions)?;
        }
        Ok(plan)
    }

    /// Prepare a pristine builder using the checked plan above. Allocation or
    /// control refusal leaves self pristine, so the same request can be retried
    /// without re-requesting retained storage. Only after every reservation
    /// succeeds does this builder take custody of the prepared vectors.
    ///
    /// The capacity guarantee covers append_array_value, NULLs and empty values
    /// within the supplied row/byte/region counts. General fragment writes may
    /// request additional storage through their ordinary growth callback.
    pub fn reserve_planned_observed<E>(
        &mut self,
        rows: usize,
        payload_bytes: usize,
        adopted_region_bound: usize,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<(), ValueFailure<E>> {
        self.reserve_planned_with_allocation(
            rows,
            payload_bytes,
            adopted_region_bound,
            growth,
            &mut allocate_direct,
            work,
        )
    }

    pub(crate) fn reserve_planned_with_allocation<E>(
        &mut self,
        rows: usize,
        payload_bytes: usize,
        adopted_region_bound: usize,
        growth: &mut Growth<'_, E>,
        allocation: &mut Allocation<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<(), ValueFailure<E>> {
        work(0).map_err(ValueFailure::Caller)?;
        if self.rows != 0
            || self.group.is_some()
            || self.payload.capacity() != 0
            || self.offsets32.capacity() != 0
            || self.offsets64.capacity() != 0
            || self.views.capacity() != 0
            || self.validity.capacity() != 0
            || self.regions.capacity() != 0
            || self.current.is_some()
            || self.planned_payload_region.is_some()
            || self.publication_regions.is_some()
        {
            return Err(ValueError::Invariant(ValueViolation::RowTransaction).into());
        }
        let counts = planned_counts(self.layout, rows, payload_bytes, adopted_region_bound)?;
        // Check the entire plan before the first allocation or growth request.
        Self::planned_layouts(self.layout, rows, payload_bytes, adopted_region_bound)?;
        let mut prepared = Self::new_in(self.layout, self.allocator.clone());
        prepared.single_output = self.single_output;
        if self.layout.is_view() {
            reserve_initial(&mut prepared.views, rows, growth, allocation, work)?;
        } else if matches!(self.layout, ByteLayout::Utf8 | ByteLayout::Binary) {
            reserve_initial(
                &mut prepared.offsets32,
                counts.offsets,
                growth,
                allocation,
                work,
            )?;
        } else {
            reserve_initial(
                &mut prepared.offsets64,
                counts.offsets,
                growth,
                allocation,
                work,
            )?;
        }
        reserve_initial(
            &mut prepared.validity,
            counts.validity,
            growth,
            allocation,
            work,
        )?;
        if self.layout.is_view() && rows != 0 {
            let mut inline = AllocVec::new_in(self.allocator.clone());
            reserve_initial(&mut inline, payload_bytes, growth, allocation, work)?;
            reserve_initial(
                &mut prepared.regions,
                counts.regions,
                growth,
                allocation,
                work,
            )?;
            prepared.regions.push(Region::Owned(inline));
            prepared.active = 1;
            prepared
                .adopted
                .prepare(adopted_region_bound, growth, allocation, work)?;
            prepared.current = Some(0);
            prepared.planned_payload_region = Some(0);
            let table_layout = planned_layout::<Buffer>(counts.regions)?;
            work(1).map_err(ValueFailure::Caller)?;
            growth(table_layout).map_err(ValueFailure::Caller)?;
            let mut publication = Vec::new();
            allocate_observed(table_layout, allocation, || {
                publication
                    .try_reserve_exact(counts.regions)
                    .map_err(|source| ValueError::Allocation {
                        requested: table_layout.size(),
                        source,
                    })
            })?;
            prepared.publication_regions = Some(publication);
        } else {
            reserve_initial(
                &mut prepared.payload,
                payload_bytes,
                growth,
                allocation,
                work,
            )?;
        }
        *self = prepared;
        Ok(())
    }

    /// Report exhausted View region addresses as a representation failure
    /// for callers that must produce one output. Splittable builders retain
    /// the original Full signal.
    pub fn single_output(mut self) -> Self {
        self.single_output = true;
        self
    }

    /// Start one parent row spanning zero or more committed byte values.
    pub fn begin_group(&mut self) -> Result<(), ValueError> {
        if self.group.is_some() {
            return Err(ValueError::Invariant(ValueViolation::RowTransaction));
        }
        self.group = Some(self.mark());
        Ok(())
    }

    pub fn commit_group(&mut self) -> Result<(), ValueError> {
        self.group
            .take()
            .ok_or(ValueError::Invariant(ValueViolation::RowTransaction))?;
        Ok(())
    }

    /// Drop the unfinished RowWriter first. On control refusal the caller
    /// must discard the unpublished result. Cleanup never requests capacity.
    pub fn rollback_group_observed<E>(
        &mut self,
        work: &mut Work<'_, E>,
    ) -> Result<(), ValueFailure<E>> {
        let mark = self
            .group
            .take()
            .ok_or(ValueError::Invariant(ValueViolation::RowTransaction))?;
        self.restore(&mark, work).map_err(ValueFailure::Caller)
    }

    fn mark(&self) -> RowMark {
        let current_len = self.current.map(|i| match &self.regions[i] {
            Region::Owned(bytes) => bytes.len(),
            Region::Shared(_) => unreachable!("current block is owned"),
        });
        RowMark {
            rows: self.rows,
            null_count: self.null_count,
            validity_tail: self.validity.last().copied(),
            logical_bytes: self.logical_bytes,
            payload: self.payload.len(),
            region_count: self.active,
            current: self.current,
            current_len,
            copied_bytes: self.copied_bytes,
        }
    }

    fn restore<E>(&mut self, mark: &RowMark, work: &mut Work<'_, E>) -> Result<(), E> {
        self.rows = mark.rows;
        self.null_count = mark.null_count;
        self.logical_bytes = mark.logical_bytes;
        self.copied_bytes = mark.copied_bytes;
        self.payload.truncate(mark.payload);
        // The first offset commit creates both the sentinel and the end.
        let offsets = if mark.rows == 0 || self.layout.is_view() {
            0
        } else {
            mark.rows + 1
        };
        self.offsets32.truncate(offsets);
        self.offsets64.truncate(offsets);
        self.views.truncate(mark.rows);
        self.validity.truncate(mark.rows.div_ceil(8));
        if let Some(tail) = mark.validity_tail {
            *self.validity.last_mut().expect("saved validity byte") = tail;
        }
        self.restore_regions(mark, work)
    }

    fn restore_regions<E>(&mut self, mark: &RowMark, work: &mut Work<'_, E>) -> Result<(), E> {
        self.current = mark.current;
        if let (Some(index), Some(len)) = (mark.current, mark.current_len) {
            let Region::Owned(bytes) = &mut self.regions[index] else {
                unreachable!()
            };
            bytes.truncate(len);
        }
        let mut observed = Ok(());
        while self.active > mark.region_count {
            if observed.is_ok() {
                observed = work(1);
            }
            self.active -= 1;
            match &mut self.regions[self.active] {
                Region::Owned(bytes) => bytes.clear(),
                Region::Shared(buffer) => {
                    self.adopted.pop(self.active, buffer);
                    self.regions.swap_remove(self.active);
                }
            }
        }
        observed
    }

    fn start_block<E>(
        &mut self,
        required: usize,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<usize, WriteFailure<E>> {
        let index = self.active;
        check_new_region(index, self.single_output)?;
        if index == self.regions.len() {
            reserve(&mut self.regions, 1, self.rows, self.single_output, growth)?;
            self.regions
                .push(Region::Owned(AllocVec::new_in(self.allocator.clone())));
        } else {
            for spare in index..self.regions.len() {
                work(1).map_err(ValueFailure::Caller)?;
                let Region::Owned(bytes) = &self.regions[spare] else {
                    unreachable!()
                };
                if bytes.capacity() >= required {
                    self.regions.swap(index, spare);
                    break;
                }
            }
        }
        self.active += 1;
        self.current = Some(index);
        Ok(index)
    }

    fn adopt<E>(
        &mut self,
        buffer: &Buffer,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<usize, WriteFailure<E>> {
        if let Some(index) = self.adopted.find(&self.regions, buffer, work)? {
            return Ok(index);
        }
        let index = self.active;
        check_new_region(index, self.single_output)?;
        reserve(&mut self.regions, 1, self.rows, self.single_output, growth)?;
        self.adopted
            .reserve_one(&self.regions, self.rows, self.single_output, growth, work)?;
        self.adopted.insert(index, buffer);
        let tail = self.regions.len();
        self.regions.push(Region::Shared(buffer.clone()));
        self.regions.swap(index, tail);
        self.active += 1;
        Ok(index)
    }

    pub fn begin_row(&mut self) -> RowWriter<'_, A> {
        let mark = self.mark();
        RowWriter {
            builder: self,
            mark,
            data: Pending::Empty,
            done: false,
        }
    }

    pub fn append_str<E>(
        &mut self,
        value: &str,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<(), WriteFailure<E>> {
        let mut row = self.begin_row();
        row.write_str(value, growth, work)?;
        row.commit(growth, work)
    }

    pub fn append_bytes<E>(
        &mut self,
        value: &[u8],
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<(), WriteFailure<E>> {
        let mut row = self.begin_row();
        row.write_bytes(value, growth, work)?;
        row.commit(growth, work)
    }

    pub fn append_null<E>(
        &mut self,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<(), WriteFailure<E>> {
        self.begin_row().commit_null(growth, work)
    }

    /// Adopt a value from a valid Arrow string/binary source without UTF8
    /// revalidation. A NULL source appends a logical NULL, not an empty value.
    pub fn append_array_value<E>(
        &mut self,
        source: &dyn Array,
        index: usize,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<(), WriteFailure<E>> {
        let mut row = self.begin_row();
        row.write_array_value(source, index, growth, work)?;
        row.commit(growth, work)
    }

    /// Publish with ordinary global allocation and no caller control policy.
    /// Foreign allocator buffers are copied; their original allocator releases
    /// the mutable storage. Owners requiring growth/cancellation observation
    /// use finish_observed instead.
    pub fn finish(self) -> Result<BuiltArray, ValueError> {
        self.finish_observed(
            &mut crate::control::global_growth,
            &mut crate::control::uncontrolled,
        )
        .map_err(ValueFailure::into_error)
    }

    /// Publish the committed prefix. Global buffers transfer to standard Arrow
    /// without recopying or a new payload-growth observation. Foreign buffers
    /// first observe the exact standard destination Layout and bounded copying;
    /// refusal drops all unpublished storage with its original allocator.
    /// Arrow's additional private headers remain a public-library boundary.
    pub fn finish_observed<E>(
        self,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<BuiltArray, ValueFailure<E>> {
        self.finish_structured_observed(growth, work, &mut |_| Ok(()))
    }
    pub fn finish_structured_observed<E>(
        mut self,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
        observe: &mut crate::control::StructureObserver<'_, E>,
    ) -> Result<BuiltArray, ValueFailure<E>> {
        if self.group.is_some() {
            return Err(ValueError::Invariant(ValueViolation::RowTransaction).into());
        }
        self.regions.truncate(self.active);
        let owners = if self.layout.is_view() {
            1 + if self.rows == 0 {
                0
            } else {
                self.regions
                    .iter()
                    .filter(|region| matches!(region, Region::Owned(_)))
                    .count()
                    + usize::from(self.null_count != 0)
            }
        } else {
            2 + usize::from(self.rows != 0 && self.null_count != 0)
        };
        observe(crate::control::ValueStructure::ByteArray {
            layout: self.layout,
            new_buffer_owners: owners,
        })
        .map_err(ValueFailure::Caller)?;
        if self.layout.is_view() {
            // Arrow already stored Arc<[Buffer]> in 58.4. Publication consumes
            // our separately observed Vec while allocating this shared table.
            // Admit both live blocks under the same original caller scope.
            crate::control::shared_slice_owner::<Buffer, E>(
                if self.rows == 0 {
                    0
                } else {
                    self.regions.len()
                },
                observe,
            )?;
        }
        work(0).map_err(ValueFailure::Caller)?;
        let mut facts = self.facts();
        if self.rows == 0 {
            let array = if self.layout.is_view() {
                // The view empty constructor has no offsets sentinel or data
                // allocation. Do not transfer any aborted mutable capacity.
                arrow_array::new_empty_array(&self.layout.data_type())
            } else {
                // An offsets array still owns one zero sentinel. Construct it
                // through our observed allocator rather than Arrow's rounded
                // internal empty-offset allocation, reusing an existing plan.
                let offsets = if matches!(self.layout, ByteLayout::Utf8 | ByteLayout::Binary) {
                    if self.offsets32.capacity() == 0 {
                        reserve_initial(
                            &mut self.offsets32,
                            1,
                            growth,
                            &mut allocate_direct,
                            work,
                        )?;
                    }
                    self.offsets32.push(0);
                    publish_buffer(
                        self.offsets32,
                        &mut facts.publication_copied_bytes,
                        growth,
                        work,
                    )?
                } else {
                    if self.offsets64.capacity() == 0 {
                        reserve_initial(
                            &mut self.offsets64,
                            1,
                            growth,
                            &mut allocate_direct,
                            work,
                        )?;
                    }
                    self.offsets64.push(0);
                    publish_buffer(
                        self.offsets64,
                        &mut facts.publication_copied_bytes,
                        growth,
                        work,
                    )?
                };
                arrow_raw::make_offsets(
                    self.layout,
                    offsets,
                    Buffer::from_vec(Vec::<u8>::new()),
                    None,
                )?
            };
            facts.declared_payload_capacity = arrow_raw::byte_payload_capacity(array.as_ref())?;
            debug_assert!(array.to_data().validate_full().is_ok());
            work(0).map_err(ValueFailure::Caller)?;
            return Ok(BuiltArray { array, facts });
        }
        let nulls = if self.null_count == 0 {
            None
        } else {
            arrow_raw::make_nulls(
                publish_buffer(
                    self.validity,
                    &mut facts.publication_copied_bytes,
                    growth,
                    work,
                )?,
                self.rows,
                self.null_count,
            )
        };
        let array = if self.layout.is_view() {
            // This is our output-region table, distinct from the mutable Region
            // enum table and from Arrow's opaque internal header allocation.
            let table_layout = Layout::array::<Buffer>(self.regions.len()).map_err(|_| {
                allocation_extent(
                    self.rows,
                    self.regions
                        .len()
                        .checked_mul(std::mem::size_of::<Buffer>())
                        .and_then(|n| u64::try_from(n).ok()),
                )
            })?;
            let mut buffers = self.publication_regions.unwrap_or_default();
            if self.regions.len() > buffers.capacity() {
                growth(table_layout).map_err(ValueFailure::Caller)?;
                buffers
                    .try_reserve_exact(self.regions.len())
                    .map_err(|source| ValueError::Allocation {
                        requested: table_layout.size(),
                        source,
                    })?;
            }
            for region in self.regions {
                work(1).map_err(ValueFailure::Caller)?;
                buffers.push(match region {
                    Region::Owned(bytes) => {
                        publish_buffer(bytes, &mut facts.publication_copied_bytes, growth, work)?
                    }
                    Region::Shared(buffer) => buffer,
                });
            }
            let views = publish_buffer(
                self.views,
                &mut facts.publication_copied_bytes,
                growth,
                work,
            )?
            .into();
            // SAFETY: commits create only checked descriptors into retained
            // regions; strings originate from str or admitted Arrow strings.
            // NULL slots use a valid empty inline descriptor, and bitmap length
            // equals the committed descriptor count.
            unsafe { arrow_raw::make_view_unchecked(self.layout, views, buffers, nulls)? }
        } else {
            let offsets = if matches!(self.layout, ByteLayout::Utf8 | ByteLayout::Binary) {
                publish_buffer(
                    self.offsets32,
                    &mut facts.publication_copied_bytes,
                    growth,
                    work,
                )?
            } else {
                publish_buffer(
                    self.offsets64,
                    &mut facts.publication_copied_bytes,
                    growth,
                    work,
                )?
            };
            arrow_raw::make_offsets(
                self.layout,
                offsets,
                if self.payload.is_empty() {
                    Buffer::from_vec(Vec::<u8>::new())
                } else {
                    publish_buffer(
                        self.payload,
                        &mut facts.publication_copied_bytes,
                        growth,
                        work,
                    )?
                },
                nulls,
            )?
        };
        facts.declared_payload_capacity = arrow_raw::byte_payload_capacity(array.as_ref())?;
        debug_assert!(array.to_data().validate_full().is_ok());
        work(0).map_err(ValueFailure::Caller)?;
        Ok(BuiltArray { array, facts })
    }

    pub fn facts(&self) -> BuildFacts {
        let mut facts = BuildFacts {
            rows: self.rows,
            logical_bytes: self.logical_bytes,
            copied_bytes: self.copied_bytes,
            publication_copied_bytes: 0,
            adopted_regions: 0,
            declared_payload_capacity: if self.payload.is_empty() {
                0
            } else {
                self.payload.capacity() as u128
            },
        };
        for region in &self.regions[..self.active] {
            let capacity = match region {
                Region::Owned(bytes) => bytes.capacity(),
                Region::Shared(bytes) => {
                    facts.adopted_regions += 1;
                    bytes.capacity()
                }
            };
            facts.declared_payload_capacity += capacity as u128;
        }
        facts
    }
}

/// The helper returns its actual copy count, so the builder does not guess
/// allocator identity or conflate standard zero-copy transfer with publication.
fn publish_buffer<T: arrow_buffer::ArrowNativeType, A: Allocator + 'static, E>(
    values: AllocVec<T, A>,
    copied: &mut u128,
    growth: &mut Growth<'_, E>,
    work: &mut Work<'_, E>,
) -> Result<Buffer, ValueFailure<E>> {
    let (buffer, bytes) = arrow_raw::into_arrow_buffer_observed(values, growth, work)?;
    *copied += bytes as u128;
    Ok(buffer)
}

struct RowMark {
    rows: usize,
    null_count: usize,
    validity_tail: Option<u8>,
    logical_bytes: u128,
    payload: usize,
    region_count: usize,
    current: Option<usize>,
    current_len: Option<usize>,
    copied_bytes: u128,
}

fn check_new_region<E>(index: usize, single_output: bool) -> Result<(), WriteFailure<E>> {
    arrow_raw::check_view_region_index(index).map_err(|error| {
        if single_output {
            error.into()
        } else {
            WriteFailure::Full
        }
    })
}

// byte_span and adopt_admitted have already checked this range. Rebase
// before looking up the accessible region, including on repeated adoption.
fn view_address(offset: usize, len: usize) -> (Option<Range<usize>>, usize) {
    if offset > i32::MAX as usize {
        (Some(offset..offset + len), 0)
    } else {
        (None, offset)
    }
}

enum Pending {
    Empty,
    // Once every region address is used, inline descriptors still fit.
    Inline {
        bytes: [u8; 12],
        len: usize,
    },
    Null,
    Owned {
        region: Option<usize>,
        start: usize,
        len: usize,
    },
    Shared {
        buffer: Buffer,
        offset: usize,
        len: usize,
    },
}
impl Pending {
    fn len(&self) -> usize {
        match self {
            Self::Owned { len, .. } | Self::Shared { len, .. } | Self::Inline { len, .. } => *len,
            _ => 0,
        }
    }
}

/// An uncommitted row. Dropping it is an abort. A failed operation aborts
/// immediately and closes this writer so subsequent calls cannot publish it.
pub struct RowWriter<'a, A: Allocator + Clone + 'static = Global> {
    builder: &'a mut ValueBuilder<A>,
    mark: RowMark,
    data: Pending,
    done: bool,
}

impl<A: Allocator + Clone + 'static> Drop for RowWriter<'_, A> {
    fn drop(&mut self) {
        self.rollback();
    }
}

impl<A: Allocator + Clone + 'static> RowWriter<'_, A> {
    fn rollback(&mut self) {
        if self.done {
            return;
        }
        // A single pending value can have at most one new block. Shared
        // entries are installed only at commit, after fallible index growth.
        let Ok(()) = self
            .builder
            .restore(&self.mark, &mut crate::control::uncontrolled);
        self.data = Pending::Empty;
        self.done = true;
    }

    pub fn abort(mut self) {
        self.rollback();
    }

    fn checked<E>(
        &mut self,
        operation: impl FnOnce(&mut Self) -> Result<(), WriteFailure<E>>,
    ) -> Result<(), WriteFailure<E>> {
        if self.done {
            return Err(ValueError::Invariant(ValueViolation::RowTransaction).into());
        }
        let result = operation(self);
        if result.is_err() {
            self.rollback();
        }
        result
    }

    pub fn write_str<E>(
        &mut self,
        value: &str,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<(), WriteFailure<E>> {
        self.checked(|this| {
            if !this.builder.layout.is_utf8() {
                return Err(ValueError::Invariant(ValueViolation::Layout).into());
            }
            this.write_admitted(value.as_bytes(), growth, work)
        })
    }

    pub fn write_bytes<E>(
        &mut self,
        value: &[u8],
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<(), WriteFailure<E>> {
        self.checked(|this| {
            if this.builder.layout.is_utf8() {
                return Err(ValueError::Invariant(ValueViolation::Layout).into());
            }
            this.write_admitted(value, growth, work)
        })
    }

    pub fn write_array_value<E>(
        &mut self,
        source: &dyn Array,
        index: usize,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<(), WriteFailure<E>> {
        self.checked(|this| {
            let source_layout = ByteLayout::from_data_type(source.data_type())
                .ok_or(ValueError::Invariant(ValueViolation::Carrier))?;
            if source_layout.is_utf8() != this.builder.layout.is_utf8() {
                return Err(ValueError::Invariant(ValueViolation::Layout).into());
            }
            match arrow_raw::byte_span(source, index)? {
                None => {
                    if !matches!(this.data, Pending::Empty) {
                        return Err(ValueError::Invariant(ValueViolation::RowTransaction).into());
                    }
                    this.data = Pending::Null;
                    Ok(())
                }
                Some(ByteSpan::Inline(bytes)) => this.write_admitted(bytes, growth, work),
                Some(ByteSpan::Region {
                    buffer,
                    offset,
                    len,
                }) => this.adopt_admitted(buffer, offset..offset + len, growth, work),
            }
        })
    }

    pub fn write_binary_region<E>(
        &mut self,
        buffer: &Buffer,
        range: Range<usize>,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<(), WriteFailure<E>> {
        self.checked(|this| {
            if this.builder.layout.is_utf8() {
                return Err(ValueError::Invariant(ValueViolation::Layout).into());
            }
            this.adopt_admitted(buffer, range, growth, work)
        })
    }

    /// The str's pointer and length must describe exactly the selected region.
    /// That proof avoids rescanning a previously validated string's bytes.
    pub fn write_string_region<E>(
        &mut self,
        buffer: &Buffer,
        range: Range<usize>,
        value: &str,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<(), WriteFailure<E>> {
        self.checked(|this| {
            if !this.builder.layout.is_utf8() || range.start > range.end || range.end > buffer.len()
            {
                return Err(ValueError::Invariant(ValueViolation::Bounds).into());
            }
            let bytes = &buffer.as_slice()[range.clone()];
            if bytes.as_ptr() != value.as_ptr() || bytes.len() != value.len() {
                return Err(ValueError::Invariant(ValueViolation::Utf8Boundary).into());
            }
            this.adopt_admitted(buffer, range, growth, work)
        })
    }

    fn adopt_admitted<E>(
        &mut self,
        buffer: &Buffer,
        range: Range<usize>,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<(), WriteFailure<E>> {
        if range.start > range.end || range.end > buffer.len() {
            return Err(ValueError::Invariant(ValueViolation::Bounds).into());
        }
        if self.builder.layout.is_view() && matches!(self.data, Pending::Empty) && range.len() > 12
        {
            check_value_extent(
                self.builder.layout,
                0,
                range.len() as u64,
                self.builder.rows,
            )?;
            work(1).map_err(ValueFailure::Caller)?;
            self.data = Pending::Shared {
                buffer: buffer.clone(),
                offset: range.start,
                len: range.len(),
            };
            Ok(())
        } else {
            self.write_admitted(&buffer.as_slice()[range], growth, work)
        }
    }

    fn check_fragment(&self, additional: u128) -> Result<u128, ValueError> {
        let total = self.data.len() as u128 + additional;
        check_single_output_extent(self.builder.layout, self.mark.payload as u128, total)?;
        Ok(total)
    }

    fn write_admitted<E>(
        &mut self,
        value: &[u8],
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<(), WriteFailure<E>> {
        if matches!(self.data, Pending::Null) {
            return Err(ValueError::Invariant(ValueViolation::RowTransaction).into());
        }
        let total = self
            .check_fragment(value.len() as u128)
            .map_err(|error| extent_failure(error, self.builder.single_output))?;
        let total =
            usize::try_from(total).map_err(|_| allocation_extent(self.builder.rows, None))?;
        if let Pending::Inline { bytes, len } = &mut self.data {
            if total > 12 {
                check_new_region(self.builder.active, self.builder.single_output)?;
                unreachable!("inline draft without an available region address");
            }
            work(value.len()).map_err(ValueFailure::Caller)?;
            bytes[*len..total].copy_from_slice(value);
            *len = total;
            self.builder.copied_bytes = add_byte_volume(self.builder.copied_bytes, value.len());
            return Ok(());
        }
        // A planned conversion can keep all copied inline bytes in one region:
        // inline descriptors have no offset field. If a general fragment writer
        // later extends such a draft into an external value, move its at-most
        // twelve bytes into a fresh addressable block before appending.
        if let Pending::Owned {
            region: Some(index),
            start,
            len,
        } = &self.data
            && *start > i32::MAX as usize
            && total > 12
        {
            let mut inline = [0u8; 12];
            let Region::Owned(bytes) = &self.builder.regions[*index] else {
                unreachable!()
            };
            inline[..*len].copy_from_slice(&bytes[*start..*start + *len]);
            let len = *len;
            self.data = Pending::Empty;
            self.builder.current = None;
            if len != 0 {
                self.write_admitted(&inline[..len], growth, work)?;
            }
        }
        if matches!(self.data, Pending::Shared { .. }) {
            let previous = std::mem::replace(&mut self.data, Pending::Empty);
            if let Pending::Shared {
                buffer,
                offset,
                len,
            } = previous
            {
                self.write_admitted(&buffer.as_slice()[offset..offset + len], growth, work)?;
            }
        }
        if matches!(self.data, Pending::Empty) {
            if self.builder.layout.is_view() {
                let planned = self.builder.planned_payload_region;
                let reusable = self
                    .builder
                    .current
                    .filter(|&i| match &self.builder.regions[i] {
                        Region::Owned(bytes) => {
                            (planned == Some(i) && total <= 12)
                                || (bytes.len() < BLOCK_TARGET && bytes.len() <= i32::MAX as usize)
                        }
                        Region::Shared(_) => false,
                    });
                let index = if let Some(index) = reusable {
                    index
                } else {
                    if total <= 12
                        && arrow_raw::check_view_region_index(self.builder.active).is_err()
                    {
                        self.data = Pending::Inline {
                            bytes: [0; 12],
                            len: 0,
                        };
                        return self.write_admitted(value, growth, work);
                    }
                    self.builder.start_block(value.len(), growth, work)?
                };
                let start = match &self.builder.regions[index] {
                    Region::Owned(bytes) => bytes.len(),
                    _ => unreachable!(),
                };
                self.data = Pending::Owned {
                    region: Some(index),
                    start,
                    len: 0,
                };
            } else {
                self.data = Pending::Owned {
                    region: None,
                    start: self.mark.payload,
                    len: 0,
                };
            }
        }
        let Pending::Owned { region, len, .. } = &mut self.data else {
            unreachable!()
        };
        let bytes = match region {
            Some(index) => match &mut self.builder.regions[*index] {
                Region::Owned(bytes) => bytes,
                _ => unreachable!(),
            },
            None => &mut self.builder.payload,
        };
        reserve(
            bytes,
            value.len(),
            self.builder.rows,
            self.builder.single_output,
            growth,
        )?;
        for part in value.chunks(COPY_CHECKPOINT) {
            work(part.len()).map_err(ValueFailure::Caller)?;
            bytes.extend_from_slice(part);
        }
        *len += value.len();
        self.builder.copied_bytes = add_byte_volume(self.builder.copied_bytes, value.len());
        Ok(())
    }

    pub fn commit_null<E>(
        mut self,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<(), WriteFailure<E>> {
        self.checked(|this| {
            if !matches!(this.data, Pending::Empty | Pending::Null) {
                return Err(ValueError::Invariant(ValueViolation::RowTransaction).into());
            }
            this.data = Pending::Null;
            this.commit_inner(growth, work)
        })
    }

    pub fn commit<E>(
        mut self,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<(), WriteFailure<E>> {
        self.checked(|this| this.commit_inner(growth, work))
    }

    fn commit_inner<E>(
        &mut self,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<(), WriteFailure<E>> {
        let rows = self.builder.rows;
        let next_rows = rows
            .checked_add(1)
            .ok_or_else(|| allocation_extent(rows, None))?;
        let valid = !matches!(self.data, Pending::Null);
        let len = self.data.len();
        let next_logical = add_byte_volume(self.builder.logical_bytes, len);
        work(1).map_err(ValueFailure::Caller)?;
        if rows.is_multiple_of(8) {
            reserve(
                &mut self.builder.validity,
                1,
                rows,
                self.builder.single_output,
                growth,
            )?;
        }
        if self.builder.layout.is_view() {
            reserve(
                &mut self.builder.views,
                1,
                rows,
                self.builder.single_output,
                growth,
            )?;
        } else if matches!(self.builder.layout, ByteLayout::Utf8 | ByteLayout::Binary) {
            reserve(
                &mut self.builder.offsets32,
                if rows == 0 { 2 } else { 1 },
                rows,
                self.builder.single_output,
                growth,
            )?;
        } else {
            reserve(
                &mut self.builder.offsets64,
                if rows == 0 { 2 } else { 1 },
                rows,
                self.builder.single_output,
                growth,
            )?;
        }
        let descriptor = if self.builder.layout.is_view() {
            match &self.data {
                Pending::Empty | Pending::Null => arrow_raw::inline_view(&[])?,
                Pending::Inline { bytes, len } => arrow_raw::inline_view(&bytes[..*len])?,
                Pending::Owned {
                    region: Some(index),
                    start,
                    len,
                } => {
                    let Region::Owned(bytes) = &self.builder.regions[*index] else {
                        unreachable!()
                    };
                    arrow_raw::external_view(
                        self.builder.layout,
                        &bytes[*start..*start + *len],
                        *index,
                        *start,
                    )?
                }
                Pending::Shared {
                    buffer,
                    offset,
                    len,
                } => {
                    let (slice, relative) = view_address(*offset, *len);
                    let rebased;
                    let region = if let Some(range) = slice {
                        rebased = buffer.slice_with_length(range.start, range.len());
                        &rebased
                    } else {
                        buffer
                    };
                    let index = self.builder.adopt(region, growth, work)?;
                    arrow_raw::external_view(
                        self.builder.layout,
                        &region.as_slice()[relative..relative + *len],
                        index,
                        relative,
                    )?
                }
                Pending::Owned { region: None, .. } => unreachable!(),
            }
        } else {
            0
        };
        // Inline descriptors already contain the bytes. A block borrowed
        // from the rollback pool must stay available for the next long row.
        if self.builder.single_output && self.builder.layout.is_view() && len <= 12 {
            let Ok(()) = self
                .builder
                .restore_regions(&self.mark, &mut crate::control::uncontrolled);
        }
        // All fallible work is complete. Publish the row and bitmap together.
        if rows.is_multiple_of(8) {
            self.builder.validity.push(0);
        }
        if valid {
            self.builder.validity[rows / 8] |= 1 << (rows % 8);
        } else {
            self.builder.null_count += 1;
        }
        if self.builder.layout.is_view() {
            self.builder.views.push(descriptor);
        } else if matches!(self.builder.layout, ByteLayout::Utf8 | ByteLayout::Binary) {
            if rows == 0 {
                self.builder.offsets32.push(0);
            }
            self.builder
                .offsets32
                .push(self.builder.payload.len() as i32);
        } else {
            if rows == 0 {
                self.builder.offsets64.push(0);
            }
            self.builder
                .offsets64
                .push(self.builder.payload.len() as i64);
        }
        self.builder.rows = next_rows;
        self.builder.logical_bytes = next_logical;
        self.done = true;
        Ok(())
    }
}

/// A committed row has at most i64::MAX bytes, and there are at most usize::MAX
/// rows. Even on a 64-bit host, their product fits u128. A pending row is checked
/// against its layout first. Relocating an inline draft can add at most twelve
/// copied bytes per row; that larger product still fits u128. Statistics
/// therefore add no input rejection.
fn add_byte_volume(volume: u128, bytes: usize) -> u128 {
    volume + bytes as u128
}

struct PlannedCounts {
    offsets: usize,
    validity: usize,
    regions: usize,
}

fn planned_counts(
    layout: ByteLayout,
    rows: usize,
    payload_bytes: usize,
    adopted_region_bound: usize,
) -> Result<PlannedCounts, ValueError> {
    if rows == 0 {
        if payload_bytes != 0 {
            return Err(ValueError::Invariant(ValueViolation::Bounds));
        }
        return Ok(PlannedCounts {
            offsets: usize::from(!layout.is_view()),
            validity: 0,
            regions: 0,
        });
    }
    if !layout.is_view() && payload_bytes as u128 > layout.extent_limit() as u128 {
        return Err(ValueError::Representation(layout.representation(
            if rows == 1 {
                RepresentationBoundary::MinimumUnit
            } else {
                RepresentationBoundary::SingleOutput
            },
            u64::try_from(payload_bytes).ok(),
            Some(layout.extent_limit()),
            None,
        )));
    }
    let overflow = || planned_extent(None);
    Ok(PlannedCounts {
        offsets: if layout.is_view() {
            0
        } else {
            rows.checked_add(1).ok_or_else(overflow)?
        },
        // Dividing first avoids overflowing rows + 7 for a valid usize count.
        validity: rows / 8 + usize::from(!rows.is_multiple_of(8)),
        regions: if layout.is_view() {
            adopted_region_bound.checked_add(1).ok_or_else(overflow)?
        } else {
            0
        },
    })
}

fn planned_layout<T>(count: usize) -> Result<Layout, ValueError> {
    Layout::array::<T>(count).map_err(|_| {
        planned_extent(
            count
                .checked_mul(std::mem::size_of::<T>())
                .and_then(|n| u64::try_from(n).ok()),
        )
    })
}

fn planned_extent(required: Option<u64>) -> ValueError {
    ValueError::Representation(field_representation(
        11,
        RepresentationBoundary::SingleOutput,
        required,
        Some(isize::MAX as u64),
        None,
    ))
}

fn reserve_initial<T, A: Allocator, E>(
    values: &mut AllocVec<T, A>,
    count: usize,
    growth: &mut Growth<'_, E>,
    allocation: &mut Allocation<'_, E>,
    work: &mut Work<'_, E>,
) -> Result<(), ValueFailure<E>> {
    if count == 0 {
        return Ok(());
    }
    debug_assert_eq!(values.capacity(), 0);
    let layout = planned_layout::<T>(count)?;
    work(1).map_err(ValueFailure::Caller)?;
    growth(layout).map_err(ValueFailure::Caller)?;
    allocate_observed(layout, allocation, || {
        values
            .try_reserve_exact(count)
            .map_err(|source| ValueError::Allocator {
                requested: layout.size(),
                source,
            })
    })
}

/// Pure arithmetic, also used by planners to test real limits without allocating
/// gigabytes. For offsets, used_payload is the committed prefix's payload.
pub fn check_value_extent<E>(
    layout: ByteLayout,
    used_payload: u64,
    value_bytes: u64,
    _committed_rows: usize,
) -> Result<(), WriteFailure<E>> {
    check_single_output_extent(layout, used_payload.into(), value_bytes.into())
        .map_err(|error| extent_failure(error, false))
}

fn extent_failure<E>(error: ValueError, single_output: bool) -> WriteFailure<E> {
    match error {
        ValueError::Representation(facts)
            if !single_output && facts.boundary == RepresentationBoundary::SingleOutput =>
        {
            WriteFailure::Full
        }
        error => error.into(),
    }
}

/// Check a complete value (including its pending fragments) against one
/// destination. A view has a per-value size field and no cumulative offset.
pub fn check_single_output_extent(
    layout: ByteLayout,
    used_payload: u128,
    value_bytes: u128,
) -> Result<(), ValueError> {
    let limit = layout.extent_limit();
    let (boundary, required) = if value_bytes > u128::from(limit) {
        (RepresentationBoundary::MinimumUnit, Some(value_bytes))
    } else if !layout.is_view()
        && used_payload
            .checked_add(value_bytes)
            .is_none_or(|total| total > u128::from(limit))
    {
        (
            RepresentationBoundary::SingleOutput,
            used_payload.checked_add(value_bytes),
        )
    } else {
        return Ok(());
    };
    Err(ValueError::Representation(layout.representation(
        boundary,
        required.and_then(|value| u64::try_from(value).ok()),
        Some(limit),
        None,
    )))
}

fn allocation_extent(rows: usize, required: Option<u64>) -> ValueError {
    ValueError::Representation(field_representation(
        11,
        RepresentationBoundary::SingleOutput,
        required,
        Some(isize::MAX as u64),
        u64::try_from(rows).ok(),
    ))
}

fn reserve<T, A: Allocator, E>(
    values: &mut AllocVec<T, A>,
    additional: usize,
    rows: usize,
    single_output: bool,
    growth: &mut Growth<'_, E>,
) -> Result<(), WriteFailure<E>> {
    let overflow = |required| {
        if rows > 0 && !single_output {
            WriteFailure::Full
        } else {
            ValueError::Representation(field_representation(
                11,
                if rows > 0 {
                    RepresentationBoundary::SingleOutput
                } else {
                    RepresentationBoundary::MinimumUnit
                },
                required,
                Some(isize::MAX as u64),
                None,
            ))
            .into()
        }
    };
    let needed = values
        .len()
        .checked_add(additional)
        .ok_or_else(|| overflow(None))?;
    if needed <= values.capacity() {
        return Ok(());
    }
    // Doubling affects efficiency only. Near the real Layout limit, fall back
    // to the exact required extent rather than rejecting a representable row.
    let preferred = values
        .capacity()
        .checked_mul(2)
        .unwrap_or(needed)
        .max(needed);
    let (capacity, layout) = match Layout::array::<T>(preferred) {
        Ok(layout) => (preferred, layout),
        Err(_) => (
            needed,
            Layout::array::<T>(needed).map_err(|_| {
                overflow(
                    needed
                        .checked_mul(std::mem::size_of::<T>())
                        .and_then(|bytes| u64::try_from(bytes).ok()),
                )
            })?,
        ),
    };
    growth(layout).map_err(ValueFailure::Caller)?;
    values
        .try_reserve_exact(capacity - values.len())
        .map_err(|source| ValueError::Allocator {
            requested: layout.size(),
            source,
        })?;
    Ok(())
}

#[cfg(test)]
mod tests;

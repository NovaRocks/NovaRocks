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

//! Lifetime transfer for one already-authorized Arrow result backing group.
//! This author changes buffer custody only, never bytes, schema or row meaning.

use crate::ScalarResourceError;
use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::aggregate_invocation_backing::HostShared;
use crate::kernel_control::invalid;
use crate::kernel_input::EvaluationCheckpoints;
use crate::opaque_memory::{OpaqueReservation, OpaqueRetainedCharge};
use crate::{KernelEvaluationControl, KernelFailure};
use arrow_array::{Array, ArrayRef, make_array};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use arrow_data::ArrayData;
use arrow_schema::DataType;
use std::{alloc::Layout, marker::PhantomData};
use std::{any::Any, panic::RefUnwindSafe, sync::Arc};

use crate::source_custody_resources::{
    self, SourceCustodyRequestFacts, SourceRequestPricing, model_failure,
};

/// Construction failure destroys the original loan before its admitted
/// custody. After construction the one-time loan moves to the wrapping frame;
/// a surviving buffer must not keep its siblings' payload allocations alive.
struct OriginalArray {
    original: ArrayRef,
    data: ArrayData,
}
struct OriginalBacking<C> {
    loan: Option<OriginalArray>,
    _custody: C,
}
impl<C> OriginalBacking<C> {
    fn new(original: ArrayRef, data: ArrayData, custody: C) -> Self {
        Self {
            loan: Some(OriginalArray { original, data }),
            _custody: custody,
        }
    }
}
/// Each custom buffer pins only its own immutable backing. Drop releases that
/// backing before the last shared custody/grant is released.
struct BufferCustodian<C> {
    source: Option<Buffer>,
    owner: Option<HostShared<OriginalBacking<C>>>,
}
impl<C> Drop for BufferCustodian<C> {
    fn drop(&mut self) {
        release_buffer(self.source.take(), self.owner.take());
    }
}
/// A buffer can be wrapped once per expression level, and the last alias may
/// exit on any thread. Check the stack before releasing the next layer.
#[recursive::recursive]
fn release_buffer<C>(source: Option<Buffer>, owner: Option<HostShared<OriginalBacking<C>>>) {
    drop(source);
    drop(owner);
}
// The shared block is immutable. Neither observation nor unwinding changes its
// custody; its last-reference Drop destroys backing before releasing admission.
impl<C> RefUnwindSafe for BufferCustodian<C> {}

fn checked_add(a: usize, b: usize) -> Result<usize, KernelFailure> {
    a.checked_add(b).ok_or(KernelFailure::ResourceExhausted)
}
fn checked_mul(a: usize, b: usize) -> Result<usize, KernelFailure> {
    a.checked_mul(b).ok_or(KernelFailure::ResourceExhausted)
}
fn extent_add(a: usize, b: usize) -> Result<usize, ScalarResourceError> {
    a.checked_add(b).ok_or(ScalarResourceError::Arithmetic)
}
fn extent_mul(a: usize, b: usize) -> Result<usize, ScalarResourceError> {
    a.checked_mul(b).ok_or(ScalarResourceError::Arithmetic)
}

pub(crate) const fn custom_buffer_metadata() -> usize {
    size_of::<BufferCustodian<OpaqueRetainedCharge>>()
}

pub(crate) fn opaque_result_group_bytes() -> usize {
    HostShared::<OriginalBacking<OpaqueRetainedCharge>>::allocation_layout().size()
}

/// A type-structure envelope for the custody route before a result exists.
/// Original scalar output has at most three data buffers and one validity
/// buffer per node; its child tables contain at most one entry per child node.
pub fn custody_type_metadata_upper_bound(nodes: usize) -> Result<usize, KernelFailure> {
    let one = custody_node_metadata_upper_bound(3, true, 1)?;
    checked_mul(nodes, one)
}

/// Only the custodian of each wrapped buffer survives the construction loan.
/// The host allocates and charges the shared group separately.
#[cfg(test)]
pub(crate) fn custody_metadata_upper_bound(
    data: &ArrayData,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<usize, KernelFailure> {
    custody_metadata_with_backing(data, work, None)
}

/// Optional actual backing observation extends the SAME table visitor. It is
/// used only after an earlier opaque operation grant, never to authorize work.
trait CustodyBackingObservation {
    fn buffer(
        &mut self,
        buffer: &Buffer,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure>;
}
fn custody_metadata_with_backing(
    data: &ArrayData,
    work: &mut EvaluationCheckpoints<'_>,
    mut backing: Option<&mut dyn CustodyBackingObservation>,
) -> Result<usize, KernelFailure> {
    work.step()?;
    let count = checked_add(data.buffers().len(), usize::from(data.nulls().is_some()))?;
    let mut bytes = checked_mul(count, custom_buffer_metadata())?;
    if let Some(observer) = backing.as_deref_mut() {
        for buffer in data.buffers() {
            observer.buffer(buffer, work)?;
        }
        if let Some(nulls) = data.nulls() {
            observer.buffer(nulls.buffer(), work)?;
        }
    }
    for child in data.child_data() {
        let child_bytes = match backing.as_deref_mut() {
            None => custody_metadata_with_backing(child, work, None)?,
            Some(observer) => custody_metadata_with_backing(child, work, Some(observer))?,
        };
        bytes = checked_add(bytes, child_bytes)?;
    }
    Ok(bytes)
}

/// Check the public field IDs without pricing Arrow's internal index.
pub(crate) fn custody_typed_node_metadata_upper_bound(
    data_type: &DataType,
    data_buffers: usize,
    has_nulls: bool,
    children: usize,
) -> Result<usize, KernelFailure> {
    if let DataType::Union(fields, _) = data_type
        && fields.iter().any(|(id, _)| id < 0)
    {
        return Err(invalid("source Union has a negative Arrow field id"));
    }
    custody_node_metadata_upper_bound(data_buffers, has_nulls, children)
}

/// Estimate the descriptor tables we build plus the owners of wrapped buffers.
pub fn custody_node_metadata_upper_bound(
    data_buffers: usize,
    has_nulls: bool,
    children: usize,
) -> Result<usize, KernelFailure> {
    custody_node_metadata_facts(data_buffers, has_nulls, children).map_err(model_failure)
}
fn custody_node_metadata_facts(
    data_buffers: usize,
    has_nulls: bool,
    children: usize,
) -> Result<usize, ScalarResourceError> {
    let buffers = extent_add(data_buffers, usize::from(has_nulls))?;
    let vector_bytes = extent_add(
        extent_mul(data_buffers, size_of::<Buffer>())?,
        extent_mul(children, size_of::<ArrayData>())?,
    )?;
    let owners = if buffers == 0 && children == 0 {
        size_of::<BufferlessResult<OpaqueRetainedCharge>>()
    } else {
        extent_mul(buffers, custom_buffer_metadata())?
    };
    extent_add(vector_bytes, owners)
}

#[cfg(test)]
mod flat_byte_pricing_tests {
    use super::*;
    use arrow_array::{BinaryArray, StringArray};

    #[test]
    fn retained_byte_arrays_charge_the_live_buffer_owners() {
        for original in [
            Arc::new(BinaryArray::from(Vec::<&[u8]>::new())) as ArrayRef,
            Arc::new(StringArray::from(Vec::<&str>::new())),
            Arc::new(BinaryArray::from(vec![Some(b"body".as_slice()), None])),
            Arc::new(StringArray::from(vec![Some("body"), None])),
        ] {
            let data = original.to_data();
            assert_eq!(data.buffers().len(), 2);
            let owners = 2 + usize::from(original.null_count() > 0);
            assert_eq!(
                custody_metadata_upper_bound(&data, &mut EvaluationCheckpoints::new(&Control))
                    .unwrap(),
                owners * size_of::<BufferCustodian<OpaqueRetainedCharge>>()
            );
        }
    }
    struct Control;
    impl KernelEvaluationControl for Control {
        fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
            Ok(())
        }
        fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
            unreachable!()
        }
    }
    #[test]
    fn direct_flat_byte_checked_metadata_keeps_original_arithmetic_failure_projection() {
        for (buffers, children) in [(usize::MAX, 0), (0, usize::MAX)] {
            assert_eq!(
                custody_node_metadata_facts(buffers, false, children),
                Err(ScalarResourceError::Arithmetic)
            );
            assert_eq!(
                custody_node_metadata_upper_bound(buffers, false, children),
                Err(KernelFailure::ResourceExhausted)
            );
        }
    }
}

fn wrap_buffer<C: Send + Sync + 'static>(
    source: &Buffer,
    owner: &HostShared<OriginalBacking<C>>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Buffer, KernelFailure> {
    work.flush()?;
    let offset = source.ptr_offset();
    let length = checked_add(offset, source.len())?;
    let allocation: Arc<dyn arrow_buffer::alloc::Allocation> = Arc::new(BufferCustodian {
        source: Some(source.clone()),
        owner: Some(owner.clone()),
    });
    // SAFETY: this custodian pins the SAME original immutable Buffer. Its
    // initialized prefix includes offset + len (the exact original Buffer
    // view). We never expose spare, potentially uninitialized capacity.
    let wrapped = unsafe { Buffer::from_custom_allocation(source.data_ptr(), length, allocation) }
        .slice_with_length(offset, source.len());
    work.flush()?;
    Ok(wrapped)
}
/// Arrow's ArrayData builder removes a zero-null-count bitmap, including when
/// entered through PrimitiveArray::to_data. Borrow that actual typed bitmap
/// before normalization; never synthesize validity from the logical null count.
fn normalized_primitive_nulls<'a>(
    original: &'a dyn Array,
    data: &ArrayData,
) -> Option<&'a NullBuffer> {
    if original.data_type().is_primitive() && data.nulls().is_none() {
        original.nulls()
    } else {
        None
    }
}

/// The existing ArrayData visitor plus the SAME original primitive bitmap
/// omitted by to_data. This runs under the earlier operation reservation,
/// before settlement; its payload identity is observed once with other buffers.
fn custody_original_metadata(
    original: &dyn Array,
    data: &ArrayData,
    work: &mut EvaluationCheckpoints<'_>,
    mut backing: Option<&mut dyn CustodyBackingObservation>,
) -> Result<usize, KernelFailure> {
    let mut bytes = match backing.as_deref_mut() {
        None => custody_metadata_with_backing(data, work, None)?,
        Some(observer) => custody_metadata_with_backing(data, work, Some(observer))?,
    };
    if let Some(nulls) = normalized_primitive_nulls(original, data) {
        bytes = checked_add(bytes, custom_buffer_metadata())?;
        if let Some(observer) = backing {
            observer.buffer(nulls.buffer(), work)?;
        }
    }
    // Without any buffer, wrap_original_group keeps one explicit root guard.
    Ok(if bytes == 0 {
        size_of::<BufferlessResult<OpaqueRetainedCharge>>()
    } else {
        bytes
    })
}

fn wrap_nulls<C: Send + Sync + 'static>(
    nulls: Option<&NullBuffer>,
    owner: &HostShared<OriginalBacking<C>>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Option<NullBuffer>, KernelFailure> {
    match nulls {
        None => Ok(None),
        Some(nulls) => {
            let buffer = wrap_buffer(nulls.buffer(), owner, work)?;
            let bits = BooleanBuffer::new(buffer, nulls.offset(), nulls.len());
            // SAFETY: the original validated bitmap's bytes, offset, length and
            // cached null count are unchanged. Custody is the only difference.
            Ok(Some(unsafe {
                NullBuffer::new_unchecked(bits, nulls.null_count())
            }))
        }
    }
}

/// Rebuild the actual primitive through its public typed constructor, which
/// retains Some(all-valid) instead of normalizing it through ArrayDataBuilder.
/// Both original allocations still use the SAME Buffer custody transform.
fn wrap_primitive<T: arrow_array::ArrowPrimitiveType, C: Send + Sync + 'static>(
    original: &arrow_array::PrimitiveArray<T>,
    owner: &HostShared<OriginalBacking<C>>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    work.flush()?;
    let values = arrow_buffer::ScalarBuffer::<T::Native>::from(wrap_buffer(
        original.values().inner(),
        owner,
        work,
    )?);
    let nulls = wrap_nulls(original.nulls(), owner, work)?;
    let result = arrow_array::PrimitiveArray::<T>::try_new(values, nulls)
        .map_err(|_| invalid("primitive custody changed the original bitmap length"))?
        .with_data_type(original.data_type().clone());
    work.flush()?;
    let result = Arc::new(result) as ArrayRef;
    work.flush()?;
    Ok(result)
}

fn wrap_data<C: Send + Sync + 'static>(
    original: &ArrayData,
    owner: &HostShared<OriginalBacking<C>>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(ArrayData, bool), KernelFailure> {
    work.flush()?;
    let mut has_custody_buffer = !original.buffers().is_empty();
    let mut buffers = Vec::new();
    buffers
        .try_reserve_exact(original.buffers().len())
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    for buffer in original.buffers() {
        buffers.push(wrap_buffer(buffer, owner, work)?);
        work.step()?;
    }
    let mut children = Vec::new();
    children
        .try_reserve_exact(original.child_data().len())
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    for child in original.child_data() {
        let (child, child_has_custody_buffer) = wrap_data(child, owner, work)?;
        has_custody_buffer |= child_has_custody_buffer;
        children.push(child);
        work.step()?;
    }
    let nulls = wrap_nulls(original.nulls(), owner, work)?;
    has_custody_buffer |= nulls.is_some();
    work.flush()?;
    // SAFETY: every structural field and every visible byte comes from the
    // same original ArrayData. No field, logical offset, validity bit, child
    // order, nested metadata or primitive alignment changes in this operation.
    let data = unsafe {
        original
            .clone()
            .into_builder()
            .buffers(buffers)
            .child_data(children)
            .nulls(nulls)
            .build_unchecked()
    };
    work.flush()?;
    Ok((data, has_custody_buffer))
}

pub struct RetainedArrowResult {
    pub values: ArrayRef,
    pub(crate) original_carrier_stock: usize,
    pub(crate) retained_envelope: usize,
}

// Ordinary outputs have no source table to subtract. Keep a flat node's
// three data buffers and validity inline, with fallible scratch for wider
// graphs. Direct custody still uses a single typed block for its owner.
#[derive(Default)]
struct ResultBacking {
    inline: [Option<(usize, usize)>; 4],
    extra: std::collections::HashMap<usize, usize>,
    bytes: usize,
}
impl CustodyBackingObservation for ResultBacking {
    fn buffer(
        &mut self,
        buffer: &Buffer,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        work.step()?;
        let base = buffer.data_ptr().as_ptr().addr();
        let capacity = buffer.capacity();
        if capacity == 0 {
            return Ok(());
        }
        let previous = if let Some(slot) = self
            .inline
            .iter_mut()
            .find(|slot| slot.is_none_or(|(address, _)| address == base))
        {
            &mut slot.get_or_insert((base, 0)).1
        } else {
            self.extra
                .try_reserve(1)
                .map_err(|_| KernelFailure::ResourceExhausted)?;
            self.extra.entry(base).or_default()
        };
        // Custom buffers can declare different prefixes at the same base.
        if capacity > *previous {
            self.bytes = checked_add(self.bytes, capacity - *previous)?;
            *previous = capacity;
        }
        Ok(())
    }
}

/// Settle the distinct backing capacities and surviving owner records.
pub(crate) fn retain_result_backing(
    original: ArrayRef,
    charge: OpaqueRetainedCharge,
    reservation: &mut OpaqueReservation,
    allocator: HostAggregateAllocator,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<RetainedArrowResult, KernelFailure> {
    retain_result_backing_with(
        (original, charge),
        reservation,
        allocator,
        work,
        HostShared::try_new,
    )
}

/// Same custody author, with a single typed host block and no failure journal.
/// The supplied allocator is dedicated to this direct custody path.
pub fn retain_result_backing_direct(
    original: ArrayRef,
    charge: OpaqueRetainedCharge,
    reservation: &mut OpaqueReservation,
    allocator: HostAggregateAllocator,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<RetainedArrowResult, KernelFailure> {
    retain_result_backing_with(
        (original, charge),
        reservation,
        allocator,
        work,
        HostShared::try_new_direct,
    )
}

fn retain_result_backing_with(
    input: (ArrayRef, OpaqueRetainedCharge),
    reservation: &mut OpaqueReservation,
    allocator: HostAggregateAllocator,
    work: &mut EvaluationCheckpoints<'_>,
    make_owner: impl FnOnce(
        OriginalBacking<OpaqueRetainedCharge>,
        HostAggregateAllocator,
        &mut EvaluationCheckpoints<'_>,
    )
        -> Result<HostShared<OriginalBacking<OpaqueRetainedCharge>>, KernelFailure>,
) -> Result<RetainedArrowResult, KernelFailure> {
    let (original, mut charge) = input;
    work.flush()?;
    let data = original.to_data();
    work.flush()?;
    let mut settlement = ResultBacking::default();
    let metadata =
        custody_original_metadata(original.as_ref(), &data, work, Some(&mut settlement))?;
    let original_carrier_stock = settlement.bytes;
    drop(settlement);
    let retained = checked_add(original_carrier_stock, metadata)?;
    work.flush()?;
    charge.reconcile_under_reservation(retained, reservation)?;
    let owner = make_owner(
        OriginalBacking::new(original, data, charge),
        allocator,
        work,
    )?;
    let retained_envelope = checked_add(retained, owner.block_bytes())?;
    let values = wrap_original_group(owner, work)?;
    Ok(RetainedArrowResult {
        values,
        original_carrier_stock,
        retained_envelope,
    })
}

/// Allocate the shared owner through the same real host, without selecting
/// value math or inferring any admission from stock. The caller has already
/// granted the opaque metadata/payload envelope before constructing `data`.
fn granted_original_group<C: Send + Sync + 'static>(
    original: ArrayRef,
    data: ArrayData,
    custody: C,
    allocator: HostAggregateAllocator,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<HostShared<OriginalBacking<C>>, KernelFailure> {
    HostShared::try_new(
        OriginalBacking::new(original, data, custody),
        allocator,
        work,
    )
}

/// New copy backing and already-owned source have distinct owners. Retaining
/// the source preserves its original lease; it never authorizes fresh payload.
struct CopiedBacking<C: Send + Sync + 'static> {
    _source: C,
    _charge: OpaqueRetainedCharge,
}

pub(crate) struct RetainedCopiedArrowResult {
    pub(crate) values: ArrayRef,
    pub(crate) new_backing_envelope: usize,
    pub(crate) new_buffer_stock: usize,
}

/// One real buffer-identity table for post-copy settlement under an ALREADY
/// admitted peak. Source identities are not bytes, grants, or value decoders.
/// The actual HostVec owns each Layout; no observation replaces admission.
pub(crate) trait CopyInputBacking {
    fn source_count(&self) -> usize;
    fn source_array_at(&self, ordinal: usize) -> Option<&dyn Array>;
    fn index_array(&self) -> Option<&dyn Array>;
}
struct CopyInputPacket<C> {
    original: ArrayRef,
    source: C,
}

struct CopyBackingSettlement {
    identities: allocator_api2::vec::Vec<usize, HostAggregateAllocator>,
    source_phase: bool,
    source_identity_count: usize,
    aliases_source: bool,
    new_bytes: usize,
}
impl CopyBackingSettlement {
    fn new(allocator: HostAggregateAllocator) -> Self {
        Self {
            identities: allocator_api2::vec::Vec::new_in(allocator),
            source_phase: true,
            source_identity_count: 0,
            aliases_source: false,
            new_bytes: 0,
        }
    }
}
impl CustodyBackingObservation for CopyBackingSettlement {
    fn buffer(
        &mut self,
        buffer: &Buffer,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        work.step()?;
        let address = buffer.data_ptr().as_ptr().addr();
        for (ordinal, known) in self.identities.iter().enumerate() {
            work.step()?;
            if *known == address {
                if !self.source_phase
                    && ordinal < self.source_identity_count
                    && buffer.capacity() != 0
                {
                    self.aliases_source = true;
                }
                return Ok(());
            }
        }
        // A zero-capacity buffer owns no newly allocated payload. Source custom
        // Buffers remain pinned by their original input owner independently.
        if self.identities.try_reserve(1).is_err() {
            return Err(self
                .identities
                .allocator()
                .recorded_failure()
                .unwrap_or_else(|| {
                    invalid("copy backing identity table exceeds its representable Layout")
                }));
        }
        self.identities.push(address);
        if !self.source_phase {
            self.new_bytes = checked_add(self.new_bytes, buffer.capacity())?;
        }
        Ok(())
    }
}

/// The resource author must have granted the whole copy/transient/metadata
/// envelope BEFORE the original Arrow copy. Its immutable retained bound
/// excludes already-owned source payload, including Dictionary/View buffers.
/// Facts are sealed by the SAME selected-copy traversal and bound to the actual
/// original take result once. No caller-supplied byte estimate can enter here.
pub(crate) fn retain_copied_result_backing<C: CopyInputBacking + Send + Sync + 'static>(
    original: ArrayRef,
    source: C,
    charge: OpaqueRetainedCharge,
    reservation: &mut OpaqueReservation,
    allocator: HostAggregateAllocator,
    facts: &crate::selected_copy::CopyOperationFacts,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<RetainedCopiedArrowResult, KernelFailure> {
    retain_copy_backing_with_source_transfer(
        (original, source),
        charge,
        reservation,
        allocator,
        facts,
        work,
        (false, |source| source),
    )
}

/// Only the narrow flat take caller may release the original input after the
/// same settlement proves that every nonempty output backing is independent.
/// Identity observes aliasing here; it never asserts that a buffer was funded.
pub(crate) fn retain_independent_flat_take_backing<C: CopyInputBacking + Send + Sync + 'static>(
    original: ArrayRef,
    source: C,
    charge: OpaqueRetainedCharge,
    reservation: &mut OpaqueReservation,
    allocator: HostAggregateAllocator,
    facts: &crate::selected_copy::CopyOperationFacts,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<RetainedCopiedArrowResult, KernelFailure> {
    retain_copy_backing_with_source_transfer(
        (original, source),
        charge,
        reservation,
        allocator,
        facts,
        work,
        (true, drop),
    )
}

fn retain_copy_backing_with_source_transfer<C, D>(
    input: (ArrayRef, C),
    mut charge: OpaqueRetainedCharge,
    reservation: &mut OpaqueReservation,
    allocator: HostAggregateAllocator,
    facts: &crate::selected_copy::CopyOperationFacts,
    work: &mut EvaluationCheckpoints<'_>,
    transfer: (bool, impl FnOnce(C) -> D),
) -> Result<RetainedCopiedArrowResult, KernelFailure>
where
    C: CopyInputBacking + Send + Sync + 'static,
    D: Send + Sync + 'static,
{
    let (original, source) = input;
    let (independent, transfer) = transfer;
    // Failed exits destroy output aliases before their source lease. No
    // temporary caller Arc loan can outlive and invalidate this custody order.
    let packet = CopyInputPacket { original, source };
    if !facts.matches_original_copy(&packet.original) {
        return Err(invalid(
            "copy custody received facts for another actual Arrow result",
        ));
    }
    if !reservation.belongs_to_allocator(&allocator) {
        return Err(invalid(
            "copy custody uses a different actual reservation host",
        ));
    }
    // Reservation remains live across original to_data construction. This is
    // not post-copy grant: its amount came from the pre-copy resource author.
    work.flush()?;
    let data = packet.original.to_data();
    work.flush()?;
    // Source/index loans are created inside the SAME earlier metadata/peak
    // reservation. Their identities classify aliases, never infer a grant.
    let mut source_data = allocator_api2::vec::Vec::<ArrayData, _>::new_in(allocator.clone());
    if source_data
        .try_reserve_exact(packet.source.source_count())
        .is_err()
    {
        return Err(allocator.recorded_failure().unwrap_or_else(|| {
            invalid("copy source metadata table exceeds its representable Layout")
        }));
    }
    for ordinal in 0..packet.source.source_count() {
        work.step()?;
        let source = packet
            .source
            .source_array_at(ordinal)
            .ok_or_else(|| invalid("copied backing owner has no exact source ordinal"))?;
        source_data.push(source.to_data());
        work.flush()?;
    }
    let index_data = match packet.source.index_array() {
        Some(indices) => {
            let data = indices.to_data();
            work.flush()?;
            Some(data)
        }
        None => None,
    };
    let mut settlement = CopyBackingSettlement::new(allocator.clone());
    for (ordinal, data) in source_data.iter().enumerate() {
        let source = packet
            .source
            .source_array_at(ordinal)
            .ok_or_else(|| invalid("copied backing owner has no exact source ordinal"))?;
        custody_original_metadata(source, data, work, Some(&mut settlement))?;
    }
    if let Some(index_data) = &index_data {
        let indices = packet
            .source
            .index_array()
            .ok_or_else(|| invalid("copied backing owner has no original index array"))?;
        custody_original_metadata(indices, index_data, work, Some(&mut settlement))?;
    }
    settlement.source_identity_count = settlement.identities.len();
    settlement.source_phase = false;
    let metadata =
        custody_original_metadata(packet.original.as_ref(), &data, work, Some(&mut settlement))?;
    let new_buffer_stock = settlement.new_bytes;
    if independent && settlement.aliases_source {
        return Err(invalid(
            "flat take retained a nonempty original input backing",
        ));
    }
    drop(settlement);
    drop(index_data);
    drop(source_data);
    let retained = checked_add(new_buffer_stock, metadata)?;
    charge.reconcile_under_reservation(retained, reservation)?;
    let owner = granted_original_group(
        packet.original,
        data,
        CopiedBacking {
            _source: transfer(packet.source),
            _charge: charge,
        },
        allocator,
        work,
    )?;
    let envelope = checked_add(retained, owner.block_bytes())?;
    let values = wrap_original_group(owner, work)?;
    Ok(RetainedCopiedArrowResult {
        values,
        new_backing_envelope: envelope,
        new_buffer_stock,
    })
}

/// ONE original immutable Buffer/ArrayData custody author for output charges
/// and already-owned source leases. Generic custody never selects value math.
fn wrap_original_group<C: Send + Sync + 'static>(
    mut owner: HostShared<OriginalBacking<C>>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    // Extract the private one-time loan before publishing any owner clones.
    // No callback or allocation occurs during this exclusive mutation. The
    // local loan is destroyed before the owner parameter on every exit,
    // including a refusal partway through wrapping or final observation.
    let loan = owner
        .get_mut()
        .ok_or_else(|| invalid("original custody loan requires its unique construction owner"))?
        .loan
        .take()
        .ok_or_else(|| invalid("original custody loan was already consumed"))?;
    if normalized_primitive_nulls(loan.original.as_ref(), &loan.data).is_some() {
        let original = loan.original.as_ref();
        return arrow_array::downcast_primitive_array!(
            original => { wrap_primitive(original, &owner, work) }
            _ => Err(invalid("primitive custody requires its exact typed Arrow carrier")),
        );
    }
    let (data, has_custody_buffer) = wrap_data(&loan.data, &owner, work)?;
    work.flush()?;
    let result = if !has_custody_buffer {
        // The same recursive wrap proved that no node has a custodian.
        // Keep the actual source on the root, including Struct<Null> and
        // fixed-size-list metadata, without inventing a validity buffer.
        Arc::new(BufferlessResult {
            values: make_array(data),
            owner: owner.clone(),
        }) as ArrayRef
    } else {
        make_array(data)
    };
    work.flush()?;
    Ok(result)
}

struct BufferlessResult<C> {
    values: ArrayRef,
    owner: HostShared<OriginalBacking<C>>,
}
impl<C> std::fmt::Debug for BufferlessResult<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.values.fmt(f)
    }
}
// SAFETY: this wrapper is created only from make_array(original ArrayData)
// when neither the root nor any child data has a Buffer or validity bitmap.
// Child metadata alone cannot keep a BufferCustodian alive. Every Array
// fact and as_any downcast is delegated to that SAME immutable built-in array;
// no length, type, offset, bitmap, alignment, or pointer is authored here.
// slice delegates bounds/type construction to the original array and retains
// the same custody owner. The extra owner does not affect Arrow data facts.
unsafe impl<C: Send + Sync + 'static> Array for BufferlessResult<C> {
    fn as_any(&self) -> &dyn Any {
        self.values.as_any()
    }
    fn to_data(&self) -> ArrayData {
        self.values.to_data()
    }
    fn into_data(self) -> ArrayData {
        self.values.to_data()
    }
    fn data_type(&self) -> &DataType {
        self.values.data_type()
    }
    fn slice(&self, offset: usize, length: usize) -> ArrayRef {
        Arc::new(Self {
            values: self.values.slice(offset, length),
            owner: self.owner.clone(),
        })
    }
    fn len(&self) -> usize {
        self.values.len()
    }
    fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
    fn offset(&self) -> usize {
        self.values.offset()
    }
    fn nulls(&self) -> Option<&NullBuffer> {
        self.values.nulls()
    }
    fn logical_nulls(&self) -> Option<NullBuffer> {
        self.values.logical_nulls()
    }
    fn get_buffer_memory_size(&self) -> usize {
        self.values.get_buffer_memory_size()
    }
    fn get_array_memory_size(&self) -> usize {
        self.values.get_array_memory_size()
    }
}

/// Actual caller-owned input backing. Moving the owner here preserves its
/// original authority and teardown; this type creates no payload grant. Only
/// its immutable shared block is allocated through the actual supplied host.
pub struct SourceBackingOwner<C: Send + Sync + 'static> {
    backing: HostShared<C>,
    allocator: HostAggregateAllocator,
    host: Arc<dyn crate::AggregateStateAllocator>,
}
impl<C: Send + Sync + 'static> Clone for SourceBackingOwner<C> {
    fn clone(&self) -> Self {
        Self {
            backing: self.backing.clone(),
            allocator: self.allocator.clone(),
            host: Arc::clone(&self.host),
        }
    }
}
impl<C: Send + Sync + 'static> SourceBackingOwner<C> {
    /// Fresh typed holder requests, without allocating or granting capacity.
    pub fn owned_request_facts() -> Result<SourceCustodyRequestFacts, crate::ScalarResourceError> {
        SourceCustodyRequestFacts::owned(
            HostShared::<C>::allocation_layout(),
            HostAggregateAllocator::metadata_allocation_bytes(),
        )
    }

    /// Upper bounds for rewrapping a built-in IPC Utf8View or Int32/Utf8
    /// dictionary. The caller supplies a proved upper bound on external
    /// view buffers, or zero for a dictionary. Either carrier may have
    /// validity buffers. The original payload, preparation prefix and typed
    /// source owner initialization are separate. A nonzero global size floor
    /// excludes individually known smaller view-buffer wrappers.
    pub fn flat_ipc_request_upper(
        data_type: &DataType,
        max_variadic_buffers: usize,
        global_minimum_size: usize,
    ) -> Result<SourceCustodyRequestFacts, KernelFailure> {
        source_custody_resources::flat_ipc_request_upper(
            data_type,
            max_variadic_buffers,
            global_minimum_size,
            &source_request_pricing::<C>(),
        )
    }

    /// Move an already-paid source into a dedicated cold direct allocator.
    /// The caller funds the prefix before entry and qualifies its callbacks.
    /// Failure drops C: surviving raw aliases still need their original owner.
    pub fn try_from_owned_direct(
        backing: C,
        host: Arc<dyn crate::AggregateStateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Self, KernelFailure> {
        work.flush()?;
        let capability = OpaqueRetainedCharge::try_new(Arc::clone(&host))?;
        drop(capability);
        work.flush()?;
        let allocator = HostAggregateAllocator::try_new(Arc::clone(&host))?;
        work.flush()?;
        let backing = HostShared::try_new_direct(backing, allocator.clone(), work)?;
        Ok(Self {
            backing,
            allocator,
            host,
        })
    }

    pub fn try_from_owned(
        backing: C,
        host: Arc<dyn crate::AggregateStateAllocator>,
        control: &dyn crate::KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        let observation = crate::kernel_control::KernelControlObservation::new(control);
        observation.checkpoint(0)?;
        let mut work = EvaluationCheckpoints::new(&observation);
        let result: Result<Self, KernelFailure> = (|| {
            // Refuse absent capability before moving any source to a published
            // owner. Its original Drop still runs on every failed path.
            let capability = OpaqueRetainedCharge::try_new(Arc::clone(&host))?;
            drop(capability);
            work.flush()?;
            let allocator = HostAggregateAllocator::try_new(Arc::clone(&host))?;
            work.flush()?;
            let backing = HostShared::try_new(backing, allocator.clone(), &mut work)?;
            Ok(Self {
                backing,
                allocator,
                host,
            })
        })();
        match result {
            Ok(value) => {
                work.finish()?;
                observation.finish(Ok(value))
            }
            Err(cause) => observation.finish(Err(cause)),
        }
    }
    pub fn borrowed(&self) -> &C {
        &self.backing
    }
}

/// Source lease and newly admitted metadata have different responsibilities.
/// The original shared source owner is destroyed before its wrapping metadata
/// charge. Each buffer custodian destroys its own payload alias before the
/// last shared source/metadata custody exits.
struct SourceCustody<C: Send + Sync + 'static> {
    _source: SourceBackingOwner<C>,
    _metadata: OpaqueRetainedCharge,
}

fn source_request_pricing<C: Send + Sync + 'static>() -> SourceRequestPricing {
    SourceRequestPricing {
        group: HostShared::<OriginalBacking<SourceCustody<C>>>::allocation_layout(),
        custodian: Layout::new::<BufferCustodian<SourceCustody<C>>>(),
        bufferless: Layout::new::<BufferlessResult<SourceCustody<C>>>(),
    }
}

/// A sealed request packet borrowing the exact audited source continuation.
/// The caller supplies the original source premise and its actual paid owner;
/// neither schema nor as_any alone certifies an arbitrary Array implementation.
pub struct PreparedSourceCustody<'source, C: Send + Sync + 'static> {
    original: &'source ArrayRef,
    facts: SourceCustodyRequestFacts,
    identity: PhantomData<C>,
}
impl<'source, C: Send + Sync + 'static> PreparedSourceCustody<'source, C> {
    /// No ArrayData, ArrayRef clone, Field clone, or grant is created here.
    /// The caller has already funded the preparation prefix and callbacks.
    pub fn prepare(
        original: &'source ArrayRef,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Self, KernelFailure> {
        work.flush()?;
        let pricing = source_request_pricing::<C>();
        let facts =
            crate::array_backing_geometry::source_request_facts(original.as_ref(), &pricing, work)?;
        Ok(Self {
            original,
            facts,
            identity: PhantomData,
        })
    }
    pub const fn request_facts(&self) -> SourceCustodyRequestFacts {
        self.facts
    }

    /// Consume the same source loan under an already-paid complete operation.
    /// Only GLOBAL metadata is transferred from this same-host reservation;
    /// typed blocks have separate host grants. The original source is not paid
    /// again. This path borrows work and owns neither completion nor a journal.
    ///
    /// The caller's qualified GLOBAL physical owner must survive real free,
    /// including outer Arc/Weak tails after the opaque charge has exited.
    pub fn retain(
        self,
        source: &SourceBackingOwner<C>,
        reservation: &mut OpaqueReservation,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        work.flush()?;
        if !reservation.belongs_to_allocator(&source.allocator) {
            return Err(invalid(
                "source custody uses a different actual reservation host",
            ));
        }
        let mut metadata = OpaqueRetainedCharge::try_new(Arc::clone(&source.host))?;
        metadata.reconcile_under_reservation(self.facts.global_retained_upper(), reservation)?;
        work.flush()?;
        let data = self.original.to_data();
        work.flush()?;
        let owner = HostShared::try_new_direct(
            OriginalBacking::new(
                Arc::clone(self.original),
                data,
                SourceCustody {
                    _source: source.clone(),
                    _metadata: metadata,
                },
            ),
            source.allocator.clone(),
            work,
        )?;
        // Same original buffer transform, rebox, refcounts, and destruction.
        wrap_original_group(owner, work)
    }
}

/// Alias one original source array while transferring its ACTUAL input owner
/// to every returned Buffer. The original owner must contain the real source
/// backing/lease, not a numerical observation token. No input stock is charged
/// a second time here, and no allocating to_data occurs before host admission.
pub fn retain_source_backing<C: Send + Sync + 'static>(
    original: ArrayRef,
    source: &SourceBackingOwner<C>,
    control: &dyn crate::KernelEvaluationControl,
) -> Result<ArrayRef, KernelFailure> {
    let observation = crate::kernel_control::KernelControlObservation::new(control);
    observation.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(&observation);
    let result: Result<ArrayRef, KernelFailure> = (|| {
        let envelope =
            crate::array_backing_geometry::source_metadata_bytes(original.as_ref(), &mut work)?;
        let mut metadata = OpaqueRetainedCharge::try_new(Arc::clone(&source.host))?;
        work.flush()?;
        let mut reservation = metadata.reserve_operation(envelope)?;
        work.flush()?;
        // This is the original Arrow author. The preceding reservation covers
        // its actual variable buffer/child tables without any value decoding.
        let data = original.to_data();
        work.flush()?;
        let actual_metadata = custody_original_metadata(original.as_ref(), &data, &mut work, None)?;
        metadata.reconcile_under_reservation(actual_metadata, &mut reservation)?;
        let owner = HostShared::try_new(
            OriginalBacking::new(
                original,
                data,
                SourceCustody {
                    _source: source.clone(),
                    _metadata: metadata,
                },
            ),
            source.allocator.clone(),
            &mut work,
        )?;
        // The same ONE buffer transform is used by original scalar output
        // and existing source aliases; no new serializer or value operation.
        let result = wrap_original_group(owner, &mut work)?;
        drop(reservation);
        Ok(result)
    })();
    match result {
        Ok(value) => {
            work.finish()?;
            observation.finish(Ok(value))
        }
        Err(cause) => observation.finish(Err(cause)),
    }
}

#[test]
fn buffer_adoption_preserves_the_vec_payload() {
    let values = vec![11_i32, 23, 37];
    let original_payload = values.as_ptr().cast::<u8>();
    let buffer = Buffer::from_vec(values);
    assert_eq!(buffer.as_ptr(), original_payload);
    assert_eq!(buffer.typed_data::<i32>(), &[11, 23, 37]);
}

#[cfg(test)]
mod primitive_validity_custody_tests {
    use super::*;
    use crate::testkit::custody::{Control, Host, Owner, causes};
    use arrow_array::{Int8Array, Int16Array, Int32Array, Int64Array, TimestampNanosecondArray};
    use arrow_buffer::ScalarBuffer;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn all_valid(offset: usize, len: usize) -> NullBuffer {
        // This is a real original bitmap allocation with a non-byte-aligned
        // view, not a replacement invented by custody after normalization.
        let bytes = (offset + len).div_ceil(8);
        NullBuffer::new(BooleanBuffer::new(
            Buffer::from_vec(vec![u8::MAX; bytes]),
            offset,
            len,
        ))
    }

    fn retain_source(
        original: ArrayRef,
        host: Arc<Host>,
        drops: Arc<AtomicUsize>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure> {
        let source = SourceBackingOwner::try_from_owned(Owner(drops), host, control)?;
        retain_source_backing(original, &source, control)
    }

    #[test]
    fn arrow_result_custody_all_valid_primitive_slices_keep_original_allocations_and_last_owner() {
        for bitmap_last in [false, true] {
            let values = ScalarBuffer::from((0..17).collect::<Vec<i32>>()).slice(2, 9);
            let original: ArrayRef = Arc::new(Int32Array::new(values, Some(all_valid(3, 9))));
            let array = original.as_any().downcast_ref::<Int32Array>().unwrap();
            let value_pointer = array.values().inner().data_ptr();
            let value_offset = array.values().inner().ptr_offset();
            let bitmap_pointer = array.nulls().unwrap().buffer().data_ptr();
            assert_eq!(array.nulls().unwrap().null_count(), 0);
            assert!(original.to_data().nulls().is_none());

            let host = Arc::new(Host::default());
            let drops = Arc::new(AtomicUsize::new(0));
            let result =
                retain_source(original, host.clone(), drops.clone(), &Control::default()).unwrap();
            let array = result.as_any().downcast_ref::<Int32Array>().unwrap();
            assert_eq!(array.values().as_ref(), &[2, 3, 4, 5, 6, 7, 8, 9, 10]);
            assert_eq!(array.values().inner().data_ptr(), value_pointer);
            assert_eq!(array.values().inner().ptr_offset(), value_offset);
            let nulls = array
                .nulls()
                .expect("retain the actual original all-valid bitmap");
            assert_eq!(nulls.buffer().data_ptr(), bitmap_pointer);
            assert_eq!(nulls.offset(), 3);
            assert_eq!(nulls.len(), 9);
            assert_eq!(nulls.null_count(), 0);
            let slice = result.slice(1, 5);
            let sliced = slice.as_any().downcast_ref::<Int32Array>().unwrap();
            assert_eq!(sliced.values().as_ref(), &[3, 4, 5, 6, 7]);
            assert_eq!(sliced.nulls().unwrap().buffer().data_ptr(), bitmap_pointer);
            assert_eq!(sliced.nulls().unwrap().offset(), 4);
            let values = sliced.values().inner().clone();
            let bitmap = sliced.nulls().unwrap().buffer().clone();
            drop(slice);
            drop(result);
            assert_eq!(drops.load(Ordering::SeqCst), 0);
            let last = if bitmap_last {
                drop(values);
                bitmap
            } else {
                drop(bitmap);
                values
            };
            assert_eq!(drops.load(Ordering::SeqCst), 0);
            assert!(host.ledger.lock().unwrap().opaque > 0);
            std::thread::spawn(move || drop(last)).join().unwrap();
            assert_eq!(drops.load(Ordering::SeqCst), 1);
            host.zero();
        }
    }

    struct TrackedBuffer {
        _backing: Buffer,
        drops: Arc<AtomicUsize>,
    }
    impl Drop for TrackedBuffer {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    fn tracked_buffer(backing: Buffer, drops: Arc<AtomicUsize>) -> Buffer {
        let pointer = backing.data_ptr();
        let offset = backing.ptr_offset();
        let len = offset.checked_add(backing.len()).unwrap();
        let view_len = backing.len();
        let owner = Arc::new(TrackedBuffer {
            _backing: backing,
            drops,
        });
        // SAFETY: owner owns exactly the supplied immutable Buffer, whose
        // initialized base prefix is len bytes. No allocation layout, spare
        // capacity, provenance or lifetime is inferred from a raw address.
        unsafe { Buffer::from_custom_allocation(pointer, len, owner) }
            .slice_with_length(offset, view_len)
    }

    #[test]
    fn arrow_result_custody_each_original_buffer_frees_before_its_sibling_in_both_orders() {
        for has_null in [false, true] {
            for bitmap_last in [false, true] {
                let value_drops = Arc::new(AtomicUsize::new(0));
                let bitmap_drops = Arc::new(AtomicUsize::new(0));
                let values =
                    tracked_buffer(Buffer::from_vec((0..17i32).collect()), value_drops.clone());
                let mut bitmap = vec![u8::MAX; 2];
                if has_null {
                    bitmap[0] &= !(1 << 5);
                }
                let bitmap = tracked_buffer(Buffer::from_vec(bitmap), bitmap_drops.clone());
                let values = ScalarBuffer::<i32>::new(values, 2, 9);
                let nulls = NullBuffer::new(BooleanBuffer::new(bitmap, 3, 9));
                let original: ArrayRef = Arc::new(Int32Array::new(values, Some(nulls)));
                let host = Arc::new(Host::default());
                let owner_drops = Arc::new(AtomicUsize::new(0));
                let result = retain_source(
                    original,
                    host.clone(),
                    owner_drops.clone(),
                    &Control::default(),
                )
                .unwrap();
                let array = result.as_any().downcast_ref::<Int32Array>().unwrap();
                assert_eq!(array.values().as_ref(), &[2, 3, 4, 5, 6, 7, 8, 9, 10]);
                assert_eq!(array.null_count(), usize::from(has_null));
                let values = array.values().inner().clone();
                let bitmap = array.nulls().unwrap().buffer().clone();
                drop(result);
                assert_eq!(value_drops.load(Ordering::SeqCst), 0);
                assert_eq!(bitmap_drops.load(Ordering::SeqCst), 0);
                let (first, last, first_drops, last_drops) = if bitmap_last {
                    (values, bitmap, value_drops, bitmap_drops)
                } else {
                    (bitmap, values, bitmap_drops, value_drops)
                };
                std::thread::spawn(move || drop(first)).join().unwrap();
                assert_eq!(
                    first_drops.load(Ordering::SeqCst),
                    1,
                    "the first physical source allocation is no longer pinned by the sibling"
                );
                assert_eq!(last_drops.load(Ordering::SeqCst), 0);
                assert_eq!(owner_drops.load(Ordering::SeqCst), 0);
                assert!(
                    host.ledger.lock().unwrap().opaque > 0,
                    "shared metadata custody remains until the actual last alias"
                );
                std::thread::spawn(move || drop(last)).join().unwrap();
                assert_eq!(last_drops.load(Ordering::SeqCst), 1);
                assert_eq!(owner_drops.load(Ordering::SeqCst), 1);
                host.zero();
            }
        }
    }

    #[test]
    fn arrow_result_custody_repeated_wraps_release_on_a_small_stack() {
        const WRAPS: usize = 10_000;
        let source_drops = Arc::new(AtomicUsize::new(0));
        let owner_drops = Arc::new(AtomicUsize::new(0));
        let host = Arc::new(Host::default());
        let values = tracked_buffer(Buffer::from_vec(vec![7_i64, 11]), source_drops.clone());
        let mut array: ArrayRef = Arc::new(Int64Array::new(ScalarBuffer::new(values, 0, 2), None));
        for _ in 0..WRAPS {
            // Each custody object is released here. Only the Buffer keeps it.
            array = retain_source(
                array,
                host.clone(),
                owner_drops.clone(),
                &Control::default(),
            )
            .unwrap();
        }
        let last = array.to_data().buffers()[0].clone();
        drop(array);
        assert_eq!(last.typed_data::<i64>(), &[7, 11]);
        assert_eq!(source_drops.load(Ordering::SeqCst), 0);
        assert_eq!(owner_drops.load(Ordering::SeqCst), 0);
        assert!(host.opaque_bytes() > 0);
        std::thread::Builder::new()
            .stack_size(512 * 1024)
            .spawn(move || drop(last))
            .unwrap()
            .join()
            .unwrap();
        assert_eq!(source_drops.load(Ordering::SeqCst), 1);
        assert_eq!(owner_drops.load(Ordering::SeqCst), WRAPS);
        host.zero();
    }

    #[test]
    fn arrow_result_custody_original_primitive_bitmap_presence_and_metadata_are_exact() {
        let mut originals: Vec<ArrayRef> = Vec::new();
        macro_rules! signed {
            ($array:ty, $native:ty) => {
                originals.push(Arc::new(<$array>::new(
                    ScalarBuffer::from(vec![7 as $native, 11 as $native]),
                    Some(all_valid(1, 2)),
                )));
            };
        }
        signed!(Int8Array, i8);
        signed!(Int16Array, i16);
        signed!(Int32Array, i32);
        signed!(Int64Array, i64);
        originals.push(Arc::new(
            TimestampNanosecondArray::new(
                ScalarBuffer::from(vec![7_i64, 11]),
                Some(all_valid(1, 2)),
            )
            .with_timezone("UTC"),
        ));
        originals.push(Arc::new(Int32Array::from(vec![7, 11])));
        originals.push(Arc::new(Int32Array::from(vec![Some(7), None])));
        originals.push(Arc::new(Int32Array::new(
            ScalarBuffer::from(Vec::<i32>::new()),
            Some(all_valid(3, 0)),
        )));
        for original in originals {
            let control = Control::default();
            let data = original.to_data();
            let normalized = normalized_primitive_nulls(original.as_ref(), &data).is_some();
            let plain =
                custody_metadata_upper_bound(&data, &mut EvaluationCheckpoints::new(&control))
                    .unwrap();
            let actual = custody_original_metadata(
                original.as_ref(),
                &data,
                &mut EvaluationCheckpoints::new(&control),
                None,
            )
            .unwrap();
            assert_eq!(
                actual - plain,
                if normalized {
                    custom_buffer_metadata()
                } else {
                    0
                }
            );
            let expected_type = original.data_type().clone();
            let expected_nulls = original.nulls().map(|nulls| {
                (
                    nulls.buffer().data_ptr(),
                    nulls.offset(),
                    nulls.len(),
                    nulls.null_count(),
                )
            });
            let host = Arc::new(Host::default());
            let drops = Arc::new(AtomicUsize::new(0));
            let result = retain_source(original, host.clone(), drops.clone(), &control).unwrap();
            assert_eq!(result.data_type(), &expected_type);
            assert_eq!(
                result.nulls().map(|nulls| {
                    (
                        nulls.buffer().data_ptr(),
                        nulls.offset(),
                        nulls.len(),
                        nulls.null_count(),
                    )
                }),
                expected_nulls,
            );
            drop(result);
            assert_eq!(drops.load(Ordering::SeqCst), 1);
            host.zero();
        }
    }

    #[test]
    fn arrow_result_custody_copy_settlement_observes_actual_normalized_bitmap_identity() {
        let original: ArrayRef = Arc::new(Int32Array::new(
            ScalarBuffer::from(vec![7_i32, 11]),
            Some(all_valid(1, 2)),
        ));
        let host = Arc::new(Host::default());
        let allocator = HostAggregateAllocator::try_new(host.clone()).unwrap();
        let control = Control::default();
        let mut work = EvaluationCheckpoints::new(&control);
        let mut settlement = CopyBackingSettlement::new(allocator.clone());
        let data = original.to_data();
        custody_original_metadata(original.as_ref(), &data, &mut work, Some(&mut settlement))
            .unwrap();
        assert_eq!(settlement.identities.len(), 2);
        settlement.source_phase = false;
        custody_original_metadata(original.as_ref(), &data, &mut work, Some(&mut settlement))
            .unwrap();
        assert_eq!(settlement.new_bytes, 0, "the source bitmap is an alias");
        let copied: ArrayRef = Arc::new(Int32Array::new(
            original
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()
                .clone(),
            Some(all_valid(1, 2)),
        ));
        let new_bitmap_capacity = copied.nulls().unwrap().buffer().capacity();
        custody_original_metadata(
            copied.as_ref(),
            &copied.to_data(),
            &mut work,
            Some(&mut settlement),
        )
        .unwrap();
        assert_eq!(settlement.identities.len(), 3);
        assert_eq!(settlement.new_bytes, new_bitmap_capacity);
        drop(settlement);
        drop(allocator);
        host.zero();
    }

    #[test]
    fn arrow_result_custody_original_output_bitmap_loan_keeps_its_actual_charge() {
        let host = Arc::new(Host::default());
        let charge = OpaqueRetainedCharge::try_new(host.clone()).unwrap();
        let mut reservation = charge.reserve_operation(1 << 20).unwrap();
        let original: ArrayRef = Arc::new(Int16Array::new(
            ScalarBuffer::from(vec![7_i16, 11]),
            Some(all_valid(1, 2)),
        ));
        let bitmap = original.nulls().unwrap().buffer();
        let bitmap_pointer = bitmap.data_ptr();
        let expected = original.to_data().buffers()[0].capacity()
            + bitmap.capacity()
            + 2 * size_of::<BufferCustodian<OpaqueRetainedCharge>>();
        let allocator = HostAggregateAllocator::try_new(host.clone()).unwrap();
        let control = Control::default();
        let result = retain_result_backing(
            original,
            charge,
            &mut reservation,
            allocator,
            &mut EvaluationCheckpoints::new(&control),
        )
        .unwrap();
        drop(reservation);
        let bitmap = result.values.nulls().unwrap().buffer().clone();
        assert_eq!(bitmap.data_ptr(), bitmap_pointer);
        drop(result);
        assert_eq!(host.opaque_bytes(), expected);
        drop(bitmap);
        host.zero();
    }

    #[test]
    fn arrow_result_custody_all_valid_primitive_preserves_each_original_control_failure() {
        struct Refusal {
            calls: AtomicUsize,
            stop: usize,
            cause: KernelFailure,
        }
        impl KernelEvaluationControl for Refusal {
            fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
                if self.calls.fetch_add(1, Ordering::SeqCst) == self.stop {
                    Err(self.cause.clone())
                } else {
                    Ok(())
                }
            }
            fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
                panic!("custody never waits")
            }
        }
        let original: ArrayRef = Arc::new(Int32Array::new(
            ScalarBuffer::from(vec![7_i32, 11]),
            Some(all_valid(1, 2)),
        ));
        let control = Control::default();
        let host = Arc::new(Host::default());
        let drops = Arc::new(AtomicUsize::new(0));
        drop(retain_source(original.clone(), host.clone(), drops.clone(), &control).unwrap());
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        host.zero();
        let checkpoints = control.trace.lock().unwrap().len();
        assert!(checkpoints > 0);
        for cause in causes() {
            for stop in 0..checkpoints {
                let host = Arc::new(Host::default());
                let drops = Arc::new(AtomicUsize::new(0));
                let control = Refusal {
                    calls: AtomicUsize::new(0),
                    stop,
                    cause: cause.clone(),
                };
                assert!(matches!(
                    retain_source(original.clone(), host.clone(), drops.clone(), &control),
                    Err(actual) if actual == cause
                ));
                assert_eq!(control.calls.load(Ordering::SeqCst), stop + 1);
                assert_eq!(drops.load(Ordering::SeqCst), 1);
                host.zero();
            }
        }
    }
}

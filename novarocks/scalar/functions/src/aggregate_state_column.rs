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

//! Owned, growable aggregate state storage for one prepared call.
//!
//! A long-lived aggregate operator keeps one column per call and grows it as
//! new groups appear. The column owns both the typed states and their backing
//! blocks, so the operator never holds a slot that borrows its own storage.
//! Blocks come from a host allocator: allocation authority and memory
//! accounting stay with the host, and a block is returned only after every
//! typed state inside it was destroyed.

use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::kernel_control::invalid;
use crate::{
    AggregateBatchInvocation, AggregateStateSlot, KernelEvaluationControl, KernelFailure,
    PreparedAggregateHandle, SelectedAggregateMergeInput, SelectedAggregateUpdateInput,
};
use arrow_array::ArrayRef;
use std::sync::OnceLock;
use std::{alloc::Layout, fmt, mem::MaybeUninit, num::NonZeroUsize, ptr::NonNull, sync::Arc};

/// Host authority over aggregate state backing memory.
pub trait AggregateStateAllocator: Send + Sync {
    /// Only the initializer of a grouped state supplies a column. Temporary
    /// invocation buffers use the actual host directly.
    fn column_allocator(&self) -> Option<Result<HostAggregateAllocator, KernelFailure>> {
        None
    }

    /// Optional authority for opaque library backing. Existing block-only
    /// allocators retain their original behavior and do not fabricate a grant.
    fn opaque_allocation_host(&self) -> Option<&dyn crate::opaque_memory::OpaqueAllocationHost> {
        None
    }

    /// One block of exactly `layout`, which has a nonzero size. The host
    /// accounts for it until it is released.
    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure>;

    /// Return one block.
    ///
    /// # Safety
    /// `block` came from `allocate(layout)` on this allocator, with this exact
    /// `layout`, and is never used again.
    unsafe fn release(&self, block: NonNull<u8>, layout: Layout);
}

/// The process heap with no admission of its own. A host that admits or
/// accounts aggregate memory supplies its own allocator instead.
#[derive(Clone, Copy, Debug, Default)]
pub struct UnaccountedAggregateStateAllocator;

impl AggregateStateAllocator for UnaccountedAggregateStateAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        if layout.size() == 0 {
            return Err(invalid("aggregate state block has no size"));
        }
        // SAFETY: the layout has a nonzero size.
        NonNull::new(unsafe { std::alloc::alloc(layout) }).ok_or(KernelFailure::ResourceExhausted)
    }

    unsafe fn release(&self, block: NonNull<u8>, layout: Layout) {
        // SAFETY: the caller returns a block this allocator produced with
        // exactly this layout.
        unsafe { std::alloc::dealloc(block.as_ptr(), layout) }
    }
}

/// Only shared by states in this call. The original host still owns all
/// allocations, including fixed backing and any opaque library operations.
struct ColumnAllocator {
    host: Arc<dyn AggregateStateAllocator>,
    storage: OnceLock<HostAggregateAllocator>,
}

impl AggregateStateAllocator for ColumnAllocator {
    fn column_allocator(&self) -> Option<Result<HostAggregateAllocator, KernelFailure>> {
        if let Some(storage) = self.storage.get() {
            return Some(Ok(storage.clone()));
        }
        // A failed initializer publishes nothing. In particular an original
        // cancellation cannot turn into a permanent refusal on this column.
        Some(
            HostAggregateAllocator::grouped(self.host.clone())
                .map(|storage| self.storage.get_or_init(|| storage).clone()),
        )
    }

    fn opaque_allocation_host(&self) -> Option<&dyn crate::opaque_memory::OpaqueAllocationHost> {
        self.host.opaque_allocation_host()
    }

    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        self.host.allocate(layout)
    }

    unsafe fn release(&self, block: NonNull<u8>, layout: Layout) {
        // SAFETY: initialization forwards unchanged layouts to this host.
        unsafe { self.host.release(block, layout) };
    }
}

/// Every group's typed state for one prepared aggregate call, in group index
/// order, over host-allocated blocks that never move.
pub struct AggregateStateColumn {
    /// Declared first and cleared before any block is released.
    states: Vec<AggregateStateSlot<'static>>,
    blocks: Vec<NonNull<u8>>,
    handle: PreparedAggregateHandle,
    allocator: Arc<dyn AggregateStateAllocator>,
    column: Arc<ColumnAllocator>,
    state_layout: Layout,
    /// Bytes between consecutive states; zero for a zero-sized state.
    stride: usize,
    states_per_block: usize,
    block_layout: Layout,
}

// SAFETY: the column uniquely owns its blocks and the states inside them; the
// raw block pointers are never shared. Every slot is Send, and the handle and
// allocator are Send + Sync. The column is not Sync: its slots are not.
unsafe impl Send for AggregateStateColumn {}

impl fmt::Debug for AggregateStateColumn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AggregateStateColumn")
            .field("states", &self.states.len())
            .field("blocks", &self.blocks.len())
            .field("state_layout", &self.state_layout)
            .finish_non_exhaustive()
    }
}

fn required_block(block: Layout, states_per_block: usize, initialized: usize) -> Option<Layout> {
    (block.size() != 0 && initialized.is_multiple_of(states_per_block)).then_some(block)
}

#[test]
fn zero_sized_states_never_request_backing() {
    let empty = Layout::from_size_align(0, 32).unwrap();
    for initialized in 0..=4 {
        assert!(required_block(empty, 2, initialized).is_none());
    }
}

impl AggregateStateColumn {
    pub fn try_new(
        handle: PreparedAggregateHandle,
        allocator: Arc<dyn AggregateStateAllocator>,
        states_per_block: NonZeroUsize,
    ) -> Result<Self, KernelFailure> {
        let state_layout = handle.state_layout();
        let stride = state_layout.pad_to_align().size();
        let block_layout = Layout::from_size_align(
            stride
                .checked_mul(states_per_block.get())
                .ok_or(KernelFailure::ResourceExhausted)?,
            state_layout.align(),
        )
        .map_err(|_| KernelFailure::ResourceExhausted)?;
        Ok(Self {
            states: Vec::new(),
            blocks: Vec::new(),
            handle,
            column: Arc::new(ColumnAllocator {
                host: allocator.clone(),
                storage: OnceLock::new(),
            }),
            allocator,
            state_layout,
            stride,
            states_per_block: states_per_block.get(),
            block_layout,
        })
    }

    pub fn handle(&self) -> &PreparedAggregateHandle {
        &self.handle
    }

    /// Number of initialized group states.
    pub fn len(&self) -> usize {
        self.states.len()
    }

    pub fn is_empty(&self) -> bool {
        self.states.is_empty()
    }

    /// Bytes of host-allocated backing currently held.
    pub fn backing_bytes(&self) -> usize {
        self.blocks.len() * self.block_layout.size()
    }

    /// Owner-reported heap retained by every state, for reconciliation. This
    /// fact does not authorize allocation.
    pub fn retained_heap_bytes(&self) -> usize {
        if let Some(storage) = self.column.storage.get() {
            // Slot lengths are subranges of these same pages.
            return storage.column_bytes();
        }
        self.states
            .iter()
            .map(AggregateStateSlot::retained_heap_bytes)
            .sum()
    }

    /// Estimate a variable-length result using the slot and its own retained
    /// payload. Shared page capacity belongs to the column, not to each group.
    pub fn group_state_bytes(&self, group: usize) -> Result<u128, KernelFailure> {
        let state = self.states.get(group).ok_or_else(|| {
            crate::kernel_control::invalid(
                "aggregate state group is outside the initialized column",
            )
        })?;
        Ok(self.stride as u128 + state.retained_heap_bytes() as u128)
    }

    /// Exact backing needed by the next push. Slot metadata, zero-sized
    /// states and unused positions in the current block need no new backing.
    pub fn next_block_layout(&self) -> Option<Layout> {
        required_block(self.block_layout, self.states_per_block, self.states.len())
    }

    /// Initialize the next group's state and return its index.
    pub fn push(&mut self, control: &dyn KernelEvaluationControl) -> Result<usize, KernelFailure> {
        self.push_inner(control, StateBackingBlock::try_new)
    }

    /// Construct the next state with a host-prepared block. Only the backing
    /// allocation uses the supplied operation, never slot metadata or initializers.
    ///
    /// # Safety
    /// On success the operation must return a fresh, uniquely owned block
    /// with the requested layout from the supplied allocator. This column
    /// returns it through that same allocator's release operation.
    pub unsafe fn push_with_block(
        &mut self,
        control: &dyn KernelEvaluationControl,
        allocate: impl FnOnce(
            &Arc<dyn AggregateStateAllocator>,
            Layout,
        ) -> Result<NonNull<u8>, KernelFailure>,
    ) -> Result<usize, KernelFailure> {
        if self.next_block_layout().is_none() {
            return Err(invalid("aggregate state does not require a new block"));
        }
        self.push_inner(control, |allocator, layout| {
            StateBackingBlock::try_new_with(allocator, layout, allocate)
        })
    }

    fn push_inner(
        &mut self,
        control: &dyn KernelEvaluationControl,
        construct: impl FnOnce(
            Arc<dyn AggregateStateAllocator>,
            Layout,
        ) -> Result<StateBackingBlock, KernelFailure>,
    ) -> Result<usize, KernelFailure> {
        let index = self.states.len();
        self.states
            .try_reserve(1)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        let mut new_block = None;
        let pointer = if self.stride == 0 {
            // A zero-sized state needs no backing, only its alignment.
            NonNull::new(self.state_layout.align() as *mut u8)
                .ok_or_else(|| invalid("aggregate state alignment is zero"))?
        } else {
            let within = index % self.states_per_block;
            if within == 0 {
                self.blocks
                    .try_reserve(1)
                    .map_err(|_| KernelFailure::ResourceExhausted)?;
                new_block = Some(construct(Arc::clone(&self.allocator), self.block_layout)?);
            }
            let block = new_block
                .as_ref()
                .and_then(|block| block.pointer)
                .or_else(|| self.blocks.last().copied())
                .ok_or_else(|| invalid("aggregate state block is absent"))?;
            // SAFETY: `within * stride` lies inside the block, which holds
            // `states_per_block` strides.
            unsafe { block.add(within * self.stride) }
        };
        // SAFETY: the column keeps this stable, exclusive region alive until
        // its slot is destroyed, before returning the backing to the host.
        let slot = unsafe {
            initialize_owned_slot(
                &self.handle,
                pointer,
                self.stride,
                self.column.clone(),
                control,
            )
        }?;
        if let Some(mut block) = new_block.take() {
            self.blocks
                .push(block.pointer.take().expect("unpublished aggregate block"));
        }
        self.states.push(slot);
        Ok(index)
    }

    /// Ask this installed state column, rather than a pure FE declaration.
    pub fn argument_encoding(
        &self,
        ordinal: usize,
    ) -> Result<crate::AggregateArgumentEncoding<'_>, KernelFailure> {
        self.handle.argument_encoding(ordinal)
    }

    /// One update frame over these states; `mapping[i]` is the group of the
    /// input's selected row `i`.
    pub fn prepare_update_batch<'frame>(
        &'frame mut self,
        mapping: &'frame [usize],
        input: SelectedAggregateUpdateInput<'frame, 'frame>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<AggregateBatchInvocation<'frame>, KernelFailure> {
        self.handle
            .prepare_update_batch(&mut self.states, mapping, input, control)
    }

    /// One merge frame over these states.
    pub fn prepare_merge_batch<'frame>(
        &'frame mut self,
        mapping: &'frame [usize],
        input: SelectedAggregateMergeInput<'frame, 'frame>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<AggregateBatchInvocation<'frame>, KernelFailure> {
        self.handle
            .prepare_merge_batch(&mut self.states, mapping, input, control)
    }

    /// Emit the states at `indices`, in that order.
    pub fn emit(
        &self,
        indices: &[usize],
        row_capacity: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure> {
        self.handle
            .emit(&self.states, indices, row_capacity, control)
    }
    /// One update frame over these states; `mapping[i]` is the group of the
    /// input's selected row `i`.
    pub fn prepare_update_batch_evaluation<'frame>(
        &'frame mut self,
        mapping: &'frame [usize],
        input: SelectedAggregateUpdateInput<'frame, 'frame>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<crate::AggregateEvaluationBatchInvocation<'frame>, crate::EvaluationFailure> {
        self.handle.prepare_update_batch_evaluation(
            &mut self.states,
            mapping,
            input,
            Some(Arc::clone(&self.allocator)),
            control,
        )
    }

    /// One merge frame over these states.
    pub fn prepare_merge_batch_evaluation<'frame>(
        &'frame mut self,
        mapping: &'frame [usize],
        input: SelectedAggregateMergeInput<'frame, 'frame>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<crate::AggregateEvaluationBatchInvocation<'frame>, crate::EvaluationFailure> {
        self.handle.prepare_merge_batch_evaluation(
            &mut self.states,
            mapping,
            input,
            Some(Arc::clone(&self.allocator)),
            control,
        )
    }

    /// Emit the states at `indices`, in that order.
    pub fn emit_evaluation(
        &self,
        indices: &[usize],
        row_capacity: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, crate::EvaluationFailure> {
        self.handle.emit_evaluation_with_allocator(
            &self.states,
            indices,
            row_capacity,
            Some(&self.allocator),
            control,
        )
    }
}

/// Exact host backing, kept alive until all slots borrowing it are destroyed.
/// A constructor failure leaves it unpublished and returns it through Drop.
pub(crate) struct StateBackingBlock {
    pointer: Option<NonNull<u8>>,
    layout: Layout,
    allocator: Arc<dyn AggregateStateAllocator>,
}
impl StateBackingBlock {
    pub(crate) fn try_new(
        allocator: Arc<dyn AggregateStateAllocator>,
        layout: Layout,
    ) -> Result<Self, KernelFailure> {
        Self::try_new_with(allocator, layout, |host, layout| host.allocate(layout))
    }

    fn try_new_with(
        allocator: Arc<dyn AggregateStateAllocator>,
        layout: Layout,
        allocate: impl FnOnce(
            &Arc<dyn AggregateStateAllocator>,
            Layout,
        ) -> Result<NonNull<u8>, KernelFailure>,
    ) -> Result<Self, KernelFailure> {
        let pointer = if layout.size() == 0 {
            None
        } else {
            Some(allocate(&allocator, layout)?)
        };
        Ok(Self {
            pointer,
            layout,
            allocator,
        })
    }

    pub(crate) fn pointer(&self) -> NonNull<u8> {
        self.pointer.unwrap_or_else(|| {
            NonNull::new(self.layout.align() as *mut u8).expect("nonzero aggregate state alignment")
        })
    }

    pub(crate) fn bytes(&self) -> usize {
        self.layout.size()
    }
}

/// Initialize the original typed slot over stable storage owned by its caller.
///
/// # Safety
/// `pointer` names an exclusive, aligned region of `bytes` writable bytes.
/// Its owner must keep the region stable until the returned slot is destroyed,
/// and must not expose the private storage lifetime or create another slot in
/// the same region. A zero-byte region uses the original aligned ZST sentinel.
pub(crate) unsafe fn initialize_owned_slot(
    handle: &PreparedAggregateHandle,
    pointer: NonNull<u8>,
    bytes: usize,
    allocator: Arc<dyn AggregateStateAllocator>,
    control: &dyn KernelEvaluationControl,
) -> Result<AggregateStateSlot<'static>, KernelFailure> {
    // SAFETY: the caller's owning facade discharges the stable/exclusive
    // storage lifetime; the slot never escapes that facade's borrows.
    let storage = unsafe {
        std::slice::from_raw_parts_mut(pointer.as_ptr().cast::<MaybeUninit<u8>>(), bytes)
    };
    handle.initialize_in_with_allocator(storage, Some(allocator), control)
}

impl Drop for StateBackingBlock {
    fn drop(&mut self) {
        // SAFETY: the owning facade destroys every initialized slot before
        // dropping its backing; failed initialization never published a slot.
        if let Some(pointer) = self.pointer {
            unsafe { self.allocator.release(pointer, self.layout) };
        }
    }
}

impl Drop for AggregateStateColumn {
    fn drop(&mut self) {
        // Every typed state is destroyed before its backing goes back.
        self.states.clear();
        for block in self.blocks.drain(..) {
            // SAFETY: each block came from this allocator with this layout,
            // and no state inside it is alive any more.
            unsafe { self.allocator.release(block, self.block_layout) };
        }
    }
}

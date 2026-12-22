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

//! Exact aggregate layouts and optional dictionary retention use independent
//! growth operations on the same instance context.
#[cfg(any(test, novarocks_dev_controls))]
use crate::runtime::layout_probe::LayoutProbe;
use crate::runtime::query_memory::OperatorMemoryContext;
use crate::runtime::task::ExecutionFailure;
use crate::runtime::task::execution_failure::MemoryAccountingFailure;
use allocator_api2::alloc::Allocator;
use novarocks_expression::ScalarRetentionAllocator;
use novarocks_functions::{AggregateStateAllocator, KernelDiagnostic, KernelFailure};
use novarocks_memory::attribution::{ATTRIBUTION_THRESHOLD_BYTES, ATTRIBUTION_TOKEN_BYTES};
use novarocks_memory::{CapacityError, MemoryTrackingContext};
use std::{alloc::Layout, ptr::NonNull, sync::Arc};

pub(crate) struct TrackedStateAllocator<C = ()> {
    #[cfg(any(test, novarocks_dev_controls))]
    probe: Option<Arc<LayoutProbe>>,
    blocks: Option<InstanceBlocks>,
    _creation: C,
}

impl TrackedStateAllocator {
    #[cfg(test)]
    pub(crate) fn new(probe: Arc<LayoutProbe>) -> Self {
        Self {
            probe: Some(probe),
            blocks: None,
            _creation: (),
        }
    }

    pub(crate) fn for_aggregate(memory: &OperatorMemoryContext) -> Result<Self, KernelFailure> {
        let context = memory.context().map_err(coverage_failure)?;
        Ok(Self::for_context(context.clone()))
    }

    pub(crate) fn for_context(context: MemoryTrackingContext) -> Self {
        Self {
            #[cfg(any(test, novarocks_dev_controls))]
            probe: None,
            blocks: Some(InstanceBlocks {
                context,
                #[cfg(test)]
                refuse_next_layout: Default::default(),
            }),
            _creation: (),
        }
    }

    pub(crate) fn instance_context(&self) -> Option<&MemoryTrackingContext> {
        self.blocks.as_ref().map(|blocks| &blocks.context)
    }

    /// Explicit containers account small blocks as well. Ordinary hosts rely
    /// on the process allocator and do not charge below its tagging threshold.
    pub(crate) fn growth_bytes(&self, layout: Layout) -> Result<u64, KernelFailure> {
        if self.blocks.is_none() && layout.size() < ATTRIBUTION_THRESHOLD_BYTES {
            return Ok(0);
        }
        layout_bytes(layout).map_err(layout_refusal)
    }

    pub(crate) fn allocate_posted(
        &self,
        layout: Layout,
        balance: &mut novarocks_memory::MemoryGrowth,
    ) -> Result<NonNull<u8>, KernelFailure> {
        match &self.blocks {
            Some(blocks) => allocate_block(
                &blocks.context,
                balance,
                layout,
                #[cfg(test)]
                &blocks.refuse_next_layout,
            ),
            None => balance
                .run(|| self.allocate(layout))
                .map_err(coverage_failure)?,
        }
    }

    /// The original instance posts exactly once before yielding. Ungoverned
    /// test hosts continue through their ordinary allocator.
    pub(crate) fn prepare_state_block(
        self: &Arc<Self>,
        layout: Layout,
    ) -> Result<Option<StateBlockGrowth>, KernelFailure> {
        self.blocks
            .as_ref()
            .map(|blocks| {
                Ok(StateBlockGrowth {
                    allocator: self.clone(),
                    layout,
                    balance: blocks.post(layout)?,
                })
            })
            .transpose()
    }

    #[cfg(test)]
    pub(crate) fn refuse_next_layout(&self) {
        self.blocks
            .as_ref()
            .unwrap()
            .refuse_next_layout
            .store(true, std::sync::atomic::Ordering::Release);
    }
}

/// Ordinary SQL/JSON backing is attributed by the process allocator. The
/// opaque reservation protocol remains available without a second charge.
pub(crate) fn json_path_allocation_host() -> Arc<dyn AggregateStateAllocator> {
    static HOST: std::sync::LazyLock<Arc<dyn AggregateStateAllocator>> =
        std::sync::LazyLock::new(|| {
            Arc::new(TrackedStateAllocator {
                #[cfg(any(test, novarocks_dev_controls))]
                probe: None,
                blocks: None,
                _creation: (),
            })
        });
    Arc::clone(&HOST)
}

/// Ordinary state is attributed by the active Task at actual allocation.
pub(crate) fn ordinary_host() -> Arc<TrackedStateAllocator> {
    Arc::new(TrackedStateAllocator {
        #[cfg(any(test, novarocks_dev_controls))]
        probe: None,
        blocks: None,
        _creation: (),
    })
}
#[cfg(test)]
pub(crate) fn expression_allocation_host(probe: Arc<LayoutProbe>) -> Arc<TrackedStateAllocator> {
    Arc::new(TrackedStateAllocator::new(probe))
}
/// The caller admits this exact Arc<TrackedStateAllocator<C>> before entry.
/// Its private inline keeper survives all real host aliases, including those
/// held by source custody. The host Arc is not exposed through a Weak port.
pub(crate) fn expression_allocation_host_with_creation<C: Send + Sync + 'static>(
    #[cfg(any(test, novarocks_dev_controls))] probe: Option<Arc<LayoutProbe>>,
    creation: C,
) -> Arc<TrackedStateAllocator<C>> {
    Arc::new(TrackedStateAllocator {
        #[cfg(any(test, novarocks_dev_controls))]
        probe,
        blocks: None,
        _creation: creation,
    })
}

fn coverage_failure(cause: novarocks_memory::lane::CoverageError) -> KernelFailure {
    KernelFailure::from_domain(novarocks_memory_failure::CoverageFailure(cause))
}

struct InstanceBlocks {
    context: MemoryTrackingContext,
    #[cfg(test)]
    refuse_next_layout: std::sync::atomic::AtomicBool,
}

pub(crate) struct StateBlockGrowth {
    allocator: Arc<TrackedStateAllocator>,
    layout: Layout,
    pub(crate) balance: novarocks_memory::MemoryGrowth,
}

impl StateBlockGrowth {
    pub(crate) fn initialize(
        mut self,
        column: &mut novarocks_functions::AggregateStateColumn,
        control: &dyn novarocks_functions::KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let blocks = self
            .allocator
            .blocks
            .as_ref()
            .expect("posted instance growth");
        let host: Arc<dyn AggregateStateAllocator> = self.allocator.clone();
        // SAFETY: check both original host and exact layout before using
        // its normal block constructor. The column owns the returned block.
        unsafe {
            column.push_with_block(control, |allocator, layout| {
                if !Arc::ptr_eq(&host, allocator) || layout != self.layout {
                    return Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
                        "aggregate state growth changed allocator or layout",
                    )));
                }
                allocate_block(
                    &blocks.context,
                    &mut self.balance,
                    layout,
                    #[cfg(test)]
                    &blocks.refuse_next_layout,
                )
            })?;
        }
        Ok(())
    }
}

impl InstanceBlocks {
    fn post(&self, layout: Layout) -> Result<novarocks_memory::MemoryGrowth, KernelFailure> {
        let mut growth = self.context.growth();
        growth
            .set_bytes(layout_bytes(layout).map_err(layout_refusal)?)
            .map_err(|cause| ExecutionFailure::growth_kernel_refusal(&self.context, cause))?;
        Ok(growth)
    }

    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        let mut growth = self.post(layout)?;
        allocate_block(
            &self.context,
            &mut growth,
            layout,
            #[cfg(test)]
            &self.refuse_next_layout,
        )
    }
}

/// The balance lives through this call only. On success, the explicit owner
/// supplies the small-block facts and the global allocator tags larger blocks.
fn allocate_block(
    context: &MemoryTrackingContext,
    growth: &mut novarocks_memory::MemoryGrowth,
    layout: Layout,
    #[cfg(test)] refuse_next_layout: &std::sync::atomic::AtomicBool,
) -> Result<NonNull<u8>, KernelFailure> {
    let origin = context.explicit_owner();
    growth
        .run(|| {
            origin.allocate_with(layout, || {
                #[cfg(test)]
                if refuse_next_layout.swap(false, std::sync::atomic::Ordering::AcqRel) {
                    return Err(allocator_api2::alloc::AllocError);
                }
                allocator_api2::alloc::Global.allocate(layout)
            })
        })
        .map_err(coverage_failure)?
        .map(NonNull::cast)
        .map_err(|source| underlying_refusal(layout, source))
}

unsafe fn release_block(context: &MemoryTrackingContext, block: NonNull<u8>, layout: Layout) {
    // SAFETY: callers return one owned block with its original layout.
    unsafe {
        context.explicit_owner().deallocate_with(layout, || {
            allocator_api2::alloc::Global.deallocate(block, layout)
        });
    }
}

/// Obtaining the capability does not allocate a source record. A retained
/// Arrow alias keeps this allocator and its original instance alive.
pub(crate) struct RetainedScalarAllocator {
    owner: Arc<OperatorMemoryContext>,
    #[cfg(test)]
    refuse_next_layout: std::sync::atomic::AtomicBool,
}

impl RetainedScalarAllocator {
    pub(crate) fn new(owner: Arc<OperatorMemoryContext>) -> Self {
        Self {
            owner,
            #[cfg(test)]
            refuse_next_layout: Default::default(),
        }
    }
}

impl std::panic::RefUnwindSafe for RetainedScalarAllocator {}

unsafe impl ScalarRetentionAllocator for RetainedScalarAllocator {
    fn try_allocate(&self, layout: Layout) -> Result<Option<NonNull<u8>>, KernelFailure> {
        if layout.size() == 0 {
            return Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
                "scalar retention backing has no size",
            )));
        }
        let bytes = layout_bytes(layout).map_err(layout_refusal)?;
        let context = self.owner.context().map_err(coverage_failure)?;
        #[cfg(test)]
        on_retention_request(context, layout);
        let mut growth = context.growth();
        if !growth
            .try_set_bytes(bytes)
            .map_err(|cause| ExecutionFailure::growth_kernel_refusal(context, cause))?
        {
            return Ok(None);
        }
        allocate_block(
            context,
            &mut growth,
            layout,
            #[cfg(test)]
            &self.refuse_next_layout,
        )
        .map(Some)
    }

    unsafe fn release(&self, block: NonNull<u8>, layout: Layout) {
        let context = self
            .owner
            .context()
            .expect("retained backing pins its allocator");
        // SAFETY: the caller returns the same live original allocation once.
        unsafe { release_block(context, block, layout) };
    }
}

#[cfg(test)]
type RetentionObserver = Box<dyn FnMut(&MemoryTrackingContext, Layout)>;
#[cfg(test)]
thread_local! {
    static RETENTION_OBSERVER: std::cell::RefCell<Option<RetentionObserver>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn on_retention_request(context: &MemoryTrackingContext, layout: Layout) {
    RETENTION_OBSERVER.with_borrow_mut(|observer| {
        if let Some(observer) = observer {
            observer(context, layout);
        }
    });
}

#[cfg(test)]
pub(crate) fn observe_retention_requests<T>(
    observer: RetentionObserver,
    run: impl FnOnce() -> T,
) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            RETENTION_OBSERVER.take();
        }
    }
    assert!(RETENTION_OBSERVER.replace(Some(observer)).is_none());
    let _reset = Reset;
    run()
}

#[derive(Debug)]
struct LayoutRefusal(CapacityError);

impl std::fmt::Display for LayoutRefusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}
impl std::error::Error for LayoutRefusal {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}
impl novarocks_failure_types::FailureProjection for LayoutRefusal {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_memory_failure::CapacityFailureProjection::new(&self.0).failure_fact()
    }
}
impl novarocks_failure_types::OuterFailureProjection for LayoutRefusal {}

fn layout_refusal(cause: CapacityError) -> KernelFailure {
    KernelFailure::from_domain(LayoutRefusal(cause))
}

fn underlying_refusal(layout: Layout, cause: allocator_api2::alloc::AllocError) -> KernelFailure {
    use novarocks_functions::allocation_failure::{AllocationRefusal, AllocatorRequestRefusal};
    KernelFailure::from_domain(AllocationRefusal::new(
        "allocate runtime state backing",
        AllocatorRequestRefusal::new(layout, cause),
    ))
}

fn layout_bytes(layout: Layout) -> Result<u64, CapacityError> {
    let footer = if layout.size() >= ATTRIBUTION_THRESHOLD_BYTES {
        ATTRIBUTION_TOKEN_BYTES
    } else {
        0
    };
    layout
        .size()
        .checked_add(footer)
        .and_then(|bytes| u64::try_from(bytes).ok())
        .ok_or(CapacityError::Invalid {
            detail: "state backing request exceeds accounting width",
        })
}

impl<C: Send + Sync> novarocks_functions::opaque_memory::OpaqueAllocationHost
    for TrackedStateAllocator<C>
{
    fn reserve_opaque(&self, bytes: usize) -> Result<(), KernelFailure> {
        if bytes == 0 {
            return Ok(());
        }
        let _bytes = checked_counter_bytes(bytes)?;
        #[cfg(any(test, novarocks_dev_controls))]
        if let Some(probe) = &self.probe
            && let Err(source) = probe.request_facts(_bytes)
        {
            probe.release(_bytes);
            use novarocks_failure_types::FailureProjection;
            return Err(KernelFailure::Capacity(
                novarocks_functions::KernelCapacityRefusal::new(
                    source.failure_fact().reason(),
                    source.requested,
                    source.limit,
                    source.committed,
                ),
            ));
        }
        Ok(())
    }
    fn release_opaque(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        #[cfg(any(test, novarocks_dev_controls))]
        if let Some(probe) = &self.probe {
            // Successful reservation was represented exactly as i64.
            probe.release(i64::try_from(bytes).expect("successful opaque reservation size"));
        }
    }
}
impl<C: Send + Sync> AggregateStateAllocator for TrackedStateAllocator<C> {
    fn opaque_allocation_host(
        &self,
    ) -> Option<&dyn novarocks_functions::opaque_memory::OpaqueAllocationHost> {
        Some(self)
    }

    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        if layout.size() == 0 {
            return Err(KernelFailure::Internal(KernelDiagnostic::new(
                "aggregate state block has no size",
            )));
        }
        if let Some(blocks) = &self.blocks {
            return blocks.allocate(layout);
        }
        let _bytes = checked_counter_bytes(layout.size())?;
        #[cfg(any(test, novarocks_dev_controls))]
        if let Some(probe) = &self.probe
            && let Err(source) = probe.request_facts(_bytes)
        {
            probe.release(_bytes);
            use novarocks_failure_types::FailureProjection;
            return Err(KernelFailure::Capacity(
                novarocks_functions::KernelCapacityRefusal::new(
                    source.failure_fact().reason(),
                    source.requested,
                    source.limit,
                    source.committed,
                ),
            ));
        }
        match allocator_api2::alloc::Global.allocate(layout) {
            Ok(block) => Ok(block.cast()),
            Err(source) => {
                #[cfg(any(test, novarocks_dev_controls))]
                if let Some(probe) = &self.probe {
                    probe.release(_bytes);
                }
                Err(underlying_refusal(layout, source))
            }
        }
    }

    unsafe fn release(&self, block: NonNull<u8>, layout: Layout) {
        if let Some(blocks) = &self.blocks {
            // SAFETY: the column returns the original block to this host.
            unsafe { release_block(&blocks.context, block, layout) };
            return;
        }
        // SAFETY: the column returns a block this allocator produced with
        // exactly this layout, after destroying every state inside it.
        unsafe { allocator_api2::alloc::Global.deallocate(block, layout) };
        #[cfg(any(test, novarocks_dev_controls))]
        if let Some(probe) = &self.probe {
            probe.release(
                i64::try_from(layout.size()).expect("successful state backing reservation size"),
            );
        }
    }
}

#[derive(Debug)]
struct CounterWidthFailure {
    requested: usize,
    source: std::num::TryFromIntError,
}
impl std::fmt::Display for CounterWidthFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "state backing request {} exceeds the signed counter range: {}",
            self.requested, self.source
        )
    }
}
impl std::error::Error for CounterWidthFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}
impl novarocks_failure_types::FailureProjection for CounterWidthFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureProjection::failure_fact(
            &MemoryAccountingFailure::BytesOutOfRange {
                requested: self.requested,
            },
        )
    }
}
impl novarocks_failure_types::OuterFailureProjection for CounterWidthFailure {}
fn checked_counter_bytes(requested: usize) -> Result<i64, KernelFailure> {
    i64::try_from(requested)
        .map_err(|source| KernelFailure::from_domain(CounterWidthFailure { requested, source }))
}
#[cfg(test)]
mod tests;

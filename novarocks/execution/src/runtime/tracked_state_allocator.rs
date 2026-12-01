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

//! One runtime-owned adapter for real state blocks and opaque state backing.
//! Each operator installs its own tracker capability; sharing code does not
//! share an instance, quota, control policy or allocator journal.
use crate::runtime::mem_tracker::{MemTracker, MemoryAccountingFailure};
use crate::runtime::query_memory::QueryMemoryBinding;
use allocator_api2::alloc::Allocator;
use novarocks_functions::{AggregateStateAllocator, KernelDiagnostic, KernelFailure};
use novarocks_memory::attribution::{
    ATTRIBUTION_THRESHOLD_BYTES, ATTRIBUTION_TOKEN_BYTES, binding::flush_current,
    explicit::ExplicitOwner, scope::AmbientStepObservation,
};
use novarocks_memory::{CapacityError, FundingDomain, FundingScope};
use std::{
    alloc::Layout,
    ptr::NonNull,
    sync::{Arc, Mutex},
};

/// State backing charged to the operator's memory tracker. A block is charged
/// before it is allocated and released after it is returned, so the tracker
/// never undercounts live backing.
pub(crate) struct TrackedStateAllocator<C = ()> {
    tracker: Option<Arc<MemTracker>>,
    // Release the external handle before its funding lane stops producing.
    opaque_work: Option<Mutex<novarocks_memory::ExternalBound>>,
    funded: Option<FundedStateAllocator>,
    _creation: C,
}

impl TrackedStateAllocator {
    pub(crate) fn new(tracker: Arc<MemTracker>) -> Self {
        Self {
            tracker: Some(tracker),
            funded: None,
            opaque_work: None,
            _creation: (),
        }
    }

    pub(crate) fn for_aggregate(
        tracker: Arc<MemTracker>,
        binding: Option<&QueryMemoryBinding>,
    ) -> Result<Self, KernelFailure> {
        let mut host = Self::new(tracker);
        if let Some(work) = binding.and_then(QueryMemoryBinding::delivery_account) {
            let domain = work.create_domain(0).map_err(funded_refusal)?;
            host.funded = Some(FundedStateAllocator {
                origin: domain.lane().explicit_owner(),
                domain,
                turn: Mutex::new(()),
                #[cfg(test)]
                refuse_next_layout: std::sync::atomic::AtomicBool::new(false),
            });
        }
        Ok(host)
    }

    pub(crate) fn tracker(&self) -> Option<&Arc<MemTracker>> {
        self.tracker.as_ref()
    }

    #[cfg(test)]
    pub(crate) fn refuse_next_funded_layout(&self) {
        self.funded
            .as_ref()
            .unwrap()
            .refuse_next_layout
            .store(true, std::sync::atomic::Ordering::Release);
    }
    /// Read only the original host's immutable tracker ancestry. The caller
    /// must establish the actual instance-host loan before consuming facts.
    pub(crate) fn limit_failure_request_facts(
        &self,
    ) -> Result<
        crate::runtime::mem_tracker::TrackerLimitFailureRequestFacts,
        novarocks_type_contract::ControlResourceError,
    > {
        self.tracker
            .as_ref()
            .expect("legacy limit facts require their original tracker")
            .limit_failure_request_facts()
    }
}

pub(crate) fn json_path_allocation_host(
    tracker: Arc<MemTracker>,
    binding: Option<&QueryMemoryBinding>,
) -> Result<Arc<dyn AggregateStateAllocator>, KernelFailure> {
    opaque_state_allocation_host(tracker, binding, ())
}

fn opaque_state_allocation_host<C: Send + Sync + 'static>(
    tracker: Arc<MemTracker>,
    binding: Option<&QueryMemoryBinding>,
    creation: C,
) -> Result<Arc<dyn AggregateStateAllocator>, KernelFailure> {
    let TrackedStateAllocator {
        tracker, funded, ..
    } = TrackedStateAllocator::for_aggregate(tracker, binding)?;
    let opaque_work = funded
        .as_ref()
        .map(|host| host.domain.external_bound(0).map(Mutex::new))
        .transpose()
        .map_err(funded_refusal)?;
    Ok(Arc::new(TrackedStateAllocator {
        tracker,
        opaque_work,
        funded,
        _creation: creation,
    }))
}

/// Fund explicitly retained continuation state on the already governed Work.
pub(crate) fn continuation_work_allocation_host(
    tracker: Arc<MemTracker>,
    binding: &QueryMemoryBinding,
) -> Result<Arc<dyn AggregateStateAllocator>, KernelFailure> {
    if binding.delivery_account().is_none() {
        return Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
            "expression state requires an original Work budget",
        )));
    }
    // A result alias may keep this host after the driver and its cache exit.
    // Release the bound and stop the lane before relinquishing its authority.
    opaque_state_allocation_host(tracker, Some(binding), Arc::clone(binding.authority()))
}

/// Actual expression and aggregate backing share the same tracker adapter.
pub(crate) fn expression_allocation_host(tracker: Arc<MemTracker>) -> Arc<TrackedStateAllocator> {
    Arc::new(TrackedStateAllocator::new(tracker))
}

/// The caller admits this exact Arc<TrackedStateAllocator<C>> before entry.
/// Its private inline keeper survives all real host aliases, including those
/// held by source custody. The host Arc is not exposed through a Weak port.
pub(crate) fn expression_allocation_host_with_creation<C: Send + Sync + 'static>(
    tracker: Option<Arc<MemTracker>>,
    creation: C,
) -> Arc<TrackedStateAllocator<C>> {
    Arc::new(TrackedStateAllocator {
        tracker,
        funded: None,
        opaque_work: None,
        _creation: creation,
    })
}

/// One original host owns one funding lane across its real container blocks.
/// The writer holds prospective rights across allocator entry. Exact facts
/// from the explicit source replace that prospective funding on success.
struct FundedStateAllocator {
    origin: ExplicitOwner,
    domain: FundingDomain,
    turn: Mutex<()>,
    #[cfg(test)]
    refuse_next_layout: std::sync::atomic::AtomicBool,
}

struct EndAllocationTurn<'a> {
    domain: &'a FundingDomain,
    scope: Option<FundingScope>,
}

impl Drop for EndAllocationTurn<'_> {
    fn drop(&mut self) {
        self.scope.take().expect("one aggregate writer").finish();
        self.domain.trim_idle_to(0);
    }
}

#[derive(Debug)]
struct FundedRefusal(CapacityError);

impl std::fmt::Display for FundedRefusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}
impl std::error::Error for FundedRefusal {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}
impl novarocks_failure_contract::FailureProjection for FundedRefusal {
    fn failure_fact(&self) -> novarocks_failure_contract::FailureFact {
        if matches!(self.0, CapacityError::QueryLimit(_)) {
            let cause = novarocks_memory::WorkPublicationError::Capacity(self.0.clone());
            return novarocks_memory_failure::WorkPublicationFailureProjection::new(&cause)
                .failure_fact();
        }
        novarocks_memory_failure::CapacityFailureProjection::new(&self.0).failure_fact()
    }
}
impl novarocks_failure_contract::OuterFailureProjection for FundedRefusal {}

fn funded_refusal(cause: CapacityError) -> KernelFailure {
    KernelFailure::from_domain(FundedRefusal(cause))
}

fn underlying_refusal(layout: Layout, cause: allocator_api2::alloc::AllocError) -> KernelFailure {
    use novarocks_functions::allocation_failure::{AllocationRefusal, AllocatorRequestRefusal};
    KernelFailure::from_domain(AllocationRefusal::new(
        "allocate runtime state backing",
        AllocatorRequestRefusal::new(layout, cause),
    ))
}

impl FundedStateAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        self.try_allocate(layout)
            .map_err(funded_refusal)?
            .map(NonNull::cast)
            .map_err(|cause| underlying_refusal(layout, cause))
    }

    fn try_allocate(
        &self,
        layout: Layout,
    ) -> Result<Result<NonNull<[u8]>, allocator_api2::alloc::AllocError>, CapacityError> {
        let _turn = self
            .turn
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        // An active writer prevents maintenance from reclaiming the exact
        // prospective backing between refill and the allocator callback.
        let _writer = EndAllocationTurn {
            domain: &self.domain,
            scope: Some(self.domain.activate(0, 0)?),
        };
        let footer = if layout.size() >= ATTRIBUTION_THRESHOLD_BYTES {
            ATTRIBUTION_TOKEN_BYTES
        } else {
            0
        };
        self.domain.refill((layout.size() + footer) as u64)?;
        self.domain
            .lane()
            .try_run_funded(&mut AmbientStepObservation::default(), || {
                self.origin.allocate_with(layout, || {
                    #[cfg(test)]
                    if self
                        .refuse_next_layout
                        .swap(false, std::sync::atomic::Ordering::AcqRel)
                    {
                        return Err(allocator_api2::alloc::AllocError);
                    }
                    allocator_api2::alloc::Global.allocate(layout)
                })
            })
    }

    unsafe fn release(&self, pointer: NonNull<u8>, layout: Layout) {
        let _turn = self
            .turn
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        // SAFETY: the caller returns this exact host's original block.
        unsafe {
            self.origin.deallocate_with(layout, || {
                allocator_api2::alloc::Global.deallocate(pointer, layout);
            });
        }
        flush_current();
        self.domain.trim_idle_to(0);
    }
}

impl Drop for FundedStateAllocator {
    fn drop(&mut self) {
        self.domain
            .stop_producing()
            .expect("last state owner has no allocation turn or external bound");
    }
}

impl<C: Send + Sync> novarocks_functions::opaque_memory::OpaqueAllocationHost
    for TrackedStateAllocator<C>
{
    fn reserve_opaque(&self, bytes: usize) -> Result<(), KernelFailure> {
        if bytes == 0 {
            return Ok(());
        }
        if let (Some(funded), Some(opaque)) = (&self.funded, &self.opaque_work) {
            let _turn = funded
                .turn
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let mut backing = opaque.lock().unwrap_or_else(|poison| poison.into_inner());
            return backing
                .grow_by(u64::try_from(bytes).map_err(|_| KernelFailure::ResourceExhausted)?)
                .map_err(funded_refusal);
        }
        let bytes = checked_counter_bytes(bytes)?;
        if let Some(tracker) = &self.tracker
            && let Err(source) = tracker.consume_and_check_limit_nominal(bytes)
        {
            tracker.release(bytes);
            use novarocks_failure_contract::FailureProjection;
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
        if let (Some(funded), Some(opaque)) = (&self.funded, &self.opaque_work) {
            let _turn = funded
                .turn
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let mut backing = opaque.lock().unwrap_or_else(|poison| poison.into_inner());
            let bytes = u64::try_from(bytes).expect("successful opaque reservation size");
            let remaining = backing
                .remaining_bytes()
                .checked_sub(bytes)
                .expect("exact opaque Work refund");
            backing.shrink_to(remaining);
            funded.domain.trim_idle_to(0);
            return;
        }
        if let Some(tracker) = &self.tracker {
            // Successful reservation was represented exactly as i64.
            tracker.release(i64::try_from(bytes).expect("successful opaque reservation size"));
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
        if let Some(funded) = &self.funded {
            return funded.allocate(layout);
        }
        let bytes = checked_counter_bytes(layout.size())?;
        if let Some(tracker) = &self.tracker
            && let Err(source) = tracker.consume_and_check_limit_nominal(bytes)
        {
            tracker.release(bytes);
            use novarocks_failure_contract::FailureProjection;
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
                if let Some(tracker) = &self.tracker {
                    tracker.release(bytes);
                }
                Err(underlying_refusal(layout, source))
            }
        }
    }

    unsafe fn release(&self, block: NonNull<u8>, layout: Layout) {
        if let Some(funded) = &self.funded {
            // SAFETY: the column returns the original block to this host.
            unsafe { funded.release(block, layout) };
            return;
        }
        // SAFETY: the column returns a block this allocator produced with
        // exactly this layout, after destroying every state inside it.
        unsafe { allocator_api2::alloc::Global.deallocate(block, layout) };
        if let Some(tracker) = &self.tracker {
            tracker.release(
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
            "state backing request {} exceeds the tracker counter range: {}",
            self.requested, self.source
        )
    }
}
impl std::error::Error for CounterWidthFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}
impl novarocks_failure_contract::FailureProjection for CounterWidthFailure {
    fn failure_fact(&self) -> novarocks_failure_contract::FailureFact {
        novarocks_failure_contract::FailureProjection::failure_fact(
            &MemoryAccountingFailure::BytesOutOfRange {
                requested: self.requested,
            },
        )
    }
}
impl novarocks_failure_contract::OuterFailureProjection for CounterWidthFailure {}
fn checked_counter_bytes(requested: usize) -> Result<i64, KernelFailure> {
    i64::try_from(requested)
        .map_err(|source| KernelFailure::from_domain(CounterWidthFailure { requested, source }))
}
#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_failure_contract::{FailureClass, FailureProjection, domain};
    use novarocks_functions::opaque_memory::OpaqueAllocationHost;
    #[test]
    fn opaque_request_width_refuses_before_any_charge_and_preserves_conversion_source() {
        let tracker = MemTracker::new_root("runtime state request width");
        let host = TrackedStateAllocator::new(tracker.clone());
        let error = host.reserve_opaque(usize::MAX).unwrap_err();
        let fact = error.failure_fact();
        assert_eq!(fact.class(), FailureClass::Resource);
        assert_eq!(fact.reason().domain(), domain::MEMORY.get());
        assert_eq!(fact.reason().code(), 9);
        assert_eq!(fact.resource().unwrap().requested, Some(usize::MAX as u64));
        assert!(fact.representation().is_none());
        let mut source: &dyn std::error::Error = &error;
        while !source.is::<std::num::TryFromIntError>() {
            source = source.source().expect("actual signed-counter conversion");
        }
        assert_eq!(tracker.current(), 0);
        assert_eq!(tracker.allocated(), 0);
        assert_eq!(tracker.deallocated(), 0);
    }
}

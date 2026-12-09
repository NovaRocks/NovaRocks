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
use crate::runtime::task::ExecutionFailure;
use allocator_api2::alloc::Allocator;
use novarocks_expression::ScalarRetentionAllocator;
use novarocks_functions::{AggregateStateAllocator, KernelDiagnostic, KernelFailure};
use novarocks_memory::attribution::{
    ATTRIBUTION_THRESHOLD_BYTES, ATTRIBUTION_TOKEN_BYTES, binding::flush_current,
    explicit::ExplicitOwner, scope::AmbientStepObservation,
};
use novarocks_memory::{
    Account, CapacityError, FundingAdmissionError, FundingDomain, FundingScope, MemoryScope,
    PooledFundingDomain, PooledFundingError,
};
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
    funded: Option<StateFunding>,
    _creation: C,
}

impl TrackedStateAllocator {
    pub(crate) fn new(tracker: Arc<MemTracker>) -> Self {
        Self {
            tracker: Some(tracker),
            funded: None,
            _creation: (),
        }
    }

    pub(crate) fn for_aggregate(
        tracker: Arc<MemTracker>,
        binding: Option<&QueryMemoryBinding>,
    ) -> Result<Self, KernelFailure> {
        let mut host = Self::new(tracker);
        if let Some(binding) = binding {
            if let Some(scope) = binding.memory_scope() {
                let state = PooledStateAllocator::new(scope, 0)
                    .map_err(|cause| ExecutionFailure::pooled_kernel_refusal(scope, cause))?;
                host.funded = Some(StateFunding::Pool(state));
            } else if let Some(work) = binding.delivery_account() {
                let domain = work.create_domain(0).map_err(funded_refusal)?;
                host.funded = Some(StateFunding::Legacy(FundedStateAllocator::new(domain)));
            }
        }
        Ok(host)
    }

    #[cfg(test)]
    pub(crate) fn refuse_next_funded_layout(&self) {
        let StateFunding::Legacy(allocator) = self.funded.as_ref().unwrap() else {
            panic!("legacy adapter injection requires a legacy test binding");
        };
        allocator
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

/// Ordinary SQL/JSON backing is attributed by the process allocator. The
/// opaque reservation protocol remains available without a second charge.
pub(crate) fn json_path_allocation_host() -> Arc<dyn AggregateStateAllocator> {
    static HOST: std::sync::LazyLock<Arc<dyn AggregateStateAllocator>> =
        std::sync::LazyLock::new(|| {
            Arc::new(TrackedStateAllocator {
                tracker: None,
                funded: None,
                _creation: (),
            })
        });
    Arc::clone(&HOST)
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
        _creation: creation,
    })
}

enum StateFunding {
    Legacy(FundedStateAllocator),
    Pool(PooledStateAllocator),
}

impl StateFunding {
    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        match self {
            Self::Legacy(allocator) => allocator.allocate(layout),
            Self::Pool(allocator) => allocator.allocate(layout),
        }
    }

    unsafe fn release(&self, block: NonNull<u8>, layout: Layout) {
        // SAFETY: the caller returns this exact host's original block.
        unsafe {
            match self {
                Self::Legacy(allocator) => allocator.release(block, layout),
                Self::Pool(allocator) => allocator.release(block, layout),
            };
        }
    }
}

struct PooledStateAllocator {
    domain: PooledFundingDomain,
    turn: Mutex<()>,
}

struct TrimPooled<'a>(&'a PooledFundingDomain);

impl Drop for TrimPooled<'_> {
    fn drop(&mut self) {
        self.0.trim_idle();
    }
}

impl PooledStateAllocator {
    fn new(scope: &MemoryScope, initial: u64) -> Result<Self, PooledFundingError> {
        Ok(Self {
            domain: PooledFundingDomain::open(scope, "TrackedState", initial)?,
            turn: Mutex::new(()),
        })
    }

    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        let bytes = funded_layout_bytes(layout).map_err(funded_refusal)?;
        self.try_allocate(layout, bytes)
            .map_err(|cause| {
                ExecutionFailure::pooled_kernel_refusal(self.domain.memory_scope(), cause)
            })?
            .map(NonNull::cast)
            .map_err(|source| underlying_refusal(layout, source))
    }

    fn try_allocate(
        &self,
        layout: Layout,
        bytes: u64,
    ) -> Result<Result<NonNull<[u8]>, allocator_api2::alloc::AllocError>, PooledFundingError> {
        let _turn = self
            .turn
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let _trim = TrimPooled(&self.domain);
        let funding = self.domain.prepay(bytes)?;
        let origin = self.domain.explicit_owner();
        let result = funding.run(|| {
            origin.allocate_with(layout, || allocator_api2::alloc::Global.allocate(layout))
        })?;
        if let Err(cause) = funding.check_funded() {
            if let Ok(block) = result {
                // SAFETY: the newly created allocation still belongs to this turn.
                unsafe {
                    origin.deallocate_with(layout, || {
                        allocator_api2::alloc::Global.deallocate(block.cast(), layout)
                    });
                }
            }
            return Err(cause);
        }
        Ok(result)
    }

    unsafe fn release(&self, block: NonNull<u8>, layout: Layout) {
        let _turn = self
            .turn
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let origin = self.domain.explicit_owner();
        // SAFETY: the caller returns this exact host's original block.
        unsafe {
            origin.deallocate_with(layout, || {
                allocator_api2::alloc::Global.deallocate(block, layout)
            });
        }
        self.domain.trim_idle();
    }
}

/// Optional source custody opens its domain only at its first actual
/// backing request. Declines leave no metadata-only grant behind.
pub(crate) struct PooledRetainedScalarAllocator {
    owner: MemoryScope,
    funded: Mutex<Option<PooledStateAllocator>>,
}

impl PooledRetainedScalarAllocator {
    pub(crate) fn new(owner: MemoryScope) -> Self {
        Self {
            owner,
            funded: Mutex::new(None),
        }
    }
}

impl std::panic::RefUnwindSafe for PooledRetainedScalarAllocator {}

unsafe impl ScalarRetentionAllocator for PooledRetainedScalarAllocator {
    fn try_allocate(&self, layout: Layout) -> Result<Option<NonNull<u8>>, KernelFailure> {
        if layout.size() == 0 {
            return Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
                "scalar retention backing has no size",
            )));
        }
        let bytes = funded_layout_bytes(layout).map_err(funded_refusal)?;
        let mut state = self
            .funded
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let mut opened = None;
        let funded = if let Some(funded) = state.as_ref() {
            funded
        } else {
            match PooledStateAllocator::new(&self.owner, bytes) {
                Ok(funded) => opened.insert(funded),
                Err(PooledFundingError::Credit(_)) => return Ok(None),
                Err(cause) => {
                    return Err(ExecutionFailure::pooled_kernel_refusal(&self.owner, cause));
                }
            }
        };
        let pointer = match funded.try_allocate(layout, bytes) {
            Ok(result) => result
                .map(NonNull::cast)
                .map_err(|cause| underlying_refusal(layout, cause))?,
            Err(PooledFundingError::Credit(_)) => return Ok(None),
            Err(cause) => return Err(ExecutionFailure::pooled_kernel_refusal(&self.owner, cause)),
        };
        if opened.is_some() {
            *state = opened;
        }
        Ok(Some(pointer))
    }

    unsafe fn release(&self, block: NonNull<u8>, layout: Layout) {
        let state = self
            .funded
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let funded = state.as_ref().expect("retained backing pins its allocator");
        // SAFETY: the caller returns the same live original allocation once.
        unsafe { funded.release(block, layout) };
    }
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

impl EndAllocationTurn<'_> {
    fn finish(mut self) -> novarocks_memory::StepReceipt {
        let receipt = self.scope.take().expect("one state writer").finish();
        self.domain.trim_idle_to(0);
        receipt
    }
}

impl Drop for EndAllocationTurn<'_> {
    fn drop(&mut self) {
        if let Some(scope) = self.scope.take() {
            scope.finish();
            self.domain.trim_idle_to(0);
        }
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
impl novarocks_failure_types::FailureProjection for FundedRefusal {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        if matches!(self.0, CapacityError::QueryLimit(_)) {
            let cause = novarocks_memory::WorkPublicationError::Capacity(self.0.clone());
            return novarocks_memory_failure::WorkPublicationFailureProjection::new(&cause)
                .failure_fact();
        }
        novarocks_memory_failure::CapacityFailureProjection::new(&self.0).failure_fact()
    }
}
impl novarocks_failure_types::OuterFailureProjection for FundedRefusal {}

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
    fn new(domain: FundingDomain) -> Self {
        Self {
            origin: domain.lane().explicit_owner(),
            domain,
            turn: Mutex::new(()),
            #[cfg(test)]
            refuse_next_layout: std::sync::atomic::AtomicBool::new(false),
        }
    }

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
            scope: Some(self.domain.activate(0)?),
        };
        self.domain.refill(funded_layout_bytes(layout)?)?;
        self.allocate_admitted(layout)
    }

    fn allocate_admitted(
        &self,
        layout: Layout,
    ) -> Result<Result<NonNull<[u8]>, allocator_api2::alloc::AllocError>, CapacityError> {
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

fn funded_layout_bytes(layout: Layout) -> Result<u64, CapacityError> {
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
            detail: "state backing request exceeds funding width",
        })
}

/// The expression and its actual backing aliases share this original Work
/// capability. Open the lane with its first physical request so that a
/// reversible refusal cannot leave a metadata-only commitment behind.
pub(crate) struct RetainedScalarAllocator {
    work: Account,
    funded: Mutex<Option<FundedStateAllocator>>,
}

// The Work's synchronized capability has no exposed interior mutation. A
// retained allocation unwinds its writer before the backing can escape.
impl std::panic::RefUnwindSafe for RetainedScalarAllocator {}

impl RetainedScalarAllocator {
    pub(crate) fn new(work: Account) -> Self {
        Self {
            work,
            funded: Mutex::new(None),
        }
    }

    fn original_failure(&self, cause: CapacityError) -> KernelFailure {
        funded_refusal(self.work.work_terminal_failure().unwrap_or(cause))
    }
}

// Successful blocks use the same original funding lane and physical allocator
// on allocation and release. The mutex covers first installation and all users.
unsafe impl ScalarRetentionAllocator for RetainedScalarAllocator {
    fn try_allocate(&self, layout: Layout) -> Result<Option<NonNull<u8>>, KernelFailure> {
        if layout.size() == 0 {
            return Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
                "scalar retention backing has no size",
            )));
        }
        let bytes = funded_layout_bytes(layout).map_err(funded_refusal)?;
        let mut state = self
            .funded
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let mut opened = None;
        let initial = state.is_none();
        let funded = if let Some(funded) = state.as_ref() {
            funded
        } else {
            let domain = match self.work.create_optional_domain(bytes) {
                Ok(domain) => domain,
                Err(FundingAdmissionError::Declined(_)) => return Ok(None),
                Err(FundingAdmissionError::Failed(cause)) => return Err(funded_refusal(cause)),
            };
            opened.insert(FundedStateAllocator::new(domain))
        };
        let scope = if initial {
            funded
                .domain
                .activate(0)
                .map_err(|cause| self.original_failure(cause))?
        } else {
            match funded.domain.activate_optional(bytes) {
                Ok(scope) => scope,
                Err(FundingAdmissionError::Declined(_)) => return Ok(None),
                Err(FundingAdmissionError::Failed(cause)) => return Err(funded_refusal(cause)),
            }
        };
        let writer = EndAllocationTurn {
            domain: &funded.domain,
            scope: Some(scope),
        };
        let allocation = funded.allocate_admitted(layout);
        let settlement = writer.finish();
        let pointer = allocation
            .map_err(|cause| self.original_failure(cause))?
            .map(NonNull::cast)
            .map_err(|cause| underlying_refusal(layout, cause))?;
        if let Err(cause) = settlement.next_step {
            // SAFETY: this turn just allocated the block, and it has never
            // escaped the funding owner.
            unsafe { funded.release(pointer, layout) };
            return Err(funded_refusal(cause));
        }
        if initial {
            *state = opened;
        }
        Ok(Some(pointer))
    }

    unsafe fn release(&self, pointer: NonNull<u8>, layout: Layout) {
        let state = self
            .funded
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let funded = state.as_ref().expect("retained backing pins its allocator");
        // SAFETY: the caller returns this live original allocation once.
        unsafe { funded.release(pointer, layout) };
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
        let Some(tracker) = &self.tracker else {
            return Ok(());
        };
        let bytes = checked_counter_bytes(bytes)?;
        if let Err(source) = tracker.consume_and_check_limit_nominal(bytes) {
            tracker.release(bytes);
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
mod tests {
    use super::*;
    use novarocks_failure_types::{FailureClass, FailureProjection, domain};
    use novarocks_functions::opaque_memory::OpaqueAllocationHost;

    #[test]
    fn pooled_state_refusal_keeps_the_query_consumers_through_kernel() {
        use novarocks_execution_contract::local_memory::{
            LocalMemoryConsumer, LocalMemoryConsumerBytes, LocalMemoryConsumers,
            LocalMemoryLimitFacts,
        };
        use novarocks_memory::{
            AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer,
        };

        let manager = LocalMemoryManager::for_worker(8192, 0, 1024).unwrap();
        let query = manager.open_query(ExternalRef::new(1, 2), None).unwrap();
        let attempt = Arc::new(AttemptMemoryLimit::new());
        let task = query
            .open_memory_scope(&attempt, MemoryConsumer::Stage(3))
            .unwrap();
        let existing = task.try_prepaid(768).unwrap();
        let state = PooledStateAllocator::new(&task, 0).unwrap();
        let layout = Layout::from_size_align(512, 8).unwrap();
        let failure = ExecutionFailure::from(state.allocate(layout).unwrap_err());
        let detail = failure.safe_detail();
        let facts =
            LocalMemoryLimitFacts::from_failure(failure.failure_fact(), detail.as_str()).unwrap();
        assert_eq!(facts.limit_bytes, 1024);
        assert_eq!(facts.allocated_bytes, 768);
        assert_eq!(facts.delta_bytes, funded_layout_bytes(layout).unwrap());
        assert_eq!(
            LocalMemoryConsumers::decode(detail.as_str()).unwrap(),
            [LocalMemoryConsumerBytes {
                consumer: LocalMemoryConsumer::Stage(novarocks_types::StageId::new(3).unwrap()),
                bytes: 768
            }],
        );
        assert_eq!(task.peak_bytes(), 768);
        drop(existing);
        assert_eq!(query.accounted_bytes(), 0);
    }

    #[test]
    fn scalar_memory_retention_propagates_a_real_allocator_refusal_after_grant() {
        use novarocks_functions::allocation_failure::{AllocationRefusal, AllocatorRequestRefusal};
        use novarocks_memory::{AuthorityConfig, ExternalRef, MemoryAuthority};
        use std::error::Error;
        use std::num::NonZeroU64;

        let mut config = AuthorityConfig::new(1 << 20, 1 << 20, 0);
        config.max_accounts = 16;
        config.max_active_owners = 8;
        config.metadata_budget_bytes = 16 << 10;
        let authority = MemoryAuthority::new(config).unwrap();
        let work = authority
            .create_governed_work(ExternalRef::NONE, NonZeroU64::new(1 << 18).unwrap())
            .unwrap();
        let allocator = RetainedScalarAllocator::new(work.clone());
        let layout = Layout::from_size_align(32, 8).unwrap();
        let existing = allocator.try_allocate(layout).unwrap().unwrap();
        let before = work.work_committed_bytes();
        allocator
            .funded
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .refuse_next_layout
            .store(true, std::sync::atomic::Ordering::Release);
        let refusal = allocator.try_allocate(layout).unwrap_err();
        let mut cause: &dyn Error = &refusal;
        while !cause.is::<AllocationRefusal<AllocatorRequestRefusal>>() {
            cause = cause.source().expect("original allocator refusal");
        }
        assert_eq!(work.work_committed_bytes(), before);
        assert_eq!(work.work_terminal_failure(), None);
        work.check_work_publication().unwrap();
        // SAFETY: this pointer is the original live block and still has its
        // exact layout. No aliases escaped the test.
        unsafe { allocator.release(existing, layout) };
    }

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

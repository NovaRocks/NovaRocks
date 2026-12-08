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

//! Wire backing preparation and settlement for one received exchange Unit.
use super::{ExchangeFailure, failure};
use crate::runtime::{
    kernel_memory::{
        self, KernelBackingSettlement, KernelMemoryAdmission, KernelMemoryJournal,
        ReadyKernelMemory,
    },
    query_memory::QueryMemoryBinding,
    task::ExecutionFailure,
};
use arrow::buffer::{Buffer, MutableBuffer};
use bytes::Bytes;
use novarocks_arrow_batch_codec::{BatchRecipe, UNIT_IPC_ALIGNMENT, unit_alignment_prefix};
use novarocks_failure_types::{FailureFact, FailureProjection};
use novarocks_memory::{
    CapacityError, CoverageReceipt, MaintenanceReason, ShortageReceipt,
    attribution::{ATTRIBUTION_THRESHOLD_BYTES, ATTRIBUTION_TOKEN_BYTES},
};
use novarocks_memory_failure::{
    ShortageFailureProjection, WorkPublicationFailure, WorkPublicationFailureProjection,
};
use std::ops::Deref;

#[derive(Debug)]
pub(crate) enum ExchangeFundingUnavailable {
    SettlementPending(CoverageReceipt),
    SharedShortage(ShortageReceipt),
    Refused(CapacityError),
}

impl std::fmt::Display for ExchangeFundingUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SettlementPending(receipt) => {
                write!(f, "exchange funding settlement pending: {receipt:?}")
            }
            Self::SharedShortage(receipt) => write!(f, "exchange funding shortage: {receipt:?}"),
            Self::Refused(cause) => cause.fmt(f),
        }
    }
}
impl std::error::Error for ExchangeFundingUnavailable {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Refused(cause) => Some(cause),
            _ => None,
        }
    }
}
impl FailureProjection for ExchangeFundingUnavailable {
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::SettlementPending(_) => {
                novarocks_functions::KernelFailure::ResourceExhausted.failure_fact()
            }
            Self::SharedShortage(receipt) => ShortageFailureProjection::new(receipt).failure_fact(),
            Self::Refused(cause) => {
                WorkPublicationFailureProjection::new(&cause.clone().into()).failure_fact()
            }
        }
    }
}
pub(super) fn capacity_failure(cause: CapacityError) -> ExchangeFailure {
    ExecutionFailure::from_domain(WorkPublicationFailure(cause.into())).into()
}

impl From<ExchangeFundingUnavailable> for ExchangeFailure {
    fn from(source: ExchangeFundingUnavailable) -> Self {
        match source {
            ExchangeFundingUnavailable::Refused(cause) => capacity_failure(cause),
            unavailable => {
                Self::Source(crate::runtime::task::SharedDomainFailure::new(unavailable))
            }
        }
    }
}

fn request(
    binding: &QueryMemoryBinding,
    actual_peak: usize,
) -> Result<ReadyKernelMemory, ExchangeFundingUnavailable> {
    let prepare = || kernel_memory::request_complete_operation(Some(binding), actual_peak);
    let mut admission = prepare();
    let may_reclaim = match &admission {
        KernelMemoryAdmission::Refused(CapacityError::QueryLimit(refusal)) => {
            refusal.required_growth <= refusal.limit
        }
        KernelMemoryAdmission::Refused(CapacityError::NodeQueryLimit(refusal)) => {
            refusal.required_growth <= refusal.limit
        }
        _ => false,
    };
    if may_reclaim && let Ok(budget) = binding.authority().maintenance_scan_bound() {
        // Final aliases can reclaim live bytes before the original funding
        // authority reclaims the stopped domain's metadata. Recheck after a
        // bounded real reclaim attempt, never based on a diagnostic amount.
        binding
            .authority()
            .request_maintenance(MaintenanceReason::ExplicitLocalReclaim);
        binding.authority().maintain(budget);
        admission = prepare();
    }
    match admission {
        KernelMemoryAdmission::Granted(ready) => Ok(ready),
        KernelMemoryAdmission::SettlementPending(receipt) => {
            Err(ExchangeFundingUnavailable::SettlementPending(receipt))
        }
        KernelMemoryAdmission::SharedShortage(receipt) => {
            Err(ExchangeFundingUnavailable::SharedShortage(receipt))
        }
        KernelMemoryAdmission::Refused(cause) => Err(ExchangeFundingUnavailable::Refused(cause)),
        KernelMemoryAdmission::MissingQueryMemory => {
            unreachable!("the caller supplies its binding")
        }
    }
}

fn invalid_wire_size() -> ExchangeFundingUnavailable {
    ExchangeFundingUnavailable::Refused(CapacityError::Invalid {
        detail: "exchange wire allocation size is not representable",
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct AlignedWireLayout {
    wire_bytes: usize,
    prefix: usize,
    capacity: usize,
    physical_bytes: usize,
}

impl AlignedWireLayout {
    fn new(wire_bytes: usize, recipe: &BatchRecipe) -> Result<Self, ExchangeFundingUnavailable> {
        let prefix = unit_alignment_prefix(recipe);
        let capacity = wire_bytes
            .checked_add(prefix)
            .and_then(|len| {
                len.max(ATTRIBUTION_THRESHOLD_BYTES)
                    .checked_next_multiple_of(UNIT_IPC_ALIGNMENT)
            })
            .ok_or_else(invalid_wire_size)?;
        let physical_bytes = capacity
            .checked_add(ATTRIBUTION_TOKEN_BYTES)
            .filter(|bytes| *bytes <= isize::MAX as usize)
            .ok_or_else(invalid_wire_size)?;
        Ok(Self {
            wire_bytes,
            prefix,
            capacity,
            physical_bytes,
        })
    }
}

/// The original Work's prepaid right to create one independent Unit backing.
/// Dropping an unused right settles its own funding domain.
#[derive(Debug)]
pub(crate) struct AlignedWireFunding {
    ready: ReadyKernelMemory,
    layout: AlignedWireLayout,
}

impl AlignedWireFunding {
    pub(crate) fn request(
        binding: &QueryMemoryBinding,
        recipe: &super::ExchangeRecipe,
        wire_bytes: u64,
    ) -> Result<Self, ExchangeFundingUnavailable> {
        let wire_bytes = usize::try_from(wire_bytes).map_err(|_| invalid_wire_size())?;
        let layout = AlignedWireLayout::new(wire_bytes, &recipe.value)?;
        let ready = request(binding, layout.physical_bytes)?;
        Ok(Self { ready, layout })
    }

    fn spend(
        self,
        copy: impl FnOnce(KernelBackingSettlement) -> Result<AlignedExchangeUnit, ExchangeFailure>,
    ) -> Result<AlignedExchangeUnit, ExchangeFailure> {
        let settlement = self.ready.backing_settlement();
        let mut journal = KernelMemoryJournal::default();
        let unit = self
            .ready
            .run(&mut journal, || copy(settlement))
            .map_err(capacity_failure)??;
        let receipt = journal.settlement.expect("successful wire copy settled");
        receipt.next_step.map_err(capacity_failure)?;
        if receipt.debt != 0 {
            return Err(failure::contract(
                "exchange wire copy exceeded its prepaid backing",
            ));
        }
        Ok(unit)
    }
}

/// Unit bytes have one allocation, with the original settlement attached to
/// its physical owner. Every IPC body slice retains the same exact owner.
pub(crate) struct AlignedExchangeUnit(Bytes);

struct AlignedWireBacking<B> {
    // Drop the allocation before flushing and settling its actual refund.
    allocation: B,
    prefix: usize,
    _settlement: Option<KernelBackingSettlement>,
}

impl<B: Deref<Target = [u8]>> AsRef<[u8]> for AlignedWireBacking<B> {
    fn as_ref(&self) -> &[u8] {
        &self.allocation[self.prefix..]
    }
}

impl AlignedExchangeUnit {
    fn own(
        allocation: impl Deref<Target = [u8]> + Send + 'static,
        prefix: usize,
        settlement: Option<KernelBackingSettlement>,
    ) -> Self {
        Self(Bytes::from_owner(AlignedWireBacking {
            allocation,
            prefix,
            _settlement: settlement,
        }))
    }

    pub(crate) fn copy_from(
        bytes: &[u8],
        recipe: &super::ExchangeRecipe,
        funding: Option<AlignedWireFunding>,
    ) -> Result<Self, ExchangeFailure> {
        let layout = AlignedWireLayout::new(bytes.len(), &recipe.value)?;
        let copy = |settlement| {
            let mut allocation =
                MutableBuffer::try_with_capacity(layout.capacity).map_err(|cause| {
                    failure::arrow(
                        failure::ArrowOperation::Decode,
                        arrow::error::ArrowError::MemoryError(cause.to_string()),
                    )
                })?;
            if !allocation
                .as_ptr()
                .addr()
                .is_multiple_of(UNIT_IPC_ALIGNMENT)
            {
                return Err(failure::contract(
                    "exchange wire allocation is not IPC aligned",
                ));
            }
            allocation.resize(layout.prefix, 0);
            allocation.extend_from_slice(bytes);
            Ok(Self::own(allocation, layout.prefix, settlement))
        };
        match funding {
            Some(funding) if funding.layout == layout => {
                funding.spend(|settlement| copy(Some(settlement)))
            }
            Some(_) => Err(failure::contract(
                "exchange aligned wire funding differs from the admitted layout",
            )),
            None => copy(None),
        }
    }

    #[cfg(any(test, novarocks_dev_controls))]
    pub(crate) fn as_slice(&self) -> &[u8] {
        self.0.as_ref()
    }

    pub(super) fn buffer(&self) -> Buffer {
        Buffer::from(self.0.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_memory::attribution::AttributingAllocator;
    use novarocks_memory::{AuthorityConfig, ExternalRef, MemoryAuthority};
    use novarocks_types::identity::{AttemptId, QueryExecutionId, QueryId};
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::num::NonZeroU64;
    use std::ptr::NonNull;
    use std::sync::Arc;

    struct AttributedBlock {
        allocator: Arc<AttributingAllocator<System>>,
        pointer: NonNull<u8>,
        layout: Layout,
        length: usize,
    }

    // SAFETY: the initialized block is exclusively owned and immutable while any
    // Bytes alias exists. Its original allocator accepts cross-thread frees.
    unsafe impl Send for AttributedBlock {}

    impl Deref for AttributedBlock {
        type Target = [u8];
        fn deref(&self) -> &[u8] {
            // SAFETY: allocate initialized exactly layout.size() bytes.
            unsafe { std::slice::from_raw_parts(self.pointer.as_ptr(), self.length) }
        }
    }

    impl Drop for AttributedBlock {
        fn drop(&mut self) {
            // SAFETY: this is the unique custodian of this allocation.
            unsafe { self.allocator.dealloc(self.pointer.as_ptr(), self.layout) };
        }
    }

    #[test]
    fn independently_owned_wire_backings_refund_on_each_final_arrow_slice() {
        let mut config = AuthorityConfig::new(65_536, 65_536, 0);
        config.max_accounts = 8;
        config.max_active_owners = 8;
        config.metadata_budget_bytes = 16_384;
        let authority = Arc::new(MemoryAuthority::new(config).unwrap());
        let work = authority
            .create_governed_work(ExternalRef::NONE, NonZeroU64::new(16_384).unwrap())
            .unwrap();
        let execution =
            QueryExecutionId::new(QueryId::new(18, 3), AttemptId::new(1).unwrap()).unwrap();
        let binding = QueryMemoryBinding::try_new(execution, authority, work.clone()).unwrap();
        let creation = crate::runtime::task::exchange::test_receiver_creation_factory();
        let chunk = crate::exec::chunk::typed_fixture::columns(&[], &[], &[], vec![], 1);
        let recipe =
            super::super::prepare_recipe(&chunk.chunk_schema_ref(), &[], creation.as_ref())
                .unwrap();
        let first = AlignedWireFunding::request(&binding, &recipe, 600).unwrap();
        let second = AlignedWireFunding::request(&binding, &recipe, 700).unwrap();
        let first_physical = first.layout.physical_bytes as u64;
        let second_physical = second.layout.physical_bytes as u64;
        let exact = work.work_committed_bytes().unwrap();
        let original_refunds = work.work_refund_revision().unwrap();
        let allocator = Arc::new(AttributingAllocator::new(System));
        let redeem = |funding: AlignedWireFunding, byte| {
            let wire = funding.layout;
            work.run_work_scope(|| {
                funding.spend(|settlement| {
                    // Use the same real attribution hook explicitly. The
                    // kernel's unit test binary does not install it globally.
                    let layout =
                        Layout::from_size_align(wire.capacity, UNIT_IPC_ALIGNMENT).unwrap();
                    // SAFETY: layout is aligned and has a positive size.
                    let raw = NonNull::new(unsafe { allocator.alloc(layout) }).unwrap();
                    // SAFETY: raw points to the newly allocated extent.
                    unsafe { raw.as_ptr().write_bytes(byte, layout.size()) };
                    let allocation = AttributedBlock {
                        allocator: allocator.clone(),
                        pointer: raw,
                        layout,
                        length: wire.prefix + wire.wire_bytes,
                    };
                    Ok(AlignedExchangeUnit::own(
                        allocation,
                        wire.prefix,
                        Some(settlement),
                    ))
                })
            })
            .unwrap()
            .unwrap()
        };
        let first = redeem(first, 17);
        let second = redeem(second, 31);
        assert_eq!(work.work_committed_bytes(), Some(exact));
        let a = first.buffer().slice_with_length(61, 25);
        let b = second.buffer().slice_with_length(83, 51);
        drop(first);
        drop(second);
        assert_eq!(work.work_committed_bytes(), Some(exact));
        assert_eq!(work.work_refund_revision(), Some(original_refunds));
        assert_eq!(a.as_slice(), &[17; 25]);
        drop(a);
        assert_eq!(work.work_committed_bytes(), Some(exact - first_physical));
        assert_eq!(work.work_refund_revision(), Some(original_refunds + 1));
        assert_eq!(b.as_slice(), &[31; 51]);
        std::thread::spawn(move || drop(b)).join().unwrap();
        assert_eq!(
            work.work_committed_bytes(),
            Some(exact - first_physical - second_physical)
        );
        assert_eq!(work.work_refund_revision(), Some(original_refunds + 2));
        assert_eq!(allocator.snapshot().live_bytes, 0);
    }
}

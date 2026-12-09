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
    CapacityError, CoverageReceipt, ShortageReceipt,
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
    PoolPending,
    PooledRefused(ExecutionFailure),
}

impl std::fmt::Display for ExchangeFundingUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SettlementPending(receipt) => {
                write!(f, "exchange funding settlement pending: {receipt:?}")
            }
            Self::SharedShortage(receipt) => write!(f, "exchange funding shortage: {receipt:?}"),
            Self::Refused(cause) => cause.fmt(f),
            Self::PoolPending => f.write_str("exchange receive is waiting for memory pool backing"),
            Self::PooledRefused(cause) => cause.fmt(f),
        }
    }
}
impl std::error::Error for ExchangeFundingUnavailable {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Refused(cause) => Some(cause),
            Self::PooledRefused(cause) => Some(cause),
            _ => None,
        }
    }
}
impl FailureProjection for ExchangeFundingUnavailable {
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::SettlementPending(_) | Self::PoolPending => {
                novarocks_functions::KernelFailure::ResourceExhausted.failure_fact()
            }
            Self::SharedShortage(receipt) => ShortageFailureProjection::new(receipt).failure_fact(),
            Self::PooledRefused(cause) => cause.failure_fact(),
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
            ExchangeFundingUnavailable::PooledRefused(cause) => cause.into(),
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
    if let Some(scope) = binding.memory_scope() {
        let bytes = u64::try_from(actual_peak).map_err(|_| invalid_wire_size())?;
        return match kernel_memory::request_pooled_operation(scope, "ExchangeReceive", bytes) {
            KernelMemoryAdmission::Granted(ready) => Ok(ready),
            KernelMemoryAdmission::PoolPending => Err(ExchangeFundingUnavailable::PoolPending),
            KernelMemoryAdmission::PooledRefused(cause) => {
                Err(ExchangeFundingUnavailable::PooledRefused(
                    ExecutionFailure::pooled_memory_refusal(scope, cause),
                ))
            }
            _ => unreachable!("a pool admission returns only pool outcomes"),
        };
    }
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
    if may_reclaim && let Ok(budget) = binding.authority().settlement_page(1) {
        // Final aliases can reclaim live bytes before the original funding
        // authority reclaims the stopped domain's metadata. Recheck after a
        // bounded real reclaim attempt, never based on a diagnostic amount.
        binding.authority().maintain_for_settlement(budget);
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
        KernelMemoryAdmission::PoolPending | KernelMemoryAdmission::PooledRefused(_) => {
            unreachable!("the legacy admission path has no pool binding")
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
#[path = "unit_funding/tests.rs"]
mod tests;

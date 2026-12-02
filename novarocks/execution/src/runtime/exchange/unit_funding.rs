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

//! Ownership of one compact wire allocation and funded synchronous decoding.
use super::{ExchangeFailure, failure};
use crate::runtime::{
    kernel_memory::{
        self, KernelBackingSettlement, KernelMemoryAdmission, KernelMemoryJournal,
        ReadyKernelMemory,
    },
    query_memory::QueryMemoryBinding,
    task::ExecutionFailure,
};
use novarocks_failure_contract::{FailureFact, FailureProjection};
use novarocks_memory::{
    CapacityError, CoverageReceipt, MaintenanceReason, ShortageReceipt,
    attribution::{ATTRIBUTION_THRESHOLD_BYTES, ATTRIBUTION_TOKEN_BYTES},
};
use novarocks_memory_failure::{
    ShortageFailureProjection, WorkPublicationFailure, WorkPublicationFailureProjection,
};
use novarocks_type_contract::ValueTypeStorageLifetime;
use std::sync::{Arc, Weak};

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
impl ExchangeFundingUnavailable {
    pub(crate) fn into_exchange_failure(self) -> ExchangeFailure {
        ExecutionFailure::from_domain(self).into()
    }
}

pub(super) fn capacity_failure(cause: CapacityError) -> ExchangeFailure {
    ExecutionFailure::from_domain(WorkPublicationFailure(cause.into())).into()
}

fn request(
    binding: &QueryMemoryBinding,
    actual_peak: usize,
) -> Result<ReadyKernelMemory, ExchangeFundingUnavailable> {
    let prepare = || kernel_memory::request_complete_operation(Some(binding), actual_peak);
    let mut admission = prepare();
    if let KernelMemoryAdmission::Refused(CapacityError::QueryLimit(refusal)) = &admission
        && refusal.required_growth <= refusal.limit
        && let Ok(budget) = binding.authority().maintenance_scan_bound()
    {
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

fn run<T>(
    ready: &ReadyKernelMemory,
    phase_bytes: u64,
    has_continuation: bool,
    body: impl FnOnce() -> Result<T, ExchangeFailure>,
) -> Result<T, ExchangeFailure> {
    let mut journal = KernelMemoryJournal::default();
    let value = ready
        .run_phase(phase_bytes, has_continuation, &mut journal, body)
        .map_err(capacity_failure)??;
    let receipt = journal.settlement.expect("successful funded scope settled");
    receipt.next_step.map_err(capacity_failure)?;
    if receipt.debt != 0 || (has_continuation && receipt.accepted_live > phase_bytes) {
        return Err(failure::contract(
            "exchange construction exceeded its prepaid backing envelope",
        ));
    }
    Ok(value)
}

#[derive(Debug)]
pub(crate) struct ExchangeWireFunding {
    ready: Arc<ReadyKernelMemory>,
    wire_bytes: usize,
    capacity: usize,
    wire_peak: u64,
    has_continuation: bool,
}
impl ExchangeWireFunding {
    pub(crate) fn request(
        binding: &QueryMemoryBinding,
        wire_bytes: u64,
    ) -> Result<Self, ExchangeFundingUnavailable> {
        let wire_bytes = usize::try_from(wire_bytes).map_err(|_| invalid_wire_size())?;
        let (capacity, physical) = compact_wire_layout(wire_bytes)?;
        Ok(Self {
            ready: Arc::new(request(binding, physical)?),
            wire_bytes,
            capacity,
            wire_peak: physical as u64,
            has_continuation: false,
        })
    }

    /// One Work decision admits the real wire custodian and its later
    /// decoding workspace. A refusal has no intermediate credit to unwind.
    pub(crate) fn request_with_decode(
        binding: &QueryMemoryBinding,
        wire_bytes: u64,
        decode_peak: usize,
    ) -> Result<(Self, ExchangeConstructionFunding), ExchangeFundingUnavailable> {
        let wire_bytes = usize::try_from(wire_bytes).map_err(|_| invalid_wire_size())?;
        let (capacity, physical) = compact_wire_layout(wire_bytes)?;
        let total = physical
            .checked_add(decode_peak)
            .ok_or_else(invalid_wire_size)?;
        let ready = Arc::new(request(binding, total)?);
        Ok((
            Self {
                ready: ready.clone(),
                wire_bytes,
                capacity,
                wire_peak: physical as u64,
                has_continuation: true,
            },
            ExchangeConstructionFunding {
                ready,
                decode_peak: decode_peak as u64,
            },
        ))
    }
}

fn invalid_wire_size() -> ExchangeFundingUnavailable {
    ExchangeFundingUnavailable::Refused(CapacityError::Invalid {
        detail: "exchange wire allocation size is not representable",
    })
}

fn compact_wire_layout(wire_bytes: usize) -> Result<(usize, usize), ExchangeFundingUnavailable> {
    if wire_bytes == 0 {
        return Ok((0, 0));
    }
    // Retain one independently refundable tagged block. Below the allocator
    // band, an ordinary Vec has no per-Work provenance. The backing capacity,
    // including the real attribution footer, is paid before the copy.
    let capacity = wire_bytes.max(ATTRIBUTION_THRESHOLD_BYTES);
    let physical = capacity
        .checked_add(ATTRIBUTION_TOKEN_BYTES)
        .filter(|bytes| *bytes <= isize::MAX as usize)
        .ok_or_else(invalid_wire_size)?;
    Ok((capacity, physical))
}

pub(crate) struct RetainedExchangeUnit {
    bytes: Vec<u8>,
    // Field order returns actual bytes before this settles the original lane.
    _settlement: Option<KernelBackingSettlement>,
    decode_origin: Option<Weak<ReadyKernelMemory>>,
}
impl RetainedExchangeUnit {
    pub(crate) fn copy_from(
        bytes: &[u8],
        funding: Option<ExchangeWireFunding>,
    ) -> Result<Self, ExchangeFailure> {
        let copy = |capacity| {
            let mut owned = Vec::new();
            owned
                .try_reserve_exact(capacity)
                .map_err(failure::allocation)?;
            owned.extend_from_slice(bytes);
            Ok(owned)
        };
        let Some(funding) = funding else {
            return Ok(Self {
                bytes: copy(bytes.len())?,
                _settlement: None,
                decode_origin: None,
            });
        };
        if bytes.len() != funding.wire_bytes {
            return Err(failure::contract(
                "exchange compact wire funding differs from the admitted length",
            ));
        }
        let settlement = funding.ready.backing_settlement();
        let bytes = run(
            &funding.ready,
            funding.wire_peak,
            funding.has_continuation,
            || copy(funding.capacity),
        )?;
        Ok(Self {
            bytes,
            _settlement: Some(settlement),
            decode_origin: funding
                .has_continuation
                .then(|| Arc::downgrade(&funding.ready)),
        })
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        &self.bytes
    }

    pub(super) fn accepts_decode_funding(
        &self,
        funding: Option<&ExchangeConstructionFunding>,
    ) -> bool {
        match (&self.decode_origin, funding) {
            (None, None) => true,
            (Some(origin), Some(funding)) => origin.ptr_eq(&Arc::downgrade(&funding.ready)),
            _ => false,
        }
    }
}

#[derive(Debug)]
pub(crate) struct ExchangeConstructionFunding {
    ready: Arc<ReadyKernelMemory>,
    decode_peak: u64,
}

impl ExchangeConstructionFunding {
    pub(crate) fn run<T>(
        self,
        body: impl FnOnce(ValueTypeStorageLifetime) -> Result<T, ExchangeFailure>,
    ) -> Result<T, ExchangeFailure> {
        let backing = self.ready.backing_storage();
        run(&self.ready, self.decode_peak, false, || {
            body(backing.clone())
        })
    }
}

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
use novarocks_failure_types::{FailureFact, FailureProjection};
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
pub(super) fn capacity_failure(cause: CapacityError) -> ExchangeFailure {
    ExecutionFailure::from_domain(WorkPublicationFailure(cause.into())).into()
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

fn run<T>(
    ready: &ReadyKernelMemory,
    phase_bytes: u64,
    retained_live_upper: Option<u64>,
    body: impl FnOnce() -> Result<T, ExchangeFailure>,
) -> Result<(T, u64), ExchangeFailure> {
    let mut journal = KernelMemoryJournal::default();
    let value = ready
        .run_phase(
            phase_bytes,
            retained_live_upper.is_some(),
            &mut journal,
            body,
        )
        .map_err(capacity_failure)??;
    let receipt = journal.settlement.expect("successful funded scope settled");
    receipt.next_step.map_err(capacity_failure)?;
    if receipt.debt != 0 || retained_live_upper.is_some_and(|upper| receipt.accepted_live > upper) {
        return Err(failure::contract(
            "exchange construction exceeded its prepaid backing envelope",
        ));
    }
    Ok((value, receipt.accepted_live))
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
        split: ExchangeSplitBudget,
    ) -> Result<(Self, ExchangeConstructionFunding), ExchangeFundingUnavailable> {
        let wire_bytes = usize::try_from(wire_bytes).map_err(|_| invalid_wire_size())?;
        let (capacity, physical) = compact_wire_layout(wire_bytes)?;
        let decode = ExchangeConstructionFunding::request(binding, physical, decode_peak, split)?;
        Ok((
            Self {
                ready: decode.ready.clone(),
                wire_bytes,
                capacity,
                wire_peak: physical as u64,
                has_continuation: true,
            },
            decode,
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
    charged: bool,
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
                charged: false,
            });
        };
        if bytes.len() != funding.wire_bytes {
            return Err(failure::contract(
                "exchange compact wire funding differs from the admitted length",
            ));
        }
        let settlement = funding.ready.backing_settlement();
        let (bytes, charged) = run(
            &funding.ready,
            funding.wire_peak,
            funding.has_continuation.then_some(funding.wire_peak),
            || copy(funding.capacity),
        )?;
        Ok(Self {
            bytes,
            _settlement: Some(settlement),
            decode_origin: funding
                .has_continuation
                .then(|| Arc::downgrade(&funding.ready)),
            charged: charged != 0,
        })
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        &self.bytes
    }

    pub(in crate::runtime::exchange) fn has_charged_backing(&self) -> bool {
        self.charged
    }

    pub(in crate::runtime::exchange) fn bind_required_construction(
        &mut self,
        funding: &ExchangeConstructionFunding,
    ) {
        assert!(self.decode_origin.is_none());
        self.decode_origin = Some(Arc::downgrade(&funding.ready));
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

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ExchangeSplitBudget {
    pub(super) peak_bytes: usize,
    pub(super) windows: usize,
    /// One reusable allowance for the original row-sizing scratch.
    pub(super) sizing_bytes: usize,
    /// The alternate dictionary carrier alone uses sizing scratch. The
    /// decoder's larger canonical envelope can prepay part of that scratch.
    pub(super) dictionary_sizing_overlap: Option<usize>,
}

impl ExchangeSplitBudget {
    pub(in crate::runtime::exchange) fn stock_bytes(
        self,
    ) -> Result<usize, ExchangeFundingUnavailable> {
        let sizing = self.sizing_bytes - self.dictionary_sizing_overlap.unwrap_or(0);
        self.peak_bytes
            .checked_mul(self.windows)
            .and_then(|retained| retained.checked_add(sizing))
            .ok_or_else(invalid_wire_size)
    }
}

#[derive(Debug)]
pub(crate) struct ExchangeConstructionFunding {
    ready: Arc<ReadyKernelMemory>,
    decode_peak: u64,
    decode_live_upper: u64,
    split: ExchangeSplitBudget,
}

impl ExchangeConstructionFunding {
    /// The queued wire already owns its separate physical allocation.
    pub(crate) fn request_for_retained_wire(
        binding: &QueryMemoryBinding,
        decode_peak: usize,
        split: ExchangeSplitBudget,
    ) -> Result<Self, ExchangeFundingUnavailable> {
        Self::request(binding, 0, decode_peak, split)
    }

    fn request(
        binding: &QueryMemoryBinding,
        shared_wire_peak: usize,
        decode_peak: usize,
        split: ExchangeSplitBudget,
    ) -> Result<Self, ExchangeFundingUnavailable> {
        let decode_live_upper = shared_wire_peak
            .checked_add(decode_peak)
            .ok_or_else(invalid_wire_size)?;
        let split_stock = split.stock_bytes()?;
        let total = decode_live_upper
            .checked_add(split_stock)
            .ok_or_else(invalid_wire_size)?;
        Ok(Self {
            ready: Arc::new(request(binding, total)?),
            decode_peak: decode_peak as u64,
            decode_live_upper: decode_live_upper as u64,
            split,
        })
    }

    pub(crate) fn run<T>(
        self,
        body: impl FnOnce(ValueTypeStorageLifetime, &ReadyKernelMemory) -> Result<T, ExchangeFailure>,
    ) -> Result<(T, Option<ExchangeSplitFunding>), ExchangeFailure> {
        let backing = self.ready.backing_storage();
        let split = self.split.windows != 0;
        let (value, live) = run(
            &self.ready,
            self.decode_peak,
            split.then_some(self.decode_live_upper),
            || body(backing, &self.ready),
        )?;
        let continuation = split.then(|| ExchangeSplitFunding {
            ready: self.ready,
            retained_per_window: self.split.peak_bytes as u64,
            sizing_bytes: self.split.sizing_bytes as u64,
            dictionary_sizing: self.split.dictionary_sizing_overlap.is_some(),
            live_upper: live,
            remaining: self.split.windows,
        });
        Ok((value, continuation))
    }
}

/// The one driver building this Unit's mandatory contiguous output windows.
/// Dropping it returns unused stock, even while prior data backing is aliased.
#[derive(Debug)]
pub(crate) struct ExchangeSplitFunding {
    ready: Arc<ReadyKernelMemory>,
    retained_per_window: u64,
    sizing_bytes: u64,
    dictionary_sizing: bool,
    live_upper: u64,
    remaining: usize,
}

impl ExchangeSplitFunding {
    pub(super) fn for_decoded_carrier(
        mut self,
        has_dictionary: impl FnOnce() -> bool,
    ) -> Option<Self> {
        if self.dictionary_sizing && !has_dictionary() {
            self.sizing_bytes = 0;
        }
        (self.retained_per_window != 0 || self.sizing_bytes != 0).then_some(self)
    }

    /// The wire allocation and decode phase are finished. Keep the live
    /// decoded data and the stock already promised to the remaining windows.
    pub(in crate::runtime::exchange) fn release_decode_stock(&self) {
        let windows = self.retained_per_window * self.remaining as u64;
        self.ready
            .trim_continuation_stock(windows + self.sizing_bytes);
    }

    pub(crate) fn run<T>(
        &mut self,
        body: impl FnOnce() -> Result<T, ExecutionFailure>,
    ) -> Result<T, ExecutionFailure> {
        self.remaining = self.remaining.checked_sub(1).ok_or_else(|| {
            failure::contract("exchange output exceeded its prepaid split count").into_execution()
        })?;
        // The preceding phases can all retain backing into this one. This
        // cumulative envelope fits the checked grant made before custody.
        self.live_upper += self.retained_per_window;
        self.run_phase(self.retained_per_window + self.sizing_bytes, body)
    }

    /// A nonempty builder only sizes a whole input before accepting it.
    /// The sizing table is gone before the builder can grow its own tail.
    pub(crate) fn run_buffered_sizing(
        &self,
        body: &mut dyn FnMut() -> Result<(), ExecutionFailure>,
    ) -> Result<(), ExecutionFailure> {
        if self.sizing_bytes == 0 {
            return body();
        }
        self.run_phase(self.sizing_bytes, body)
    }

    fn run_phase<T>(
        &self,
        bytes: u64,
        body: impl FnOnce() -> Result<T, ExecutionFailure>,
    ) -> Result<T, ExecutionFailure> {
        run(&self.ready, bytes, Some(self.live_upper), || {
            body().map_err(ExchangeFailure::Execution)
        })
        .map(|(value, _)| value)
        .map_err(ExchangeFailure::into_execution)
    }
}

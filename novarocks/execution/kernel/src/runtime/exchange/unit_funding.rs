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
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
};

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

/// The receiver owns one funded ordered prefix per stream. Parallel streams
/// never borrow each other's stock.
#[derive(Debug, Default)]
pub(crate) struct ExchangeStreamFunding {
    state: Mutex<StreamFunds>,
}

#[derive(Debug, Default)]
struct StreamFunds {
    ready: Option<ReadyKernelMemory>,
    paid: u64,
    units: BTreeMap<u64, UnitFunds>,
    failure: Option<CapacityError>,
}

#[derive(Clone, Copy, Debug)]
struct UnitFunds {
    wire: u64,
    construction: u64,
    sizing_scratch: u64,
    refined_decode: Option<u64>,
    started: bool,
}

impl StreamFunds {
    fn required(&self) -> Result<u64, ExchangeFundingUnavailable> {
        let mut live = self
            .units
            .values()
            .try_fold(0u64, |total, unit| total.checked_add(unit.wire))
            .ok_or_else(invalid_wire_size)?;
        let mut peak = live;
        for unit in self.units.values() {
            // Pay every pending wire and provision the current Unit's whole
            // construction while earlier outputs can still be retained.
            live = live
                .checked_add(unit.construction)
                .ok_or_else(invalid_wire_size)?;
            peak = peak.max(live);
            // The source retires this wire and all row-sizing scratch before
            // it can claim the next Unit. Only output backing may survive.
            live -= unit.wire + unit.sizing_scratch;
        }
        Ok(peak)
    }

    fn ready(&self) -> &ReadyKernelMemory {
        self.ready
            .as_ref()
            .expect("published stream stock owns its original lane")
    }

    fn release_excess(&mut self) {
        if let (Some(ready), Ok(required)) = (&self.ready, self.required()) {
            let excess = self.paid.saturating_sub(required);
            let retained = ready.available_stock().saturating_sub(excess);
            self.paid -= ready.trim_continuation_stock(retained);
        }
        if self.units.is_empty() && self.paid == 0 {
            self.ready = None;
        }
    }
}

impl ExchangeStreamFunding {
    pub(crate) fn request_unit(
        self: &Arc<Self>,
        binding: &QueryMemoryBinding,
        sequence: u64,
        wire_bytes: u64,
        decode_peak: usize,
        split: ExchangeSplitBudget,
    ) -> Result<(ExchangeWireFunding, ExchangeConstructionFunding), ExchangeFundingUnavailable>
    {
        let wire_bytes = usize::try_from(wire_bytes).map_err(|_| invalid_wire_size())?;
        let (capacity, physical) = compact_wire_layout(wire_bytes)?;
        let construction = decode_peak
            .checked_add(split.stock_bytes()?)
            .ok_or_else(invalid_wire_size)?;
        let decode_live_upper = physical
            .checked_add(decode_peak)
            .ok_or_else(invalid_wire_size)?;
        // The original Unit's wire copy and driver decode use successive
        // scopes of the same lane. No reader depends on another Unit's writer.
        let ready = Arc::new(request(binding, 0)?);
        {
            let mut state = self.state.lock().expect("exchange stream funding lock");
            if let Some(failure) = &state.failure {
                return Err(ExchangeFundingUnavailable::Refused(failure.clone()));
            }
            assert!(
                state
                    .units
                    .insert(
                        sequence,
                        UnitFunds {
                            wire: physical as u64,
                            construction: construction as u64,
                            sizing_scratch: split.additional_sizing_stock() as u64,
                            refined_decode: None,
                            started: false,
                        }
                    )
                    .is_none(),
                "one unpublished prepared grant per Unit"
            );
            let prepare = |state: &mut StreamFunds| -> Result<(), ExchangeFundingUnavailable> {
                let required = state.required()?;
                if let Some(ready) = &state.ready {
                    let increment = required.saturating_sub(state.paid);
                    if increment != 0 {
                        ready
                            .grow_stock(increment)
                            .map_err(ExchangeFundingUnavailable::Refused)?;
                        state.paid += increment;
                    }
                } else {
                    let required_bytes =
                        usize::try_from(required).map_err(|_| invalid_wire_size())?;
                    state.ready = Some(request(binding, required_bytes)?);
                    state.paid = required;
                }
                state
                    .ready()
                    .move_stock_to(&ready, physical as u64)
                    .map_err(ExchangeFundingUnavailable::Refused)
            };
            if let Err(error) = prepare(&mut state) {
                state.units.remove(&sequence);
                state.release_excess();
                return Err(error);
            }
        }
        let prefix = Arc::new(PrefixUnitFunding {
            stream: Arc::clone(self),
            sequence,
            ready: Arc::clone(&ready),
            wire: physical as u64,
        });
        Ok((
            ExchangeWireFunding {
                ready: Arc::clone(&ready),
                wire_bytes,
                capacity,
                wire_peak: physical as u64,
                has_continuation: true,
                prefix: Some(Arc::clone(&prefix)),
            },
            ExchangeConstructionFunding {
                ready,
                decode_peak: decode_peak as u64,
                decode_live_upper: decode_live_upper as u64,
                split,
                prefix: Some(prefix),
            },
        ))
    }
}

/// The original Unit lane outlives its issuer. Only unused rights go back
/// to the stream, while live arrays retain exactly their original lane.
#[derive(Debug)]
struct PrefixUnitFunding {
    stream: Arc<ExchangeStreamFunding>,
    sequence: u64,
    ready: Arc<ReadyKernelMemory>,
    wire: u64,
}

impl PrefixUnitFunding {
    fn begin_decode(&self) -> Result<Option<u64>, CapacityError> {
        let mut state = self
            .stream
            .state
            .lock()
            .expect("exchange stream funding lock");
        if let Some(failure) = &state.failure {
            return Err(failure.clone());
        }
        let unit = state
            .units
            .get_mut(&self.sequence)
            .expect("the Unit owns its original construction stock");
        unit.started = true;
        let construction = unit.construction;
        let refined = unit.refined_decode;
        state.ready().move_stock_to(&self.ready, construction)?;
        Ok(refined)
    }

    fn return_wire(&self) -> Result<(), CapacityError> {
        let state = self
            .stream
            .state
            .lock()
            .expect("exchange stream funding lock");
        self.ready.move_stock_to(state.ready(), self.wire)
    }
}

/// Observing a copied prefix never prolongs the Unit's payload or stock.
pub(crate) struct ExchangeConstructionRefinement {
    stream: Arc<ExchangeStreamFunding>,
    sequence: u64,
    original_decode: u64,
}

impl ExchangeConstructionRefinement {
    pub(crate) fn use_aligned_view(self, decode_peak: usize) {
        let decode_peak = decode_peak as u64;
        let Some(reduction) = self.original_decode.checked_sub(decode_peak) else {
            return;
        };
        let mut state = self
            .stream
            .state
            .lock()
            .expect("exchange stream funding lock");
        let Some(unit) = state.units.get_mut(&self.sequence) else {
            return;
        };
        if unit.started || unit.refined_decode.is_some() {
            return;
        }
        unit.construction -= reduction + unit.sizing_scratch;
        unit.sizing_scratch = 0;
        unit.refined_decode = Some(decode_peak);
        state.release_excess();
    }
}

impl Drop for PrefixUnitFunding {
    fn drop(&mut self) {
        let mut state = self
            .stream
            .state
            .lock()
            .expect("exchange stream funding lock");
        match self.ready.return_free_stock_to(state.ready()) {
            Ok(retained) => state.paid -= retained,
            Err(error) => {
                state.failure.get_or_insert(error);
            }
        }
        state.units.remove(&self.sequence);
        state.release_excess();
    }
}

#[derive(Debug)]
pub(crate) struct ExchangeWireFunding {
    ready: Arc<ReadyKernelMemory>,
    wire_bytes: usize,
    capacity: usize,
    wire_peak: u64,
    has_continuation: bool,
    prefix: Option<Arc<PrefixUnitFunding>>,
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
            prefix: None,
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
                prefix: None,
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
    prefix: Option<Arc<PrefixUnitFunding>>,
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
                prefix: None,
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
            prefix: funding.prefix,
        })
    }

    pub(in crate::runtime::exchange) fn release_wire(self) -> Result<(), ExchangeFailure> {
        let prefix = self.prefix.clone();
        drop(self);
        if let Some(prefix) = prefix {
            prefix.return_wire().map_err(capacity_failure)?;
        }
        Ok(())
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        &self.bytes
    }

    pub(in crate::runtime::exchange) fn has_charged_backing(&self) -> bool {
        self.charged
    }

    pub(in crate::runtime::exchange) fn refunds_work_on_release(&self) -> bool {
        // A pooled wire returns stock to its own stream, which cannot fund
        // an unrelated ordinary Work request.
        self.charged && self.prefix.is_none()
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
    fn additional_sizing_stock(self) -> usize {
        self.sizing_bytes - self.dictionary_sizing_overlap.unwrap_or(0)
    }

    pub(in crate::runtime::exchange) fn stock_bytes(
        self,
    ) -> Result<usize, ExchangeFundingUnavailable> {
        self.peak_bytes
            .checked_mul(self.windows)
            .and_then(|retained| retained.checked_add(self.additional_sizing_stock()))
            .ok_or_else(invalid_wire_size)
    }
}

#[derive(Debug)]
pub(crate) struct ExchangeConstructionFunding {
    ready: Arc<ReadyKernelMemory>,
    decode_peak: u64,
    decode_live_upper: u64,
    split: ExchangeSplitBudget,
    prefix: Option<Arc<PrefixUnitFunding>>,
}

impl ExchangeConstructionFunding {
    pub(crate) fn refinement(&self) -> Option<ExchangeConstructionRefinement> {
        let prefix = self.prefix.as_ref()?;
        Some(ExchangeConstructionRefinement {
            stream: Arc::clone(&prefix.stream),
            sequence: prefix.sequence,
            original_decode: self.decode_peak,
        })
    }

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
            prefix: None,
        })
    }

    pub(crate) fn run<T>(
        self,
        body: impl FnOnce(ValueTypeStorageLifetime, &ReadyKernelMemory) -> Result<T, ExchangeFailure>,
    ) -> Result<(T, Option<ExchangeSplitFunding>), ExchangeFailure> {
        let mut decode_peak = self.decode_peak;
        let mut split = self.split;
        if let Some(prefix) = &self.prefix
            && let Some(aligned_peak) = prefix.begin_decode().map_err(capacity_failure)?
        {
            decode_peak = aligned_peak;
            split.sizing_bytes = 0;
            split.dictionary_sizing_overlap = None;
        }
        let backing = self.ready.backing_storage();
        let decode_live_upper = self.decode_live_upper - self.decode_peak + decode_peak;
        let (value, live) = run(
            &self.ready,
            decode_peak,
            (split.windows != 0 || self.prefix.is_some()).then_some(decode_live_upper),
            || body(backing, &self.ready),
        )?;
        let continuation = (split.windows != 0).then(|| ExchangeSplitFunding {
            ready: self.ready,
            retained_per_window: split.peak_bytes as u64,
            sizing_bytes: split.sizing_bytes as u64,
            dictionary_sizing: split.dictionary_sizing_overlap.is_some(),
            live_upper: live,
            remaining: split.windows,
            prefix: self.prefix,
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
    prefix: Option<Arc<PrefixUnitFunding>>,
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
        if self.prefix.is_none() {
            self.ready
                .trim_continuation_stock(windows + self.sizing_bytes);
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_memory::{AuthorityConfig, ExternalRef, MemoryAuthority};
    use novarocks_types::identity::{AttemptId, QueryExecutionId, QueryId};
    use std::num::NonZeroU64;

    #[test]
    fn stream_funds_retire_wire_before_the_next_unit_construction() {
        let limit = 376 * 1024;
        let authority = Arc::new(
            MemoryAuthority::new(AuthorityConfig::new(32 << 20, 16 << 20, 16 << 20)).unwrap(),
        );
        let work = authority
            .create_governed_work(ExternalRef::NONE, NonZeroU64::new(limit).unwrap())
            .unwrap();
        let execution =
            QueryExecutionId::new(QueryId::new(47, 8), AttemptId::new(1).unwrap()).unwrap();
        let binding = QueryMemoryBinding::try_new(execution, authority, work.clone()).unwrap();
        let stream = Arc::new(ExchangeStreamFunding::default());
        let wire_bytes = 80 * 1024;
        let decode_peak = 128 * 1024;
        let (first_wire, first_decode) = stream
            .request_unit(
                &binding,
                1,
                wire_bytes,
                decode_peak,
                ExchangeSplitBudget::default(),
            )
            .unwrap();
        let (second_wire, second_decode) = stream
            .request_unit(
                &binding,
                2,
                wire_bytes,
                decode_peak,
                ExchangeSplitBudget::default(),
            )
            .unwrap();
        let bytes = vec![0; wire_bytes as usize];
        let second = RetainedExchangeUnit::copy_from(&bytes, Some(second_wire)).unwrap();
        let first = RetainedExchangeUnit::copy_from(&bytes, Some(first_wire)).unwrap();
        let independent_funding =
            2 * (wire_bytes + ATTRIBUTION_TOKEN_BYTES as u64 + decode_peak as u64);
        assert!(independent_funding > limit);
        assert!(work.work_committed_bytes().unwrap() < limit);

        for (wire, decode) in [(first, first_decode), (second, second_decode)] {
            assert!(wire.accepts_decode_funding(Some(&decode)));
            let (_, split) = decode
                .run(|_, ready| {
                    assert_eq!(
                        ready.domain().snapshot().authorized,
                        wire_bytes + ATTRIBUTION_TOKEN_BYTES as u64 + decode_peak as u64
                    );
                    Ok(())
                })
                .unwrap();
            assert!(split.is_none());
            wire.release_wire().unwrap();
        }
        let settled = stream.state.lock().unwrap();
        assert!(settled.units.is_empty());
        assert_eq!(settled.paid, 0);
        assert!(settled.ready.is_none());
    }

    #[test]
    fn ordered_units_reuse_sizing_stock_while_all_output_can_stay_live() {
        let wire_bytes = 80 * 1024;
        let decode_peak = 128 * 1024;
        let split = ExchangeSplitBudget {
            peak_bytes: 1024,
            windows: 2,
            sizing_bytes: 96 * 1024,
            dictionary_sizing_overlap: Some(16 * 1024),
        };
        let retained = decode_peak + split.peak_bytes * split.windows;
        let scratch = split.additional_sizing_stock();
        let wire_backing = wire_bytes + ATTRIBUTION_TOKEN_BYTES;
        let prefix_peak = (2 * retained + wire_backing + scratch) as u64;
        let previous_peak = prefix_peak + scratch as u64;
        let limit = 464 * 1024;
        assert!(prefix_peak < limit && limit < previous_peak);

        let authority = Arc::new(
            MemoryAuthority::new(AuthorityConfig::new(32 << 20, 16 << 20, 16 << 20)).unwrap(),
        );
        let work = authority
            .create_governed_work(ExternalRef::NONE, NonZeroU64::new(limit).unwrap())
            .unwrap();
        let execution =
            QueryExecutionId::new(QueryId::new(47, 9), AttemptId::new(1).unwrap()).unwrap();
        let binding = QueryMemoryBinding::try_new(execution, authority, work.clone()).unwrap();
        let stream = Arc::new(ExchangeStreamFunding::default());
        let mut units = Vec::new();
        for sequence in 1..=2 {
            units.push(
                stream
                    .request_unit(&binding, sequence, wire_bytes as u64, decode_peak, split)
                    .unwrap(),
            );
        }
        assert_eq!(stream.state.lock().unwrap().paid, prefix_peak);

        let bytes = vec![0; wire_bytes];
        let units: Vec<_> = units
            .into_iter()
            .map(|(wire, decode)| {
                (
                    RetainedExchangeUnit::copy_from(&bytes, Some(wire)).unwrap(),
                    decode,
                )
            })
            .collect();
        for (wire, decode) in units {
            let (_, funding) = decode.run(|_, _| Ok(())).unwrap();
            wire.release_wire().unwrap();
            let mut funding = funding.unwrap();
            for _ in 0..2 {
                funding.run(|| Ok(())).unwrap();
            }
        }
        assert_eq!(stream.state.lock().unwrap().paid, 0);
    }
}

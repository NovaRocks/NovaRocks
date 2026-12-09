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

//! Task-owned funding capability and one synchronous Ready continuation.
//! Exchange callers provide the complete coexistence peak for the funded
//! operation. The actual backing can outlive its synchronous writer.
use crate::runtime::query_memory::QueryMemoryBinding;
use novarocks_memory::attribution::scope::AmbientStepObservation;
use novarocks_memory::{
    CapacityError, CoverageReceipt, FundingDomain, FundingScope, PooledFundingDomain,
    PooledFundingError, PrepaidMemoryError, RequestOutcome, ShortageReceipt, TeardownError,
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

/// Admission precedes the body. Pending and shortage retain their original
/// nominal receipts, and cannot run or replay the supplied continuation.
#[derive(Debug)]
pub enum KernelMemoryAdmission {
    MissingQueryMemory,
    Granted(ReadyKernelMemory),
    SettlementPending(CoverageReceipt),
    SharedShortage(ShortageReceipt),
    PoolPending,
    PooledRefused(PooledFundingError),
    Refused(CapacityError),
}

/// Requests the full coexistence peak for an exchange operation.
pub(crate) fn request_complete_operation(
    binding: Option<&QueryMemoryBinding>,
    actual_peak: usize,
) -> KernelMemoryAdmission {
    let Some(binding) = binding else {
        return KernelMemoryAdmission::MissingQueryMemory;
    };
    let Ok(bytes) = u64::try_from(actual_peak) else {
        return KernelMemoryAdmission::Refused(CapacityError::Invalid {
            detail: "complete kernel operation workset exceeds funding width",
        });
    };
    if let Some(owner) = binding.memory_scope() {
        return request_pooled_operation(owner, "KernelBacking", bytes);
    }
    let maintenance_budget = match binding.authority().settlement_page(1) {
        Ok(budget) => budget,
        Err(cause) => return KernelMemoryAdmission::Refused(cause),
    };
    match binding
        .authority()
        .request_domain_for_scope(binding.account(), bytes, maintenance_budget)
    {
        RequestOutcome::Granted(domain) => KernelMemoryAdmission::Granted(ReadyKernelMemory {
            domain: KernelFundingDomain::Legacy(domain),
            governed: binding.delivery_account().is_some(),
            stock_bytes: bytes,
            stopped: AtomicBool::new(false),
        }),
        RequestOutcome::SettlementPending(receipt) => {
            KernelMemoryAdmission::SettlementPending(receipt)
        }
        RequestOutcome::SharedShortage(receipt) => KernelMemoryAdmission::SharedShortage(receipt),
        RequestOutcome::Refused(cause) => KernelMemoryAdmission::Refused(cause),
    }
}

/// The caller supplies the original Task and names the backing consumer.
pub(crate) fn request_pooled_operation(
    scope: &novarocks_memory::MemoryScope,
    consumer: &'static str,
    bytes: u64,
) -> KernelMemoryAdmission {
    match PooledFundingDomain::open(scope, consumer, bytes) {
        Ok(domain) => KernelMemoryAdmission::Granted(ReadyKernelMemory {
            domain: KernelFundingDomain::Pool(domain),
            governed: true,
            stock_bytes: bytes,
            stopped: AtomicBool::new(false),
        }),
        Err(PooledFundingError::Credit(PrepaidMemoryError::PoolFull)) => {
            KernelMemoryAdmission::PoolPending
        }
        Err(error) => KernelMemoryAdmission::PooledRefused(error),
    }
}

#[derive(Clone, Debug)]
enum KernelFundingDomain {
    Legacy(FundingDomain),
    Pool(PooledFundingDomain),
}

fn invalid_pooled_backing(cause: PooledFundingError) -> CapacityError {
    let detail = match cause {
        PooledFundingError::UnfundedBacking { .. } => {
            "physical kernel backing exceeded its prepaid peak"
        }
        PooledFundingError::Coverage(_) => "prepaid kernel attribution is unavailable",
        PooledFundingError::Closed => "prepaid kernel backing is closed",
        PooledFundingError::WriterActive => "prepaid kernel backing has an active writer",
        PooledFundingError::Credit(_) => "prepared kernel backing lost its prepaid rights",
    };
    CapacityError::Invalid { detail }
}

/// Caller-owned fixed storage; no allocation, string formatting or fallible
/// callback is needed after a body error. The primary result stays with its
/// original owner; these secondary observations never replace that result.
#[derive(Debug, Default)]
pub struct KernelMemoryJournal {
    pub observation: AmbientStepObservation,
    pub settlement: Option<KernelMemorySettlement>,
    pub stopped: Option<Result<(), TeardownError>>,
}

#[derive(Debug)]
pub struct KernelMemorySettlement {
    pub accepted_live: u64,
    pub debt: u64,
    pub next_step: Result<(), CapacityError>,
}

#[derive(Debug)]
pub struct ReadyKernelMemory {
    domain: KernelFundingDomain,
    governed: bool,
    stock_bytes: u64,
    stopped: AtomicBool,
}

/// Keeps only the exact funding origin until the last real backing owner
/// exits. Refund is settled outside the allocator hook.
pub(crate) struct KernelBackingSettlement(KernelFundingDomain);

impl novarocks_type_contract::ValueTypeStorageHold for KernelBackingSettlement {}

impl Drop for KernelBackingSettlement {
    fn drop(&mut self) {
        novarocks_memory::attribution::binding::flush_current();
        match &self.0 {
            KernelFundingDomain::Legacy(domain) => {
                domain.trim_idle_to(0);
            }
            KernelFundingDomain::Pool(domain) => domain.trim_idle(),
        }
    }
}

struct SettleReady<'a> {
    funding: Option<FundingScope>,
    domain: &'a FundingDomain,
    journal: &'a mut KernelMemoryJournal,
    stopped: &'a AtomicBool,
}
impl Drop for SettleReady<'_> {
    fn drop(&mut self) {
        let funding = self.funding.take().expect("one active writer");
        // Complete the same synchronous writer after restoration/flush. This
        // stops this producer, not the query account or surviving allocations.
        let receipt = funding.finish();
        self.journal.settlement = Some(KernelMemorySettlement {
            accepted_live: receipt.accepted_live,
            debt: receipt.debt,
            next_step: receipt.next_step,
        });
        let stopped = self.domain.stop_producing();
        self.stopped.store(stopped.is_ok(), Ordering::Release);
        self.journal.stopped = Some(stopped);
    }
}
impl ReadyKernelMemory {
    /// Retained backing can settle its original funding on a later owner
    /// boundary, after the synchronous writer has stopped.
    pub(crate) fn backing_settlement(&self) -> KernelBackingSettlement {
        KernelBackingSettlement(self.domain.clone())
    }

    pub(crate) fn backing_storage(&self) -> novarocks_type_contract::ValueTypeStorageLifetime {
        novarocks_type_contract::ValueTypeStorageLifetime::held(Arc::new(self.backing_settlement()))
    }

    /// The existing LaneHandle policy is preserved: a failed observation entry
    /// still calls the body under its existing binding. Its exact coverage fact
    /// remains in the journal, and is not forged into a grant or Control cause.
    /// M02b's ONE wrapped allocator publishes tagged facts. Do not also call
    /// ScopeLease::record_allocation for those same physical blocks.
    /// This synchronous body must not return a future as a continuation: the
    /// observation is restored before return, and does not propagate to polls.
    /// Environment allocations below 512 bytes retain the original process-only
    /// policy. Explicit R1 allocations remain their own owner's responsibility.
    pub fn run<T>(
        &self,
        journal: &mut KernelMemoryJournal,
        body: impl FnOnce() -> T,
    ) -> Result<T, CapacityError> {
        *journal = KernelMemoryJournal::default();
        let domain = match &self.domain {
            KernelFundingDomain::Legacy(domain) => domain,
            KernelFundingDomain::Pool(domain) => {
                let turn = domain
                    .prepay(self.stock_bytes)
                    .map_err(invalid_pooled_backing)?;
                let result = turn.run(body).map_err(invalid_pooled_backing);
                drop(turn);
                let accounted = domain.seal().map_err(invalid_pooled_backing)?;
                self.stopped.store(true, Ordering::Release);
                journal.settlement = Some(KernelMemorySettlement {
                    accepted_live: accounted,
                    debt: 0,
                    next_step: Ok(()),
                });
                return result;
            }
        };
        let funding = domain.activate(self.stock_bytes)?;
        let guard = SettleReady {
            funding: Some(funding),
            domain,
            journal,
            stopped: &self.stopped,
        };
        let lane = domain.lane();
        let value = if self.governed {
            lane.try_run_funded(&mut guard.journal.observation, body)?
        } else {
            lane.run_observed(&mut guard.journal.observation, body)
        };
        drop(guard);
        Ok(value)
    }
}

impl Drop for ReadyKernelMemory {
    fn drop(&mut self) {
        if !*self.stopped.get_mut() {
            // The private Ready owner cannot expose a writer or ExternalBound.
            // Cancellation before run therefore returns unused real rights.
            match &self.domain {
                KernelFundingDomain::Legacy(domain) => domain
                    .stop_producing()
                    .expect("private Ready domain has no escaped active writer or external bound"),
                KernelFundingDomain::Pool(domain) => {
                    // Drop must be valid after the original body has unwound.
                    // The domain still retains and refunds the true backing.
                    let _ = domain.seal();
                }
            };
        }
    }
}

#[cfg(test)]
mod tests;

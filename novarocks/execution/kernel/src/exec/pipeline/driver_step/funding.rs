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

use super::super::step::{WaitFact, WaitReason};
use crate::runtime::node_memory::{
    DriverFundingRequest, FundingOperation, FundingRequest, FundingRequestFailure,
    FundingRequestStatus, MemoryNotification, MemoryWaitHolder, NodeMemory,
};
use crate::runtime::task::ExecutionResult;
use novarocks_memory::{MemoryAuthority, RecordVisitBudget};
use std::collections::VecDeque;
use std::sync::{Arc, Weak};

pub enum FundingPoll<A> {
    Ready(Result<A, FundingRequestFailure>),
    Pending(WaitFact),
}

struct PendingFunding {
    request: Weak<dyn DriverFundingRequest>,
    first_page_due: bool,
}

/// The driver borrows original requests and advances their pages outside Work.
pub(in crate::exec::pipeline) struct DriverFundingTurn {
    driver: Option<(u64, i32, Arc<NodeMemory>)>,
    requests: VecDeque<PendingFunding>,
}

impl DriverFundingTurn {
    pub(super) fn new() -> Self {
        Self {
            driver: None,
            requests: VecDeque::new(),
        }
    }

    pub(in crate::exec::pipeline) fn bind(
        &mut self,
        instance: u64,
        driver: i32,
        node: Arc<NodeMemory>,
    ) {
        self.driver = Some((instance, driver, node));
    }

    pub(in crate::exec::pipeline) fn node(&self) -> Option<&Arc<NodeMemory>> {
        self.driver.as_ref().map(|(_, _, node)| node)
    }

    pub(super) fn holder(&self, operator: usize) -> Option<MemoryWaitHolder> {
        self.driver
            .as_ref()
            .map(|(instance, driver, _)| MemoryWaitHolder::Operator {
                instance: *instance,
                driver: *driver,
                operator,
            })
    }

    pub(super) fn poll<O: FundingOperation>(
        &mut self,
        request: &FundingRequest<O>,
    ) -> Option<FundingPoll<O::Authorization>> {
        let notification = request.watch_result();
        let mut budget = request
            .original_work()
            .map(|_| RecordVisitBudget::new(MemoryAuthority::admission_visits()));
        let status = request.begin_driver_attempt(budget.as_mut());
        if let Some(result) = request.take_result() {
            return Some(FundingPoll::Ready(result));
        }
        if matches!(status, FundingRequestStatus::Withdrawn) {
            return None;
        }
        let candidate = request.driver_handle();
        if !self
            .requests
            .iter()
            .any(|old| Weak::ptr_eq(&old.request, &candidate))
        {
            self.requests.push_back(PendingFunding {
                request: candidate,
                first_page_due: budget.is_some(),
            });
        }
        Some(FundingPoll::Pending(memory_wait(notification)))
    }

    pub(in crate::exec::pipeline) fn has_pending(&self) -> bool {
        self.requests.iter().any(|entry| {
            entry.request.upgrade().is_some_and(|request| {
                !matches!(
                    request.status(),
                    FundingRequestStatus::Ready | FundingRequestStatus::Withdrawn
                )
            })
        })
    }

    fn page_budget(&self) -> ExecutionResult<RecordVisitBudget> {
        let pending = self
            .requests
            .iter()
            .filter(|entry| {
                entry.request.upgrade().is_some_and(|request| {
                    request.uses_legacy_ledger()
                        && !matches!(
                            request.status(),
                            FundingRequestStatus::Ready | FundingRequestStatus::Withdrawn
                        )
                })
            })
            .count();
        let node = self.node().expect("pending funding belongs to a node");
        let visits = node
            .funding_authority()
            .settlement_page(pending)
            .map_err(|cause| super::work_failure(cause.into()))?;
        Ok(RecordVisitBudget::new(visits))
    }

    pub(in crate::exec::pipeline) fn advance_first_pages(&mut self) -> ExecutionResult<()> {
        // Ready still holds an unconsumed result. Retirement must be able to
        // withdraw it until the original operator takes it from the request.
        self.requests.retain(|entry| {
            entry
                .request
                .upgrade()
                .is_some_and(|request| !matches!(request.status(), FundingRequestStatus::Withdrawn))
        });
        if !self.requests.iter().any(|entry| entry.first_page_due) {
            return Ok(());
        }
        let mut budget = self.page_budget()?;
        for entry in &mut self.requests {
            if !entry.first_page_due {
                continue;
            }
            entry.first_page_due = false;
            if let Some(request) = entry.request.upgrade() {
                request.advance_outside(Some(&mut budget));
            }
        }
        Ok(())
    }

    fn runnable_for(
        entry: &PendingFunding,
        operator: usize,
    ) -> Option<Arc<dyn DriverFundingRequest>> {
        let request = entry.request.upgrade()?;
        if entry.first_page_due
            || !matches!(request.holder(), MemoryWaitHolder::Operator { operator: index, .. } if index == operator)
        {
            return None;
        }
        let status = request.status();
        (!matches!(status, FundingRequestStatus::Ready) && status.is_runnable()).then_some(request)
    }

    pub(in crate::exec::pipeline) fn page_at(&self, operator: usize) -> bool {
        self.requests
            .iter()
            .any(|entry| Self::runnable_for(entry, operator).is_some())
    }

    pub(in crate::exec::pipeline) fn advance_page(
        &mut self,
        operator: usize,
    ) -> ExecutionResult<()> {
        let Some((index, request)) = self.requests.iter().enumerate().find_map(|(index, entry)| {
            Self::runnable_for(entry, operator).map(|request| (index, request))
        }) else {
            return Ok(());
        };
        let mut budget = request
            .uses_legacy_ledger()
            .then(|| self.page_budget())
            .transpose()?;
        request.advance_outside(budget.as_mut());
        self.requests.rotate_left(index + 1);
        Ok(())
    }

    /// Snapshot actual waits and detect continuations that race the snapshot.
    pub(in crate::exec::pipeline) fn add_waits(&self, waits: &mut Vec<WaitFact>) -> bool {
        let mut retry = false;
        for request in self
            .requests
            .iter()
            .filter_map(|entry| entry.request.upgrade())
        {
            match request.status() {
                FundingRequestStatus::Continue => retry = true,
                FundingRequestStatus::Waiting {
                    availability,
                    activity,
                    constraint,
                } => {
                    retry |= availability.is_ready()
                        || activity.as_ref().is_some_and(MemoryNotification::is_ready)
                        || constraint
                            .as_ref()
                            .is_some_and(MemoryNotification::is_ready);
                    waits.push(memory_wait(availability));
                    waits.extend(activity.into_iter().map(memory_wait));
                    waits.extend(constraint.into_iter().map(memory_wait));
                }
                FundingRequestStatus::Ready | FundingRequestStatus::Withdrawn => {}
            }
        }
        retry
    }

    pub(in crate::exec::pipeline) fn withdraw_through(&mut self, last_operator: usize) {
        self.requests.retain(|entry| {
            let Some(slot) = entry.request.upgrade() else {
                return false;
            };
            if matches!(slot.holder(), MemoryWaitHolder::Operator { operator, .. } if operator <= last_operator) {
                slot.withdraw();
                return false;
            }
            true
        });
    }
}

pub(in crate::exec::pipeline) fn memory_wait(notification: MemoryNotification) -> WaitFact {
    WaitFact {
        reason: WaitReason::Memory,
        observable: notification.observable,
        observed_generation: notification.observed_generation,
        deadline: None,
    }
}

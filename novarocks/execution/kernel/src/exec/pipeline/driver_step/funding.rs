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
use novarocks_memory::RecordVisitBudget;
use std::collections::VecDeque;
use std::sync::{Arc, Weak};

pub enum FundingPoll<A> {
    Ready(Result<A, FundingRequestFailure>),
    Pending(WaitFact),
}

/// First attempts and out-of-scope retries spend the same per-turn allowance.
/// Rotation gives the following request first access after budget exhaustion.
pub(in crate::exec::pipeline) struct DriverFundingTurn {
    driver: Option<(u64, i32, Arc<NodeMemory>)>,
    budget: RecordVisitBudget,
    requests: VecDeque<Weak<dyn DriverFundingRequest>>,
    deferred: bool,
}

impl DriverFundingTurn {
    pub(super) fn new(units: u32) -> Self {
        Self {
            driver: None,
            budget: RecordVisitBudget::new(units as usize),
            requests: VecDeque::new(),
            deferred: false,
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

    pub(super) fn begin(&mut self, units: u32) {
        self.budget = RecordVisitBudget::new(units as usize);
        self.deferred = false;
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
        let status = request.begin_driver_attempt(&mut self.budget);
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
            .any(|old| Weak::ptr_eq(old, &candidate))
        {
            self.requests.push_back(candidate);
            self.deferred = true;
        }
        Some(FundingPoll::Pending(memory_wait(notification)))
    }

    pub(in crate::exec::pipeline) fn deferred(&self) -> bool {
        self.deferred
    }

    pub(in crate::exec::pipeline) fn advance_outside(&mut self) {
        if let Some(node) = self.node() {
            node.publish();
        }
        for _ in 0..self.requests.len() {
            if self.budget.remaining() == 0 {
                break;
            }
            let request = self.requests.pop_front().expect("one slot per iteration");
            if let Some(slot) = request.upgrade()
                && !matches!(
                    slot.advance_outside(&mut self.budget),
                    FundingRequestStatus::Withdrawn,
                )
            {
                self.requests.push_back(request);
            }
        }
    }

    pub(in crate::exec::pipeline) fn needs_outside_turn(&self) -> bool {
        self.requests
            .iter()
            .filter_map(Weak::upgrade)
            .any(|request| match request.status() {
                FundingRequestStatus::Ready => false,
                other => other.is_runnable(),
            })
    }

    /// A runnable retry is work for another turn outside this scope.
    pub(in crate::exec::pipeline) fn add_waits(&self, waits: &mut Vec<WaitFact>) -> bool {
        let mut retry = false;
        for request in self.requests.iter().filter_map(Weak::upgrade) {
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
        self.requests.retain(|request| {
            let Some(slot) = request.upgrade() else {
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

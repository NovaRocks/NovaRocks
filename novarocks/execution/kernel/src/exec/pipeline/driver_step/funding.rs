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
use std::collections::VecDeque;
use std::sync::{Arc, Weak};

pub enum FundingPoll<A> {
    Ready(Result<A, FundingRequestFailure>),
    Pending(WaitFact),
}

/// The driver borrows original requests and retries outside Task memory scopes.
pub(in crate::exec::pipeline) struct DriverFundingTurn {
    driver: Option<(u64, i32, Arc<NodeMemory>)>,
    requests: VecDeque<Weak<dyn DriverFundingRequest>>,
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
        let status = request.begin_driver_attempt();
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
        }
        Some(FundingPoll::Pending(memory_wait(notification)))
    }

    pub(in crate::exec::pipeline) fn has_pending(&self) -> bool {
        self.requests.iter().any(|entry| {
            entry.upgrade().is_some_and(|request| {
                !matches!(
                    request.status(),
                    FundingRequestStatus::Ready | FundingRequestStatus::Withdrawn
                )
            })
        })
    }

    pub(in crate::exec::pipeline) fn prune(&mut self) {
        // A ready request stays until consumed or withdrawn by retirement.
        self.requests.retain(|entry| {
            entry
                .upgrade()
                .is_some_and(|request| !matches!(request.status(), FundingRequestStatus::Withdrawn))
        });
    }

    fn runnable_for(
        entry: &Weak<dyn DriverFundingRequest>,
        operator: usize,
    ) -> Option<Arc<dyn DriverFundingRequest>> {
        let request = entry.upgrade()?;
        if !matches!(request.holder(), MemoryWaitHolder::Operator { operator: index, .. } if index == operator)
        {
            return None;
        }
        let status = request.status();
        (!matches!(status, FundingRequestStatus::Ready) && status.is_runnable()).then_some(request)
    }

    pub(in crate::exec::pipeline) fn can_advance(&self, operator: usize) -> bool {
        self.requests
            .iter()
            .any(|entry| Self::runnable_for(entry, operator).is_some())
    }

    pub(in crate::exec::pipeline) fn advance_at(&mut self, operator: usize) {
        let Some((index, request)) = self.requests.iter().enumerate().find_map(|(index, entry)| {
            Self::runnable_for(entry, operator).map(|request| (index, request))
        }) else {
            return;
        };
        request.advance_outside();
        self.requests.rotate_left(index + 1);
    }

    /// Snapshot actual waits and detect continuations that race the snapshot.
    pub(in crate::exec::pipeline) fn add_waits(&self, waits: &mut Vec<WaitFact>) -> bool {
        let mut retry = false;
        for request in self.requests.iter().filter_map(|entry| entry.upgrade()) {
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
            let Some(slot) = entry.upgrade() else {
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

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
//! Readiness from backing already detached by an independently running owner.
//! This carries no capacity and makes no promises about arbitrary Work bytes.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use novarocks_memory::lane::LaneShards;

use super::observable::Observable;

#[derive(Default)]
pub(crate) struct WorkBackingRetirements {
    active: AtomicBool,
    state: Mutex<Retirements>,
}

#[derive(Default)]
struct Retirements {
    active: usize,
    waiting: Vec<Weak<Observable>>,
}

/// The exact Work retirement signal and its process-owned wake attribution.
/// This can accompany a physical buffer after its original driver exits.
#[derive(Clone)]
pub(crate) struct WorkBackingRetirementPublisher {
    retirements: Arc<WorkBackingRetirements>,
    service: Option<LaneShards>,
}

impl WorkBackingRetirementPublisher {
    pub(crate) fn new(
        retirements: Arc<WorkBackingRetirements>,
        service: Option<LaneShards>,
    ) -> Self {
        Self {
            retirements,
            service,
        }
    }

    pub(crate) fn begin(&self) -> WorkBackingRetirementObligation<'_> {
        self.retirements.begin(self.service.as_ref())
    }
}

impl WorkBackingRetirements {
    /// Call only once destruction no longer requires activity from the
    /// receiving driver. Keep the obligation through the actual settlement.
    pub(crate) fn begin<'a>(
        &'a self,
        service: Option<&'a LaneShards>,
    ) -> WorkBackingRetirementObligation<'a> {
        let mut state = self.state.lock().expect("Work retirement lock");
        state.active += 1;
        self.active.store(true, Ordering::Release);
        WorkBackingRetirementObligation {
            retirements: self,
            service,
        }
    }

    pub(crate) fn is_active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }

    /// Register and recheck under one lock. The driver already sampled its
    /// observable generation and can park without missing a concurrent free.
    pub(crate) fn wait(&self, observer: &Arc<Observable>) -> bool {
        let mut state = self.state.lock().expect("Work retirement lock");
        if state.active == 0 {
            return false;
        }
        let observer = Arc::downgrade(observer);
        state.waiting.retain(|entry| entry.strong_count() != 0);
        if !state.waiting.iter().any(|entry| entry.ptr_eq(&observer)) {
            state.waiting.push(observer);
        }
        true
    }
}

#[must_use]
pub(crate) struct WorkBackingRetirementObligation<'a> {
    retirements: &'a WorkBackingRetirements,
    service: Option<&'a LaneShards>,
}

impl Drop for WorkBackingRetirementObligation<'_> {
    fn drop(&mut self) {
        let waiting = {
            let mut state = self.retirements.state.lock().expect("Work retirement lock");
            state.active -= 1;
            if state.active == 0 {
                self.retirements.active.store(false, Ordering::Release);
            }
            std::mem::take(&mut state.waiting)
        };
        if waiting.is_empty() {
            return;
        }
        let notify = || {
            for observer in waiting.into_iter().filter_map(|entry| entry.upgrade()) {
                observer.notify_observers();
            }
        };
        match self.service {
            Some(service) => service.run_service(notify),
            None => notify(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_completed_retirement_wakes_the_actual_waiter_once() {
        let retirements = WorkBackingRetirements::default();
        let observer = Arc::new(Observable::new());
        let before = observer.generation();
        assert!(!retirements.wait(&observer));
        let first = retirements.begin(None);
        let second = retirements.begin(None);
        assert!(retirements.wait(&observer));
        assert!(retirements.wait(&observer));
        drop(first);
        assert_eq!(observer.generation(), before + 1);
        assert!(retirements.is_active());
        assert!(retirements.wait(&observer));
        drop(second);
        assert_eq!(observer.generation(), before + 2);
        assert!(!retirements.is_active());
        assert!(!retirements.wait(&observer));
    }
}

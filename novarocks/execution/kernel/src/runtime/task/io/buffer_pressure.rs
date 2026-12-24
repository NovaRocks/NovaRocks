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

//! Buffer occupancy gates a new publication. The Task restriction is a
//! separate intake gate, never a second charge for already retained bytes.

// Design: ADR-0365 (docs/adr/ADR-0365-pace-exchange-and-root-input-by-retained-bytes.md)
use super::RootInputReadinessNotifier;
use crate::runtime::{
    node_memory::{NodeMemory, TaskPoolWait},
    observable::{Observable, ObserverSubscription},
};
use novarocks_memory::MemoryTrackingContext;
use std::sync::Arc;

/// One soft byte threshold. The queue owns the only occupancy counter.
#[derive(Clone, Copy, Debug)]
pub struct BufferPressure {
    watermark: usize,
}

impl BufferPressure {
    pub const fn new(watermark: usize) -> Self {
        Self { watermark }
    }

    pub const fn watermark(self) -> usize {
        self.watermark
    }

    /// Once admitted, a batch can finish even if concurrent producers cross
    /// the threshold. Check again before starting the next batch or segment.
    pub const fn writable(self, retained: usize) -> bool {
        retained < self.watermark
    }

    pub const fn reopened(self, before: usize, after: usize) -> bool {
        !self.writable(before) && self.writable(after)
    }
}

/// Keep the Task's registration only while waiting for new input. The
/// asynchronous encoder can grow on a different thread from the driver.
#[must_use]
pub struct TaskInputWait {
    _subscription: ObserverSubscription,
    _wait: TaskPoolWait,
}

impl TaskInputWait {
    /// The receiver samples its own readiness generation before calling us.
    /// Forward recovery there without retaining the receiver or its input.
    pub fn register(
        node: &NodeMemory,
        task: &MemoryTrackingContext,
        readiness: RootInputReadinessNotifier,
    ) -> Option<Self> {
        Self::subscribe(node, task, move || readiness.notify())
    }

    /// Wake the driver through the signal it is already parked on.
    pub fn watch(
        node: &NodeMemory,
        task: &MemoryTrackingContext,
        readiness: &Arc<Observable>,
    ) -> Option<Self> {
        let readiness = Arc::clone(readiness);
        Self::subscribe(node, task, move || readiness.notify_observers())
    }

    fn subscribe(
        node: &NodeMemory,
        task: &MemoryTrackingContext,
        notify: impl Fn() + Send + Sync + 'static,
    ) -> Option<Self> {
        Self::attach(node.restrict_task(task)?, task, notify)
    }

    fn attach(
        wait: TaskPoolWait,
        task: &MemoryTrackingContext,
        notify: impl Fn() + Send + Sync + 'static,
    ) -> Option<Self> {
        let signal = wait.notification();
        let subscription = signal.observable.subscribe(Arc::new(notify));
        // Recovery before subscription is visible here. A later recovery
        // invalidates the generation already sampled by the receiver.
        task.is_task_restricted().then_some(Self {
            _subscription: subscription,
            _wait: wait,
        })
    }
}

#[cfg(test)]
mod tests;

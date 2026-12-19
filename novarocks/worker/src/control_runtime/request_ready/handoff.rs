// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! A pending original contributes once, only after a physical refusal.
//! The counter never grants a position or owns the job. It follows its
//! original across capacity wakes, even after the caller has gone away.

use super::ControlRequestReady;
use crate::control_runtime::host_executor::HostSubmitError;
use novarocks_control_runtime_core::fair_queue::FairQueueError;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::control_runtime) enum Source {
    HeaderRead,
    HeaderCleanup,
    ProcessRejection,
    Create,
    RejectedUpdate,
    Update,
}

#[derive(Default)]
pub(super) struct Pressure {
    header_read: Arc<AtomicUsize>,
    header_cleanup: Arc<AtomicUsize>,
    process_rejection: Arc<AtomicUsize>,
    create: Arc<AtomicUsize>,
    rejected_update: Arc<AtomicUsize>,
    update: Arc<AtomicUsize>,
}

impl ControlRequestReady {
    fn counter(&self, source: Source) -> &Arc<AtomicUsize> {
        let counts = &self.shared.pressure;
        match source {
            Source::HeaderRead => &counts.header_read,
            Source::HeaderCleanup => &counts.header_cleanup,
            Source::ProcessRejection => &counts.process_rejection,
            Source::Create => &counts.create,
            Source::RejectedUpdate => &counts.rejected_update,
            Source::Update => &counts.update,
        }
    }
    pub(in crate::control_runtime) fn blocked(&self, source: Source) -> bool {
        self.counter(source).load(Ordering::Acquire) != 0
    }
}

#[derive(Default)]
pub(in crate::control_runtime) struct HandoffWait(Option<Arc<AtomicUsize>>);
impl HandoffWait {
    pub(in crate::control_runtime) fn observe(
        &mut self,
        ready: &ControlRequestReady,
        source: Option<Source>,
        error: HostSubmitError,
    ) {
        let Some(source) = source.filter(|_| {
            matches!(
                error,
                HostSubmitError::Queue(FairQueueError::Full | FairQueueError::GroupFull)
            )
        }) else {
            self.clear();
            return;
        };
        let count = ready.counter(source);
        if self
            .0
            .as_ref()
            .is_some_and(|original| Arc::ptr_eq(original, count))
        {
            return;
        }
        self.clear();
        count.fetch_add(1, Ordering::Release);
        self.0 = Some(count.clone());
    }
    pub(in crate::control_runtime) fn clear(&mut self) {
        if let Some(count) = self.0.take() {
            count.fetch_sub(1, Ordering::Release);
        }
    }
}

impl Drop for HandoffWait {
    fn drop(&mut self) {
        self.clear();
    }
}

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

//! One coalesced ready hint per live role. A stale waker cannot name a new
//! mount because it keeps the original allocation and WorkId.
use super::*;
use std::{collections::VecDeque, sync::Mutex};

pub(super) struct ReadyQueue {
    queue: Mutex<VecDeque<Arc<PollWake>>>,
    changed: Arc<Notify>,
}
impl ReadyQueue {
    #[cfg(test)]
    pub(super) fn lock_is_available(&self) -> bool {
        self.queue.try_lock().is_ok()
    }
    pub(super) fn new(changed: Arc<Notify>) -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::default(),
            changed,
        })
    }
    pub(super) fn publish(&self, wake: &Arc<PollWake>) -> bool {
        if wake.queued.swap(true, Ordering::AcqRel) {
            return false;
        }
        self.queue.lock().unwrap().push_back(Arc::clone(wake));
        true
    }
    pub(super) fn pop(&self) -> Option<Arc<PollWake>> {
        let wake = self.queue.lock().unwrap().pop_front()?;
        // Wakes coalesced before this exchange belong to the imminent poll.
        wake.queued.swap(false, Ordering::AcqRel);
        Some(wake)
    }
    pub(super) fn is_empty(&self) -> bool {
        self.queue.lock().unwrap().is_empty()
    }
    pub(super) fn notify(&self) {
        self.changed.notify_one();
    }
}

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

//! Read-only publication of the Worker process's own admission transitions.

use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum WorkerServingState {
    Starting,
    Running,
    StoppingBeforeReady,
    Draining,
}

impl WorkerServingState {
    pub const fn started(self) -> bool {
        matches!(self, Self::Running | Self::Draining)
    }

    pub const fn is_draining(self) -> bool {
        matches!(self, Self::StoppingBeforeReady | Self::Draining)
    }
}

/// One observation for the Worker process; only that process owner publishes.
#[derive(Debug)]
pub struct WorkerDrainState {
    state: AtomicU8,
}

impl Default for WorkerDrainState {
    fn default() -> Self {
        Self::new()
    }
}

impl WorkerDrainState {
    /// A standalone Worker whose application composition is already complete.
    pub fn new() -> Self {
        Self::with_state(WorkerServingState::Running)
    }

    pub(crate) fn with_state(state: WorkerServingState) -> Self {
        Self {
            state: AtomicU8::new(state as u8),
        }
    }

    pub fn snapshot(&self) -> WorkerServingState {
        match self.state.load(Ordering::Acquire) {
            value if value == WorkerServingState::Starting as u8 => WorkerServingState::Starting,
            value if value == WorkerServingState::Running as u8 => WorkerServingState::Running,
            value if value == WorkerServingState::StoppingBeforeReady as u8 => {
                WorkerServingState::StoppingBeforeReady
            }
            value if value == WorkerServingState::Draining as u8 => WorkerServingState::Draining,
            _ => unreachable!("Worker serving state is only written by its owner"),
        }
    }

    pub(crate) fn publish_ready(&self) -> bool {
        self.state
            .compare_exchange(
                WorkerServingState::Starting as u8,
                WorkerServingState::Running as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    pub(crate) fn publish_drain(&self) {
        let _ = self
            .state
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                if current == WorkerServingState::Starting as u8 {
                    Some(WorkerServingState::StoppingBeforeReady as u8)
                } else if current == WorkerServingState::Running as u8 {
                    Some(WorkerServingState::Draining as u8)
                } else {
                    None
                }
            });
    }

    pub fn is_draining(&self) -> bool {
        self.snapshot().is_draining()
    }
}

#[cfg(test)]
mod tests {
    use super::{WorkerDrainState, WorkerServingState};

    #[test]
    fn drain_before_ready_cannot_publish_running() {
        let state = WorkerDrainState::with_state(WorkerServingState::Starting);
        assert!(!state.is_draining());
        state.publish_drain();
        assert_eq!(state.snapshot(), WorkerServingState::StoppingBeforeReady);
        assert!(!state.publish_ready());
        state.publish_drain();
        assert_eq!(state.snapshot(), WorkerServingState::StoppingBeforeReady);
    }

    #[test]
    fn drain_preserves_successful_startup() {
        let state = WorkerDrainState::with_state(WorkerServingState::Starting);
        assert!(state.publish_ready());
        assert!(!state.publish_ready());
        assert_eq!(state.snapshot(), WorkerServingState::Running);
        state.publish_drain();
        state.publish_drain();
        assert_eq!(state.snapshot(), WorkerServingState::Draining);
        assert!(!state.publish_ready());
    }
}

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

use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum WorkerServingState {
    Starting,
    Running,
    /// The process has announced shutdown and still accepts and finishes work.
    ShuttingDown,
    StoppingBeforeReady,
    Draining,
}

impl WorkerServingState {
    pub const fn started(self) -> bool {
        matches!(self, Self::Running | Self::ShuttingDown | Self::Draining)
    }

    pub const fn accepts_work(self) -> bool {
        matches!(self, Self::Running | Self::ShuttingDown)
    }

    /// Whether observers must stop placing new work on this process.
    pub const fn announces_shutdown(self) -> bool {
        matches!(self, Self::ShuttingDown) || self.is_draining()
    }

    pub const fn is_draining(self) -> bool {
        matches!(self, Self::StoppingBeforeReady | Self::Draining)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShutdownAnnouncement {
    Announced,
    AlreadyAnnounced,
    NotReady,
}

/// Announces a graceful shutdown. It cannot close admission or stop work.
#[derive(Clone, Debug)]
pub struct WorkerShutdownHandle(pub(crate) Arc<WorkerDrainState>);

impl WorkerShutdownHandle {
    pub fn announce(&self) -> ShutdownAnnouncement {
        self.0.publish_shutdown()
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
            value if value == WorkerServingState::ShuttingDown as u8 => {
                WorkerServingState::ShuttingDown
            }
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

    fn publish_shutdown(&self) -> ShutdownAnnouncement {
        match self.state.compare_exchange(
            WorkerServingState::Running as u8,
            WorkerServingState::ShuttingDown as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => ShutdownAnnouncement::Announced,
            Err(state)
                if state == WorkerServingState::ShuttingDown as u8
                    || state == WorkerServingState::Draining as u8 =>
            {
                ShutdownAnnouncement::AlreadyAnnounced
            }
            Err(_) => ShutdownAnnouncement::NotReady,
        }
    }

    pub(crate) fn publish_drain(&self) {
        let _ = self
            .state
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                if current == WorkerServingState::Starting as u8 {
                    Some(WorkerServingState::StoppingBeforeReady as u8)
                } else if current == WorkerServingState::Running as u8
                    || current == WorkerServingState::ShuttingDown as u8
                {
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
    use super::{ShutdownAnnouncement, WorkerDrainState, WorkerServingState};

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

    #[test]
    fn shutdown_is_announced_once_and_only_leads_to_draining() {
        use ShutdownAnnouncement::{AlreadyAnnounced, Announced, NotReady};
        let state = WorkerDrainState::with_state(WorkerServingState::Starting);
        assert_eq!(state.publish_shutdown(), NotReady);
        assert_eq!(state.snapshot(), WorkerServingState::Starting);
        assert!(state.publish_ready());

        assert_eq!(state.publish_shutdown(), Announced);
        assert_eq!(state.publish_shutdown(), AlreadyAnnounced);
        let announced = state.snapshot();
        assert_eq!(announced, WorkerServingState::ShuttingDown);
        assert!(announced.started() && announced.accepts_work());
        assert!(announced.announces_shutdown() && !announced.is_draining());
        assert!(!state.publish_ready());

        state.publish_drain();
        assert_eq!(state.publish_shutdown(), AlreadyAnnounced);
        let draining = state.snapshot();
        assert_eq!(draining, WorkerServingState::Draining);
        assert!(!draining.accepts_work() && draining.announces_shutdown());

        let stopped = WorkerDrainState::with_state(WorkerServingState::Starting);
        stopped.publish_drain();
        assert_eq!(stopped.publish_shutdown(), NotReady);
        assert_eq!(stopped.snapshot(), WorkerServingState::StoppingBeforeReady);
    }
}

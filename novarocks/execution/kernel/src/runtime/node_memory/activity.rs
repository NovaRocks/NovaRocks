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

use super::{MemoryDrainProgress, MemoryWaitHolder, NodeMemory};
use novarocks_memory::{Account, AccountId};
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MemoryActivityState {
    Prepared,
    Queued,
    Running,
    Waiting,
    Exiting,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReleaseDependency {
    InputEdge { receiver: usize, rows: usize },
    RootWorkspace { producer: usize },
    SourceContinuation { source: usize },
    HostRetainedInput { operation: u64 },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MemoryActivity {
    pub holder: MemoryWaitHolder,
    pub work: AccountId,
    pub state: MemoryActivityState,
    pub dependency: Vec<ReleaseDependency>,
    pub progress: MemoryDrainProgress,
}

pub(super) struct ActivityRecord {
    pub(super) work: Account,
    pub(super) current: Mutex<MemoryActivity>,
}

/// Observation follows the original holder's lifetime. It has no authority
/// to retire Work, release funds, or declare a pressure constraint satisfied.
pub struct MemoryActivityObservation {
    pub(super) id: u64,
    pub(super) node: Arc<NodeMemory>,
    pub(super) data: Arc<ActivityRecord>,
}

impl MemoryActivityObservation {
    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    pub fn set_state(&self, state: MemoryActivityState) {
        self.data
            .current
            .lock()
            .expect("memory activity lock")
            .state = state;
    }

    pub fn observe_progress(
        &self,
        dependency: Vec<ReleaseDependency>,
        progress: MemoryDrainProgress,
    ) {
        let mut activity = self.data.current.lock().expect("memory activity lock");
        activity.dependency = dependency;
        activity.progress = progress;
    }
}

impl Drop for MemoryActivityObservation {
    fn drop(&mut self) {
        self.node
            .activities
            .lock()
            .expect("memory activity registry lock")
            .remove(&self.id);
    }
}

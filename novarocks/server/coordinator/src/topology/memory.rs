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

//! Continuous membership for memory reads. Placement excludes draining
//! workers, so its revision cannot identify exits from this set.

use std::collections::BTreeMap;

use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::RuntimeEndpoint;
use tokio::sync::watch;

use super::{CoordinatorNodeManager, NodeVersionStatus, Registration, WorkerNodeState};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct MemoryMember {
    pub(crate) membership: (u64, u64),
    pub(crate) process_id: WorkerProcessId,
    pub(crate) endpoint: RuntimeEndpoint,
    pub(crate) state: WorkerNodeState,
}

impl Registration {
    pub(super) fn refresh_memory_membership(&mut self) {
        let Some(process) = &mut self.process else {
            return;
        };
        if process.version_status == NodeVersionStatus::Match
            && matches!(
                process.node_state(),
                WorkerNodeState::Active | WorkerNodeState::Draining
            )
        {
            process.memory_joined.get_or_insert(self.sequence);
        } else {
            process.memory_joined = None;
        }
    }

    pub(super) fn memory_member(&self) -> Option<MemoryMember> {
        let process = self.process.as_ref()?;
        Some(MemoryMember {
            membership: (self.id, process.memory_joined?),
            process_id: process.descriptor.process_id(),
            endpoint: process.descriptor.control_endpoint().clone(),
            state: process.node_state(),
        })
    }
}

impl CoordinatorNodeManager {
    pub(crate) fn subscribe_memory_changes(&self) -> watch::Receiver<()> {
        self.memory_changes.subscribe()
    }

    pub(crate) fn memory_members(&self) -> BTreeMap<WorkerProcessId, MemoryMember> {
        self.with_current_state(|state, _| {
            if self.stop.borrow().is_some() || state.terminal_error.is_some() {
                return BTreeMap::new();
            }
            state
                .registrations
                .values()
                .filter_map(Registration::memory_member)
                .map(|member| (member.process_id, member))
                .collect()
        })
    }

    /// Validate the identities used for a pending decision. A continuous
    /// transition into drain keeps the same identity and the same readings.
    pub(crate) fn memory_members_current(
        &self,
        members: &BTreeMap<WorkerProcessId, MemoryMember>,
    ) -> bool {
        self.with_current_state(|state, _| {
            self.stop.borrow().is_none()
                && state.terminal_error.is_none()
                && members.iter().all(|(id, expected)| {
                    state
                        .registrations
                        .get(expected.endpoint.rpc_endpoint())
                        .and_then(Registration::memory_member)
                        .is_some_and(|actual| {
                            actual.process_id == *id && actual.membership == expected.membership
                        })
                })
        })
    }
}

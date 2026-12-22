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

//! Membership observations for the original backend processes.

#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "The logical execution writer will own the membership watch at cutover."
    )
)]

use novarocks_attempt::input::{ExecutorFact, MembershipObservation, MembershipView};
use novarocks_coordination_types::{AttemptRequestToken, MonotonicClock};
use novarocks_execution_types::{NodeExecutionRef, RuntimeEndpoint};
use novarocks_query::api::{
    WorkerProcessObservation, WorkerProcessObservationBinding, WorkerProcessObservationPort,
    WorkerProcessObservationService, WorkerTopologyError,
};
use std::{future::pending, sync::Arc};
use tokio::sync::watch;

#[derive(Clone)]
pub(crate) struct FrozenMember {
    pub(crate) node_execution: NodeExecutionRef,
    pub(crate) endpoint: RuntimeEndpoint,
    pub(crate) observation: Option<Arc<dyn WorkerProcessObservationBinding>>,
}

impl FrozenMember {
    pub(crate) fn observe(
        &self,
        port: &dyn WorkerProcessObservationPort,
    ) -> Result<WorkerProcessObservation, WorkerTopologyError> {
        match &self.observation {
            Some(binding) => binding.observe(),
            None => port.observe_process_at_endpoint(
                self.node_execution.worker_process_id(),
                &self.endpoint,
            ),
        }
    }
}

pub(crate) struct Members {
    port: WorkerProcessObservationService,
    frozen: Arc<[FrozenMember]>,
    changes: Option<watch::Receiver<u64>>,
    // Retain typed observation failures independently of the passive evidence.
    errors: Vec<(NodeExecutionRef, WorkerTopologyError)>,
    sample_error: Option<(AttemptRequestToken, NodeExecutionRef, WorkerTopologyError)>,
}

impl Members {
    pub(crate) fn subscribe(
        port: WorkerProcessObservationService,
        frozen: Arc<[FrozenMember]>,
    ) -> (Self, MembershipView) {
        // Subscribe first. A replacement during the initial read will either
        // be visible in that read or still be pending on the same receiver.
        let mut changes = port.subscribe_process_changes();
        let revision = *changes.borrow_and_update();
        let mut members = Self {
            port,
            frozen,
            changes: Some(changes),
            errors: Vec::new(),
            sample_error: None,
        };
        let initial = members.snapshot(revision);
        (members, initial)
    }

    fn snapshot(&mut self, revision: u64) -> MembershipView {
        self.errors.clear();
        let processes = self
            .frozen
            .iter()
            .map(|member| {
                let observation = member.observe(self.port.as_ref()).unwrap_or_else(|error| {
                    self.errors.push((member.node_execution, error));
                    WorkerProcessObservation::Unobservable
                });
                (
                    member.node_execution,
                    project(member.node_execution, observation),
                )
            })
            .collect();
        MembershipView {
            revision,
            processes,
        }
    }

    pub(crate) async fn changed(&mut self) -> MembershipView {
        if let Some(changes) = &mut self.changes {
            if changes.changed().await.is_ok() {
                let revision = *changes.borrow_and_update();
                return self.snapshot(revision);
            }
            // Ports without a change service return a closed receiver. Keep
            // exact process sampling available without a permanently ready arm.
            self.changes = None;
        }
        pending().await
    }

    pub(crate) fn read(
        &mut self,
        request: AttemptRequestToken,
        node_execution: NodeExecutionRef,
        clock: &dyn MonotonicClock,
    ) -> ExecutorFact {
        let index = self
            .frozen
            .binary_search_by_key(&node_execution, |member| member.node_execution)
            .expect("process request belongs to the frozen manifest");
        let observed = self.frozen[index].observe(self.port.as_ref());
        let sampled_at = clock.now();
        let observation = match observed {
            Ok(value) => project(node_execution, value),
            Err(error) => {
                self.sample_error = Some((request, node_execution, error));
                MembershipObservation::Unobserved
            }
        };
        ExecutorFact::ProcessSnapshot {
            request,
            node_execution,
            sampled_at,
            observation,
        }
    }
}

fn project(node: NodeExecutionRef, value: WorkerProcessObservation) -> MembershipObservation {
    match value {
        WorkerProcessObservation::Current => MembershipObservation::ExactOriginal,
        WorkerProcessObservation::Replaced { current_process }
            if current_process != node.worker_process_id() =>
        {
            MembershipObservation::ExactReplacement(current_process)
        }
        _ => MembershipObservation::Unobserved,
    }
}

#[cfg(test)]
mod tests;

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

//! Correlated process reads against the original frozen manifest.

use crate::control_runtime::membership::FrozenMember;
use novarocks_attempt::input::{ExecutorFact, MembershipObservation};
use novarocks_control_runtime::actor_turn::Clock;
use novarocks_coordination_types::{AttemptRequestToken, MonotonicInstant};
use novarocks_execution_types::NodeExecutionRef;
use novarocks_query::api::{
    WorkerProcessObservation, WorkerProcessObservationService, WorkerTopologyError,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

pub(crate) struct AttemptProcessObserver {
    source: WorkerProcessObservationService,
    members: Arc<[FrozenMember]>,
    clock: Arc<dyn Clock>,
    error: Mutex<Option<(AttemptRequestToken, NodeExecutionRef, WorkerTopologyError)>>,
}

#[derive(Debug)]
pub(super) struct ForeignProcessObservation;

impl AttemptProcessObserver {
    pub(crate) fn new(
        source: WorkerProcessObservationService,
        members: Arc<[FrozenMember]>,
        clock: Arc<dyn Clock>,
    ) -> Self {
        assert!(
            members
                .windows(2)
                .all(|pair| pair[0].node_execution < pair[1].node_execution)
        );
        Self {
            source,
            members,
            clock,
            error: Mutex::new(None),
        }
    }

    pub(super) fn read(
        &self,
        request: AttemptRequestToken,
        node_execution: NodeExecutionRef,
    ) -> Result<ExecutorFact, ForeignProcessObservation> {
        let member = self
            .members
            .binary_search_by_key(&node_execution, |member| member.node_execution)
            .map_err(|_| ForeignProcessObservation)?;
        let original = node_execution.worker_process_id();
        let result = self.members[member].observe(self.source.as_ref());
        let sampled_at = MonotonicInstant::from_origin(Duration::from_nanos(self.clock.now().0));
        let observation = match result {
            Ok(WorkerProcessObservation::Current) => MembershipObservation::ExactOriginal,
            Ok(WorkerProcessObservation::Replaced { current_process })
                if current_process != original =>
            {
                MembershipObservation::ExactReplacement(current_process)
            }
            Ok(_) => MembershipObservation::Unobserved,
            Err(error) => {
                *self.error.lock().unwrap() = Some((request, node_execution, error));
                MembershipObservation::Unobserved
            }
        };
        Ok(ExecutorFact::ProcessSnapshot {
            request,
            node_execution,
            sampled_at,
            observation,
        })
    }
}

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

//! Coordinator-only cluster memory policy. Worker readings never reserve,
//! refund, or authorize allocations.

mod manager;
mod policy;
mod telemetry;
mod view;

use crate::rpc::transport::MemoryInfoError;
pub(crate) use manager::{Manager, Subscription};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_coordination::topology::{CoordinatorNodeManager, MemoryMember};
use novarocks_execution_types::QueryId;
use novarocks_query::{
    coordination::{
        LogicalExecutionRuntimeRegistryHandle as OriginalRegistry, MemoryCandidate, MemoryEnd,
        MemoryEndObservation, MemoryRequest,
    },
    execution_error::ClusterMemoryFailure,
    sql::session::ClusterMemoryLimits,
};
use novarocks_rpc_codec::memory_info::MemoryInfo;
use policy::{Decision, Originals, Wait};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};
#[cfg(novarocks_dev_controls)]
pub(crate) use telemetry::observe_conclusion;
pub(crate) use telemetry::{Metrics, Telemetry};
use view::{Balance, ClusterMemoryView};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum LowMemoryKillerPolicy {
    TotalReservation,
    #[default]
    TotalReservationOnBlockedNodes,
}

struct Arbitration {
    registry: OriginalRegistry,
    limits: ClusterMemoryLimits,
    policy: LowMemoryKillerPolicy,
    telemetry: Telemetry,
    target: Option<(QueryId, MemoryEndObservation)>,
}

struct Round<'a> {
    stopped: &'a tokio::sync::watch::Receiver<bool>,
    registry: &'a OriginalRegistry,
    limits: ClusterMemoryLimits,
    topology: &'a CoordinatorNodeManager,
    members: &'a BTreeMap<WorkerProcessId, MemoryMember>,
    telemetry: &'a mut Telemetry,
}

impl Originals for Round<'_> {
    type Observation = MemoryEndObservation;
    fn open(&mut self, stage: policy::Stage, scores: &view::Scores) -> Vec<MemoryCandidate> {
        let candidates = self.registry.memory_candidates(self.limits);
        #[cfg(novarocks_dev_controls)]
        self.telemetry.candidates(stage, scores, &candidates);
        #[cfg(not(novarocks_dev_controls))]
        let _ = (stage, scores);
        candidates
    }
    fn submit(
        &mut self,
        candidate: MemoryCandidate,
        reason: ClusterMemoryFailure,
        balance: Balance,
    ) -> Option<MemoryEndObservation> {
        let outcome = self.registry.request_memory_failure(candidate, reason, || {
            !*self.stopped.borrow() && self.topology.memory_members_current(self.members)
        });
        self.telemetry
            .submission(candidate, reason, balance, &outcome);
        match outcome {
            MemoryRequest::Requested(end) => Some(end),
            MemoryRequest::Failed { error, recorded } => {
                tracing::warn!(query=%candidate.query,?reason,?error,?recorded,"Cluster memory cancellation failed");
                None
            }
            _ => None,
        }
    }
}

impl Arbitration {
    fn new(
        registry: OriginalRegistry,
        limits: ClusterMemoryLimits,
        policy: LowMemoryKillerPolicy,
        telemetry: Telemetry,
    ) -> Self {
        Self {
            registry,
            limits,
            policy,
            telemetry,
            target: None,
        }
    }

    fn run(
        &mut self,
        topology: &CoordinatorNodeManager,
        members: &BTreeMap<WorkerProcessId, MemoryMember>,
        view: &ClusterMemoryView,
        fresh: &BTreeSet<WorkerProcessId>,
        now: Instant,
        stopped: &tokio::sync::watch::Receiver<bool>,
    ) {
        self.telemetry.begin(view, fresh, now, self.policy);
        if let Some((query, observation)) = &self.target {
            let end = observation.get();
            let state = policy::previous(end, view.positive_last_balance(*query), now);
            self.telemetry.wait(*query, end, state);
            if !matches!(state, Wait::Pending | Wait::Positive) {
                self.target = None;
            }
        }
        let scores = view.scores(fresh);
        let mut round = Round {
            stopped,
            registry: &self.registry,
            limits: self.limits,
            topology,
            members,
            telemetry: &mut self.telemetry,
        };
        let decision = policy::arbitrate(&scores, self.policy, self.target.is_some(), &mut round);
        self.telemetry.finish(&decision, self.target.is_some());
        if let Decision::Pressure(query, end) = decision {
            self.target = Some((query, end));
        }
    }
}

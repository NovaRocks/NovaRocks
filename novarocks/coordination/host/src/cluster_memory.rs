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
mod view;

use crate::{
    execution::{
        LogicalExecutionRuntimeRegistryHandle as OriginalRegistry, MemoryCandidate, MemoryEnd,
        MemoryEndObservation, MemoryRequest,
    },
    memory::ClusterMemoryLimits,
    topology::{CoordinatorNodeManager, MemoryMember},
};
pub use manager::{Change, Manager, Subscription};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_coordination_types::ClusterMemoryFailure;
use novarocks_execution_types::{QueryId, RuntimeEndpoint};
use policy::Originals;
pub use policy::{Decision, Stage, Wait};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    time::Instant,
};
pub use view::{Balance, ClusterMemoryView, Node, Sample, Scores};

/// A complete worker reading. Only a successful current result contributes
/// to new interventions. The last success remains available to subscribers.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MemoryInfo {
    pub process_id: WorkerProcessId,
    pub capacity_bytes: u64,
    pub accounted_bytes: i64,
    pub residual_bytes: i64,
    pub balances: BTreeMap<QueryId, i64>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MemoryInfoError {
    Timeout,
    Rejected(String),
    Transport(String),
    Invalid(String),
}

impl fmt::Display for MemoryInfoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Timeout => f.write_str("worker memory request reached its original deadline"),
            Self::Rejected(reason) => write!(f, "worker memory request rejected: {reason}"),
            Self::Transport(reason) => write!(f, "worker memory transport failed: {reason}"),
            Self::Invalid(reason) => write!(f, "invalid worker memory report: {reason}"),
        }
    }
}

impl std::error::Error for MemoryInfoError {}

pub trait MemoryReader: Clone + Send + Sync + 'static {
    fn read(
        &self,
        endpoint: &RuntimeEndpoint,
        process_id: WorkerProcessId,
        deadline: Instant,
    ) -> impl Future<Output = Result<MemoryInfo, MemoryInfoError>> + Send;
}

/// Observe the actual policy traversal. Metrics never select candidates.
pub trait RoundObserver: Send + 'static {
    #[cfg(novarocks_dev_controls)]
    fn observing(&self) -> bool;
    #[cfg(novarocks_dev_controls)]
    fn observe_probes(&mut self);
    #[cfg(novarocks_dev_controls)]
    fn end_probes(&mut self);
    #[cfg(novarocks_dev_controls)]
    fn probe_participants(&self, tokens: &[String]) -> bool;
    #[cfg(novarocks_dev_controls)]
    fn unresolved(&mut self) -> bool;
    #[cfg(novarocks_dev_controls)]
    fn time_us(&self, at: Instant) -> u64;
    #[cfg(novarocks_dev_controls)]
    fn finish_probes(&mut self, facts: serde_json::Value);

    fn begin(
        &mut self,
        view: &ClusterMemoryView,
        fresh: &BTreeSet<WorkerProcessId>,
        now: Instant,
        policy: LowMemoryKillerPolicy,
    );
    #[cfg(novarocks_dev_controls)]
    fn candidates(&mut self, stage: Stage, scores: &Scores, candidates: &[MemoryCandidate]);
    fn submission(
        &mut self,
        candidate: MemoryCandidate,
        reason: ClusterMemoryFailure,
        balance: Balance,
        outcome: &MemoryRequest,
    );
    fn wait(&mut self, query: QueryId, end: Option<MemoryEnd>, state: Wait);
    fn finish(&mut self, decision: &Decision<MemoryEndObservation>, waiting: bool);
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum LowMemoryKillerPolicy {
    TotalReservation,
    #[default]
    TotalReservationOnBlockedNodes,
}

struct Arbitration<T> {
    registry: OriginalRegistry,
    limits: ClusterMemoryLimits,
    policy: LowMemoryKillerPolicy,
    telemetry: T,
    target: Option<(QueryId, MemoryEndObservation)>,
}

struct Round<'a> {
    stopped: &'a tokio::sync::watch::Receiver<bool>,
    registry: &'a OriginalRegistry,
    limits: ClusterMemoryLimits,
    topology: &'a CoordinatorNodeManager,
    members: &'a BTreeMap<WorkerProcessId, MemoryMember>,
    telemetry: &'a mut dyn RoundObserver,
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

impl<T: RoundObserver> Arbitration<T> {
    fn new(
        registry: OriginalRegistry,
        limits: ClusterMemoryLimits,
        policy: LowMemoryKillerPolicy,
        telemetry: T,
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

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

//! Redacted original graph and Task observations used by query detail readers.

use super::execution_info::StatementObservationBacking;
use super::{StatementStageState, StatementTaskAcceptance};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::{
    ExchangeEdgeId, FinalTaskInfo, OperatorPosition, OperatorStats, OperatorTimes, PlanNodeId,
    RuntimeEndpoint, SafeDetail, TaskExecutionCounters, TaskFinalCounters, TaskIdentity,
    TaskStatus,
};
use novarocks_execution_types::{QueryExecutionId, StageId};
use novarocks_sql::compiler::PlanDisplay;
use std::{
    collections::{BTreeMap, btree_map::Entry},
    sync::Arc,
};

/// Immutable graph projection created from the original installed plan.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatementDetailPlan {
    pub stages: Box<[StatementDetailStagePlan]>,
    pub edges: Box<[StatementDetailEdge]>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatementDetailStagePlan {
    pub stage: StageId,
    pub nodes: Box<[StatementDetailPlanNode]>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StatementDetailEdge {
    pub id: ExchangeEdgeId,
    pub source: StageId,
    pub target: StageId,
    pub target_node: PlanNodeId,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatementDetailPlanNode {
    pub id: PlanNodeId,
    pub kind: StatementDetailPlanNodeKind,
    pub relation: Option<Box<str>>,
    pub inputs: Box<[StatementDetailPlanInput]>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StatementDetailPlanNodeKind {
    Scan,
    MulticastSink,
    PartitionedJoin,
    RemoteSource,
    Other(&'static str),
}

impl StatementDetailPlanNodeKind {
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Scan => "scan",
            Self::MulticastSink => "multicastSink",
            Self::PartitionedJoin => "partitionedJoin",
            Self::RemoteSource => "remoteSource",
            Self::Other(name) => name,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StatementDetailPlanInput {
    pub role: &'static str,
    pub node: PlanNodeId,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatementDetailMissingReason {
    Pending,
    Lost,
    Truncated,
    StorageUnavailable,
    Unavailable,
    /// Two Tasks describe different operators at one position.
    Conflicting,
}

impl StatementDetailMissingReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Lost => "lost",
            Self::Truncated => "truncated",
            Self::StorageUnavailable => "storageUnavailable",
            Self::Unavailable => "unavailable",
            Self::Conflicting => "conflicting",
        }
    }
}

/// An omitted operator value never represents a measured zero.
#[derive(Clone, Debug)]
pub enum StatementDetailOperators {
    Available(Arc<FinalTaskInfo>),
    Missing(StatementDetailMissingReason),
}

/// A worker as this execution placed Tasks on it. A later process of the same
/// node is another worker.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatementDetailWorker {
    pub process: WorkerProcessId,
    pub node_id: Box<str>,
    pub data_endpoint: RuntimeEndpoint,
}

/// One operator at one position, added up over instances. A count nobody
/// reported adds nothing.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OperatorTotal {
    pub position: OperatorPosition,
    /// The node number within the fragment.
    pub plan_node_id: i32,
    pub operator: SafeDetail,
    pub instances: u64,
    pub input_rows: u64,
    pub input_bytes: u64,
    pub output_rows: u64,
    pub output_bytes: u64,
    pub times: OperatorTimes,
}

impl OperatorTotal {
    /// `None` for work that no operator of a pipeline did.
    pub fn new(stats: &OperatorStats) -> Option<Self> {
        Some(Self {
            position: stats.position()?,
            plan_node_id: stats.plan_node_id(),
            operator: stats.operator().clone(),
            instances: stats.instances().unwrap_or_default(),
            input_rows: stats.input_rows().unwrap_or_default(),
            input_bytes: stats.input_bytes().unwrap_or_default(),
            output_rows: stats.output_rows().unwrap_or_default(),
            output_bytes: stats.output_bytes().unwrap_or_default(),
            times: stats.times().unwrap_or_default(),
        })
    }

    fn add(&mut self, other: &Self) -> Result<(), StatementDetailMissingReason> {
        if (self.plan_node_id, &self.operator) != (other.plan_node_id, &other.operator) {
            return Err(StatementDetailMissingReason::Conflicting);
        }
        self.instances = self.instances.saturating_add(other.instances);
        self.input_rows = self.input_rows.saturating_add(other.input_rows);
        self.input_bytes = self.input_bytes.saturating_add(other.input_bytes);
        self.output_rows = self.output_rows.saturating_add(other.output_rows);
        self.output_bytes = self.output_bytes.saturating_add(other.output_bytes);
        self.times = self.times.plus(other.times);
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct StatementDetailTask {
    pub identity: TaskIdentity,
    /// The instance index in its stage, as in `<query>.<stage>.<partition>.0`.
    pub partition: u32,
    pub acceptance: Option<StatementTaskAcceptance>,
    pub status: Option<Arc<TaskStatus>>,
    pub final_counters: Option<TaskFinalCounters>,
    pub operators: StatementDetailOperators,
}

#[derive(Clone, Debug)]
pub struct StatementDetailStage {
    pub id: StageId,
    /// The plan fragment, before the statement's stage offset.
    pub fragment: u32,
    /// The public stage number. It continues over successive executions that
    /// produce the output; a stage of any other execution has its native id.
    pub output_number: u32,
    pub state: Option<StatementStageState>,
    pub counters: TaskExecutionCounters,
    /// The largest sum its Tasks were seen to hold together.
    pub peak_user_memory_bytes: u64,
    pub tasks: Box<[StatementDetailTask]>,
    pub upstream: Box<[StageId]>,
}

impl StatementDetailStage {
    /// The reported operators by position. One contradiction makes every sum
    /// of the stage unreliable, so none is returned then.
    pub fn operators(&self) -> Result<Vec<OperatorTotal>, StatementDetailMissingReason> {
        let mut totals = BTreeMap::<OperatorPosition, OperatorTotal>::new();
        for task in &self.tasks {
            let StatementDetailOperators::Available(info) = &task.operators else {
                continue;
            };
            for total in info.operator_stats().iter().filter_map(OperatorTotal::new) {
                match totals.entry(total.position) {
                    Entry::Vacant(entry) => {
                        entry.insert(total);
                    }
                    Entry::Occupied(mut entry) => entry.get_mut().add(&total)?,
                }
            }
        }
        Ok(totals.into_values().collect())
    }
}

#[derive(Clone, Debug)]
pub struct StatementDetailAttempt {
    pub execution: QueryExecutionId,
    pub root: StageId,
    /// This is the statement's current output.
    pub output: bool,
    /// The public number of the root stage. Set for every execution registered as
    /// output, including the ones already replaced.
    pub output_base: Option<u32>,
    pub analyzed: bool,
    pub stages: Box<[StatementDetailStage]>,
    pub plan: Result<Arc<StatementDetailPlan>, StatementDetailMissingReason>,
    /// Read fragments by `StatementDetailStage::fragment` and render them with
    /// `output_base`.
    pub display: Result<PlanDisplay, StatementDetailMissingReason>,
    /// Retained with `display`, in the order of the process ids.
    pub workers: Arc<[StatementDetailWorker]>,
    /// Still growing while the execution runs. Read it once per answer.
    pub scans: Option<Arc<novarocks_coordination::split::observation::ScanObservation>>,
    pub(super) _retention: Option<StatementObservationBacking>,
}

impl StatementDetailAttempt {
    pub fn worker(&self, process: WorkerProcessId) -> Option<&StatementDetailWorker> {
        self.workers
            .binary_search_by_key(&process, |worker| worker.process)
            .ok()
            .map(|index| &self.workers[index])
    }
}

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
use novarocks_execution_types::{
    ExchangeEdgeId, FinalTaskInfo, PlanNodeId, TaskExecutionCounters, TaskFinalCounters,
    TaskIdentity, TaskStatus,
};
use novarocks_execution_types::{QueryExecutionId, StageId};
use novarocks_sql::compiler::PlanDisplay;
use std::sync::Arc;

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
}

impl StatementDetailMissingReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Lost => "lost",
            Self::Truncated => "truncated",
            Self::StorageUnavailable => "storageUnavailable",
            Self::Unavailable => "unavailable",
        }
    }
}

/// An omitted operator value never represents a measured zero.
#[derive(Clone, Debug)]
pub enum StatementDetailOperators {
    Available(Arc<FinalTaskInfo>),
    Missing(StatementDetailMissingReason),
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
    pub tasks: Box<[StatementDetailTask]>,
    pub upstream: Box<[StageId]>,
}

#[derive(Clone, Debug)]
pub struct StatementDetailAttempt {
    pub execution: QueryExecutionId,
    pub root: StageId,
    /// This is the statement's current output.
    pub output: bool,
    /// The public number of fragment 0. Set for every execution registered as
    /// output, including the ones already replaced.
    pub output_base: Option<u32>,
    pub analyzed: bool,
    pub stages: Box<[StatementDetailStage]>,
    pub plan: Result<Arc<StatementDetailPlan>, StatementDetailMissingReason>,
    /// Read fragments by `StatementDetailStage::fragment` and render them with
    /// `output_base`.
    pub display: Result<PlanDisplay, StatementDetailMissingReason>,
    pub(super) _retention: Option<StatementObservationBacking>,
}

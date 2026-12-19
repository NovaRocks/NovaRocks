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

//! Frozen protocol projection; executable packages and rich payloads stay with
//! their original host records. This module cannot encode or decode a package.

use crate::config::{CoordinationBudgets, FrozenTransportLimits, TaskUpdateRetryPolicy};
use crate::ids::IdSeed;
use crate::input::AttemptSourceId;
use novarocks_cluster_types::UniqueId;
use novarocks_coordination_types::{AttemptActivation, MonotonicInstant};
use novarocks_execution_types::descriptor::FragmentNodeId;
use novarocks_execution_types::{
    ExchangeDeliveryRequirement, ExchangeEdgeId, NodeExecutionRef, PlanNodeId, TaskIdentity,
};
use novarocks_execution_types::{StageId, TaskId};
use novarocks_result_types::PerKind;
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

/// Opaque original host resource identity. Copying this reference retains no
/// bytes, permits or captures and cannot create a second resource author.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct PayloadRef(pub NonZeroU64);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FrozenCreation {
    pub resource: PayloadRef,
    pub size: OperationSize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FrozenTask {
    pub identity: TaskIdentity,
    pub node_execution: NodeExecutionRef,
    pub task_key: UniqueId,
    pub fragment_id: u32,
    pub split_plan_nodes: Box<[PlanNodeId]>,
    /// Ordered Create inputs, before any UpdateTask operation. The original
    /// host retains the payloads; the attempt only needs the issued ranges.
    pub initial_splits: Box<[(PlanNodeId, novarocks_execution_types::SplitOffer)]>,
    pub creation: FrozenCreation,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FrozenExchangeEdge {
    pub edge: ExchangeEdgeId,
    pub producer_stage: StageId,
    pub consumer_stage: StageId,
    pub destination_node: FragmentNodeId,
    pub delivery: ExchangeDeliveryRequirement,
    pub producers: Box<[TaskIdentity]>,
    pub destinations: Box<[TaskIdentity]>,
}

#[derive(Clone, Debug)]
pub struct FrozenTaskGraph {
    pub root: TaskIdentity,
    pub tasks: BTreeMap<TaskId, FrozenTask>,
    pub stages: BTreeMap<StageId, Box<[TaskIdentity]>>,
    pub edges: BTreeMap<ExchangeEdgeId, FrozenExchangeEdge>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FrozenHeader {
    pub material: PayloadRef,
    pub has_runtime_filter: bool,
    pub size: OperationSize,
}

#[derive(Clone, Debug)]
pub struct FrozenAttemptPlan {
    pub graph: FrozenTaskGraph,
    pub writers: BTreeSet<TaskIdentity>,
    /// Independent obligations per summary kind; never collapse their union.
    pub summary_sources: PerKind<BTreeSet<TaskIdentity>>,
    /// Frozen original binding material, resolved only by the host executor.
    pub headers: BTreeMap<NodeExecutionRef, FrozenHeader>,
    pub wait_caps: novarocks_execution_types::OperationWaitCaps,
    pub max_error_duration: std::time::Duration,
    pub statement_deadline: Option<MonotonicInstant>,
    pub coordination: CoordinationBudgets,
    pub transport: FrozenTransportLimits,
    pub retry: TaskUpdateRetryPolicy,
    pub pumps: Box<[(PayloadRef, crate::effect::PumpKind)]>,
    /// Successful drain waits for the original split pump when its completion
    /// is part of the caller's result obligations.
    pub require_split_completion: bool,
    /// The original result consumer needs a terminal status for each Task.
    pub require_all_task_terminals: bool,
}

#[derive(Debug)]
pub struct AttemptStart {
    pub activation: AttemptActivation,
    pub plan: FrozenAttemptPlan,
    pub ids: IdSeed,
    pub initial_now: MonotonicInstant,
    pub sources: AttemptSources,
    /// Whether the original host registered a development root observer.
    pub observe_dev_root: bool,
    /// Whether the original host collects the final lifecycle RF rollup.
    pub observe_lifecycle_diagnostics: bool,
}

/// Fixed roles from the original actor registration. These identities and
/// mailbox geometry are metadata, with no admission or access authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AttemptSources {
    pub actor: AttemptSourceId,
    /// Exact logical owner producer, independent of the attempt actor identity.
    pub owner: AttemptSourceId,
    pub publication: AttemptSourceId,
    pub process: AttemptSourceId,
    pub backend_source: AttemptSourceId,
    pub transport: AttemptSourceId,
    pub subscription: AttemptSourceId,
    pub observation: AttemptSourceId,
    pub membership: AttemptSourceId,
    pub mailbox: [usize; 4],
}

/// The codec includes the enclosing repeated/optional field prefix in each size.
/// Only the outer response limit field is charged once per request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OperationSize {
    pub request: usize,
    pub reply: usize,
}

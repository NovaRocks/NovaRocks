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

use std::num::NonZeroUsize;
use std::sync::Arc;

use crate::exec::fragment::program::FragmentContractVersion;
use crate::runtime::endpoint::TaskDestination;
use crate::runtime::query_options::QueryOptions;
use novarocks_cluster_types::UniqueId;
use novarocks_execution_types::{ExchangeTopology, InboundExchangeIndex, QueryId};

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct TaskKey(UniqueId);

impl TaskKey {
    pub const fn new(value: UniqueId) -> Self {
        Self(value)
    }

    pub const fn get(self) -> UniqueId {
        self.0
    }
}

/// The frozen inbound roster every exchange input of this Task is built from.
#[derive(Clone, Debug)]
pub struct ExchangeInputAssignments(Arc<InboundExchangeIndex>);

impl ExchangeInputAssignments {
    pub fn new(inbound: Arc<InboundExchangeIndex>) -> Self {
        Self(inbound)
    }

    pub fn inbound(&self) -> &Arc<InboundExchangeIndex> {
        &self.0
    }
}

impl Default for ExchangeInputAssignments {
    fn default() -> Self {
        let topology = ExchangeTopology::try_new(Vec::new(), Vec::new())
            .expect("a topology without edges is valid");
        Self(Arc::clone(topology.inbound_index()))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskSinkAssignment {
    None,
    StreamDestinations { destinations: Vec<TaskDestination> },
    DestinationGroups { groups: Vec<Vec<TaskDestination>> },
}

#[derive(Clone, Debug, PartialEq)]
pub struct TaskRuntimeOptions {
    query_options: QueryOptions,
}

impl TaskRuntimeOptions {
    pub fn new(query_options: QueryOptions) -> Self {
        Self { query_options }
    }

    pub fn query_options(&self) -> &QueryOptions {
        &self.query_options
    }
}

#[derive(Debug)]
pub struct TaskInstanceSpec {
    contract_version: FragmentContractVersion,
    query_id: QueryId,
    task_key: TaskKey,
    exchange_inputs: ExchangeInputAssignments,
    sink_assignment: TaskSinkAssignment,
    runtime_options: TaskRuntimeOptions,
    pipeline_dop: NonZeroUsize,
}

impl TaskInstanceSpec {
    pub fn new(
        contract_version: FragmentContractVersion,
        query_id: QueryId,
        task_key: TaskKey,
        exchange_inputs: ExchangeInputAssignments,
        sink_assignment: TaskSinkAssignment,
        runtime_options: TaskRuntimeOptions,
        pipeline_dop: NonZeroUsize,
    ) -> Self {
        Self {
            contract_version,
            query_id,
            task_key,
            exchange_inputs,
            sink_assignment,
            runtime_options,
            pipeline_dop,
        }
    }

    pub const fn contract_version(&self) -> FragmentContractVersion {
        self.contract_version
    }

    pub const fn query_id(&self) -> QueryId {
        self.query_id
    }

    pub const fn task_key(&self) -> TaskKey {
        self.task_key
    }

    pub const fn exchange_inputs(&self) -> &ExchangeInputAssignments {
        &self.exchange_inputs
    }

    pub const fn sink_assignment(&self) -> &TaskSinkAssignment {
        &self.sink_assignment
    }

    pub const fn runtime_options(&self) -> &TaskRuntimeOptions {
        &self.runtime_options
    }

    pub const fn pipeline_dop(&self) -> NonZeroUsize {
        self.pipeline_dop
    }
}

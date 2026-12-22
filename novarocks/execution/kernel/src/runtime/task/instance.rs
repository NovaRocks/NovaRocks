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

use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use crate::exec::fragment::program::{FragmentContractVersion, FragmentNodeId};
use crate::runtime::endpoint::TaskDestination;
use crate::runtime::query_options::QueryOptions;
use novarocks_cluster_types::UniqueId;
use novarocks_execution_types::QueryId;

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

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExchangeInputAssignment {
    sender_count: NonZeroUsize,
    source_roster: Option<std::sync::Arc<[novarocks_execution_types::ExchangeSource]>>,
}

impl ExchangeInputAssignment {
    pub const fn new(sender_count: NonZeroUsize) -> Self {
        Self {
            sender_count,
            source_roster: None,
        }
    }

    pub const fn sender_count(&self) -> NonZeroUsize {
        self.sender_count
    }

    pub fn with_source_roster(
        mut self,
        sources: std::sync::Arc<[novarocks_execution_types::ExchangeSource]>,
    ) -> Self {
        self.source_roster = Some(sources);
        self
    }

    pub(crate) fn source_roster(
        &self,
    ) -> Option<&std::sync::Arc<[novarocks_execution_types::ExchangeSource]>> {
        self.source_roster.as_ref()
    }
}

#[derive(Clone, Debug, Default)]
pub struct ExchangeInputAssignments(BTreeMap<FragmentNodeId, ExchangeInputAssignment>);

impl ExchangeInputAssignments {
    pub fn new(assignments: BTreeMap<FragmentNodeId, ExchangeInputAssignment>) -> Self {
        Self(assignments)
    }

    pub fn get(&self, node_id: &FragmentNodeId) -> Option<&ExchangeInputAssignment> {
        self.0.get(node_id)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&FragmentNodeId, &ExchangeInputAssignment)> {
        self.0.iter()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn len(&self) -> usize {
        self.0.len()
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
    typed_result_sink: bool,
}

impl TaskRuntimeOptions {
    pub fn new(query_options: QueryOptions, typed_result_sink: bool) -> Self {
        Self {
            query_options,
            typed_result_sink,
        }
    }

    pub fn query_options(&self) -> &QueryOptions {
        &self.query_options
    }

    pub const fn typed_result_sink(&self) -> bool {
        self.typed_result_sink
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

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

//! Borrowed projections for the install encoder. The statement alone can
//! attach encoded contributions to the attempt that produced this view.
use super::facts::{RuntimeFilterChannelFacts, RuntimeFilterDeploymentBindingFacts};
use crate::placement::SchedulingPlan;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::{QueryExecutionId, RuntimeEndpoint};

#[derive(Clone, Copy)]
pub struct RuntimeFilterDeploymentFactsView<'a> {
    pub channels: &'a [RuntimeFilterChannelFacts],
    pub bindings: &'a [RuntimeFilterDeploymentBindingFacts],
    pub schedule: &'a SchedulingPlan,
}

#[derive(Clone)]
pub struct RuntimeFilterScheduledView<'a> {
    pub execution_id: QueryExecutionId,
    pub scheduled_backend_ids: Vec<usize>,
    pub frozen_live_backend_ids: Vec<usize>,
    pub frozen_live_backends: Vec<RuntimeFilterWorkerTopologyEntry>,
    pub deployment_facts: RuntimeFilterDeploymentFactsView<'a>,
}

/// One backend of the frozen live topology, addressed by its round-local
/// scheduling ordinal. Runtime-filter deployment turns these into participants.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RuntimeFilterWorkerTopologyEntry {
    pub worker_index: usize,
    pub endpoint: RuntimeEndpoint,
    pub process_id: WorkerProcessId,
}

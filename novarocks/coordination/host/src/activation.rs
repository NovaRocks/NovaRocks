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

//! Freeze the original attempt and assign payload identities before dispatch.
use crate::{
    creation::{GraphError, PricedTaskCreation},
    graph::{CreationPrices, TaskGraph},
    header::{AttemptCreationHeaderMaterial, CreationHeaderMaterialPreparation},
};
use novarocks_attempt::{
    config::{FrozenTransportLimits, TaskUpdateRetryPolicy},
    ids::IdSeed,
    start::{AttemptStart, FrozenAttemptPlan, PayloadRef},
};
use novarocks_coordination_types::{
    AttemptActivation, AttemptActivationIdentity, AttemptLifecyclePolicy, MonotonicInstant,
};
use novarocks_execution_types::TaskIdentity;
use novarocks_result_types::PerKind;
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    sync::Arc,
    time::Duration,
};
pub struct AttemptPlanPolicy {
    pub retry: TaskUpdateRetryPolicy,
    pub wait_caps: novarocks_execution_types::OperationWaitCaps,
    pub max_error_duration: Duration,
    pub statement_deadline: Option<MonotonicInstant>,
}

pub struct AttemptActivationInputs {
    pub identity: AttemptActivationIdentity,
    pub ids: IdSeed,
    pub initial_now: MonotonicInstant,
    pub lifecycle: AttemptLifecyclePolicy,
    pub observe_dev_root: bool,
    pub observe_lifecycle_diagnostics: bool,
}

pub struct ActivationManifest {
    pub graph: TaskGraph,
    pub prices: CreationPrices,
    pub transport: FrozenTransportLimits,
    pub writers: BTreeSet<TaskIdentity>,
    pub summary_sources: PerKind<BTreeSet<TaskIdentity>>,
    pub require_all_task_terminals: bool,
}

pub struct BoundAttempt {
    pub start: AttemptStart,
    pub creations: BTreeMap<PayloadRef, PricedTaskCreation>,
    pub creation_header: Arc<AttemptCreationHeaderMaterial>,
}

impl ActivationManifest {
    pub fn bind(
        self,
        creation_header: &mut CreationHeaderMaterialPreparation,
        activation: AttemptActivationInputs,
        policy: AttemptPlanPolicy,
        dynamic_filters: Option<PayloadRef>,
        next_payload: &mut NonZeroU64,
    ) -> Result<BoundAttempt, GraphError> {
        let Self {
            graph,
            prices,
            transport,
            writers,
            summary_sources,
            require_all_task_terminals,
        } = self;
        let identity = activation.identity;
        if identity.execution() != graph.execution_id() {
            return Err(GraphError::Schedule(
                "attempt projection differs from the original bound manifest".into(),
            ));
        }
        let mut next = *next_payload;
        let (graph, creations) = graph.bind_payloads(&mut next, prices)?;
        let (creation_header_material, creation_header) =
            creation_header.take_material(&mut next)?;
        let creation_header = Arc::new(creation_header);
        let start = AttemptStart {
            activation: AttemptActivation {
                identity,
                policy: activation.lifecycle,
            },
            plan: FrozenAttemptPlan {
                graph,
                writers,
                summary_sources,
                headers: creation_header_material,
                transport,
                retry: policy.retry,
                dynamic_filters,
                require_all_task_terminals,
                wait_caps: policy.wait_caps,
                statement_deadline: policy.statement_deadline,
                max_error_duration: policy.max_error_duration,
            },
            ids: activation.ids,
            initial_now: activation.initial_now,
            observe_dev_root: activation.observe_dev_root,
            observe_lifecycle_diagnostics: activation.observe_lifecycle_diagnostics,
        };
        *next_payload = next;
        Ok(BoundAttempt {
            start,
            creations,
            creation_header,
        })
    }
}

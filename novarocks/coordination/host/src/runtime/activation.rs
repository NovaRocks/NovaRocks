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

//! The activation job deposits the only copy used by the writer or takeover.
use super::{
    release::{ReleaseInputs, ResourceExit},
    writer::splits::SplitSupply,
};
use crate::runtime::ports::*;
use crate::{
    closing::ClosingRoster,
    diagnostics::{
        collector::{Collector, CollectorInput},
        rollup::RuntimeFilterTerminalRollupSnapshot,
    },
    filters::DynamicFilters,
    members::Members,
    send::{FrozenSendRequests, SendPayloads},
};
use novarocks_attempt::{Core, input::MembershipView};
use novarocks_coordination_types::MonotonicInstant;
use novarocks_execution_types::{NodeExecutionRef, NodeExecutionTiming, OperationWaitCaps};
use novarocks_logical_execution::input::BackendFact;
use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tokio::sync::{mpsc::UnboundedSender, oneshot};
#[derive(Clone, Copy)]
pub struct ActivationRequest {
    pub wait_caps: OperationWaitCaps,
    pub max_error_duration: Duration,
    pub task_info_update_interval: Duration,
    pub statement_deadline: Option<MonotonicInstant>,
}

impl ActivationRequest {
    /// The same inputs give the header and every close the same retention.
    pub fn timing(&self) -> NodeExecutionTiming {
        NodeExecutionTiming {
            protocol_retention: self.wait_caps.protocol_retention(self.max_error_duration),
            task_info_update_interval: self.task_info_update_interval,
        }
    }
}

/// The inbox carries a notification only. A failed writer cannot drop the
/// one copy of a projection that the supervisor needs for release.
pub struct ActivationSlot<A: Bindings> {
    #[cfg(all(feature = "test-support", novarocks_dev_controls))]
    pub header: OnceLock<Arc<crate::send::job::HeaderPause>>,
    #[cfg(feature = "test-support")]
    pub probe: crate::runtime::supervision::probe::Probe,
    pub request: ActivationRequest,
    /// Set once the statement registered this attempt. It outlives a failed
    /// activation and a failed writer, so release can always conclude the rows.
    pub details: OnceLock<A::Statement>,
    material: Mutex<Option<ActivatedMaterial<A>>>,
    result: Mutex<Option<BackendFact>>,
    pub release: Arc<tokio::sync::Mutex<ReleaseInputs<A>>>,
    pub exit: ResourceExit,
}

impl<A: Bindings> ActivationSlot<A> {
    pub fn new(request: ActivationRequest) -> Arc<Self> {
        Arc::new(Self {
            #[cfg(all(feature = "test-support", novarocks_dev_controls))]
            header: OnceLock::new(),
            #[cfg(feature = "test-support")]
            probe: Default::default(),
            request,
            details: OnceLock::new(),
            material: Mutex::new(None),
            result: Mutex::new(None),
            release: Arc::default(),
            exit: ResourceExit::default(),
        })
    }

    pub fn prepare(&self, material: ActivatedMaterial<A>) {
        *self.material.lock().unwrap_or_else(|e| e.into_inner()) = Some(material);
    }

    pub fn complete(&self, result: BackendFact) {
        *self.result.lock().unwrap_or_else(|e| e.into_inner()) = Some(result);
    }

    pub fn take_result(&self) -> Option<BackendFact> {
        self.result.lock().unwrap_or_else(|e| e.into_inner()).take()
    }

    #[cfg(feature = "test-support")]
    pub fn with_prepared(&self, change: impl FnOnce(&mut ActivatedMaterial<A>)) {
        change(
            self.material
                .lock()
                .unwrap()
                .as_mut()
                .expect("held activation"),
        );
    }

    pub fn take_material(&self) -> Option<ActivatedMaterial<A>> {
        self.material
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }
}

pub struct ActivatedMaterial<A: Bindings> {
    pub core: Core,
    pub clients: BTreeMap<NodeExecutionRef, A::Backend>,
    pub requests: FrozenSendRequests,
    pub payloads: SendPayloads,
    pub roster: ClosingRoster,
    pub members: Members,
    pub initial_membership: MembershipView,
    pub split: Option<SplitSupply<A>>,
    pub filters: Option<Arc<DynamicFilters<A::Feedback>>>,
    /// Present if someone asked for final statistics.
    pub collection: Option<Collection>,
    pub publications: A::Publication,
    pub statement: Option<A::Statement>,
    pub next_payload: NonZeroU64,
}

/// The collector and the writer's ends of it.
pub struct Collection {
    pub input: UnboundedSender<CollectorInput>,
    pub collector: Collector,
    pub rollup: Option<oneshot::Receiver<RuntimeFilterTerminalRollupSnapshot>>,
}

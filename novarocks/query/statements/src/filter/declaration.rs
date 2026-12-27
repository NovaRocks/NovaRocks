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

use crate::preparation::attempt_runtime_filter_facts::CoordinatorRuntimeFilterFeedbackWaitEligibility;

use crate::preparation::contract::{DistributedQueryError, DistributedQueryErrorKind};
use arrow::datatypes::DataType;
use novarocks_cluster_types::{UniqueId, WorkerProcessId};
use novarocks_coordination::split::ScanNodeKey;
use std::collections::{BTreeMap, BTreeSet};
fn encoding_error(message: impl Into<String>) -> DistributedQueryError {
    DistributedQueryError::new(DistributedQueryErrorKind::ContractViolation, message)
}

/// FE-private authority compiled from the same sealed deployment as the BE
/// install.  It is intentionally not a protocol DTO: later lifecycle
/// admission owns its mutable terminal state, while this value remains a
/// query-attempt-local immutable declaration.
#[derive(Clone, Debug, Default)]
pub struct CoordinatorRuntimeFilterFeedbackDeclaration {
    channels: BTreeMap<u32, CoordinatorRuntimeFilterFeedbackChannel>,
}

impl CoordinatorRuntimeFilterFeedbackDeclaration {
    pub fn new(
        channels: impl IntoIterator<Item = CoordinatorRuntimeFilterFeedbackChannel>,
    ) -> Result<Self, DistributedQueryError> {
        let mut by_channel = BTreeMap::new();
        for channel in channels {
            if by_channel.insert(channel.channel_id, channel).is_some() {
                return Err(encoding_error(
                    "runtime filter feedback declaration repeats a channel",
                ));
            }
        }
        Ok(Self {
            channels: by_channel,
        })
    }

    pub fn channels(
        &self,
    ) -> impl ExactSizeIterator<Item = &CoordinatorRuntimeFilterFeedbackChannel> {
        self.channels.values()
    }
}

#[derive(Clone, Debug)]
pub struct CoordinatorRuntimeFilterFeedbackChannel {
    pub channel_id: u32,
    pub contract_digest: [u8; 32],
    pub max_encoded_domain_bytes: u64,
    pub publisher: CoordinatorRuntimeFilterFeedbackPublisherSlot,
    pub scan_bindings: Vec<CoordinatorRuntimeFilterFeedbackScanBinding>,
    pub wait_eligibility: CoordinatorRuntimeFilterFeedbackWaitEligibility,
    pub content_demand: bool,
    pub required_scope_scans: BTreeSet<ScanNodeKey>,
}

impl CoordinatorRuntimeFilterFeedbackChannel {
    pub const fn channel_id(&self) -> u32 {
        self.channel_id
    }

    pub const fn contract_digest(&self) -> [u8; 32] {
        self.contract_digest
    }

    pub const fn max_encoded_domain_bytes(&self) -> u64 {
        self.max_encoded_domain_bytes
    }

    pub fn scan_bindings(&self) -> &[CoordinatorRuntimeFilterFeedbackScanBinding] {
        &self.scan_bindings
    }

    pub const fn wait_eligibility(&self) -> &CoordinatorRuntimeFilterFeedbackWaitEligibility {
        &self.wait_eligibility
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CoordinatorRuntimeFilterFeedbackPublisherOwner {
    DirectSource,
    Aggregator,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CoordinatorRuntimeFilterFeedbackPublisherSlot {
    pub task_key: UniqueId,
    pub participant_id: u32,
    pub worker_process_id: WorkerProcessId,
    pub owner: CoordinatorRuntimeFilterFeedbackPublisherOwner,
}

#[derive(Clone, Debug)]
pub struct CoordinatorRuntimeFilterFeedbackScanBinding {
    pub fragment_id: u32,
    pub plan_node_id: i32,
    pub binding_id: u32,
    pub data_type: DataType,
}

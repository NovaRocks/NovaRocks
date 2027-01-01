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

//! Build an authorized channel and decode the same domain carrier as a Worker reply.

use super::super::*;
use crate::rpc::{data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback};
use novarocks_coordination::split::ScanNodeKey;
use novarocks_coordination_types::{AttemptActionId, AttemptRequestToken};
use novarocks_coordinator_rpc::task_result_transport::TaskReadGrace;

use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_execution_types::{
    feedback_domain::RuntimeFilterFeedbackDomain, filter_domain::MembershipValues,
    filter_domain::ValueDomainDelta,
};
use novarocks_proto::{
    filter,
    novarocks::{FetchTaskDynamicFiltersResponse, TaskDynamicFilterDomain},
};
use novarocks_query::preparation::artifact::FragmentId;
use std::num::NonZeroU64;
use std::time::{Duration, Instant};

pub(super) const PUMP: PayloadRef = PayloadRef(NonZeroU64::MIN);
pub(super) const REQUEST: AttemptRequestToken = AttemptRequestToken::new(NonZeroU64::MIN);
pub(super) const READ: AttemptActionId = AttemptActionId::new(NonZeroU64::new(2).unwrap());
pub(super) const ADMIT: AttemptActionId = AttemptActionId::new(NonZeroU64::new(3).unwrap());
pub(super) const PAYLOAD: PayloadRef = PayloadRef(NonZeroU64::new(4).unwrap());

pub(super) struct Fixture {
    pub(super) peer: Loopback,
    pub(super) filters: Arc<DynamicFilters>,
    pub(super) task: TaskIdentity,
    runtime: CoordinatorDataRuntime,
}

impl Fixture {
    pub(super) async fn new() -> Self {
        let peer = Loopback::start().await;
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let execution =
            QueryExecutionId::new(QueryId::new(212, 9), AttemptId::new(1).unwrap()).unwrap();
        let task = TaskIdentity::new(
            execution,
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            process,
        );
        let runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
        let transport = RpcTaskResultTransport::new(
            Arc::from([peer.descriptor(process)]),
            runtime.calls.clone(),
            TaskReadGrace::new(Duration::from_secs(1)),
        )
        .unwrap();
        let declaration = CoordinatorRuntimeFilterFeedbackDeclaration::new([
            CoordinatorRuntimeFilterFeedbackChannel {
                channel_id: 7,
                contract_digest: [9; 32],
                max_encoded_domain_bytes: 64 * 1024,
                publisher: CoordinatorRuntimeFilterFeedbackPublisherSlot {
                    task_key: novarocks_cluster_types::UniqueId::new(5, 7),
                    participant_id: 5,
                    worker_process_id: process,
                    owner: CoordinatorRuntimeFilterFeedbackPublisherOwner::Aggregator,
                },
                scan_bindings: vec![CoordinatorRuntimeFilterFeedbackScanBinding {
                    fragment_id: 2,
                    plan_node_id: 17,
                    binding_id: 7,
                    data_type: arrow::datatypes::DataType::Int64,
                    connector_type: novarocks_connector_types::ConnectorValueType::BigInt,
                    null_safe: false,
                }],
                content_demand: false,
                required_scope_scans: Default::default(),

                wait_eligibility: CoordinatorRuntimeFilterFeedbackWaitEligibility::Eligible,
            },
        ])
        .unwrap();
        let feedback = RuntimeFilterFeedbackState::new(execution, declaration).unwrap();
        let filters = bind(
            PUMP,
            Arc::new(transport),
            Arc::new(feedback),
            Arc::new(novarocks_coordination::execution::ProcessMonotonicClock::new()),
            #[cfg(novarocks_dev_controls)]
            None,
        );
        Self {
            peer,
            filters,
            task,
            runtime,
        }
    }

    pub(super) async fn finish(mut self) {
        self.filters.close();
        drop(self.filters);
        let deadline = Instant::now() + Duration::from_secs(5);
        self.runtime
            .drain_original_apply_until(deadline)
            .await
            .unwrap();
        assert!(self.runtime.original_apply_joined());
        self.runtime
            .drain_original_rpc_until(deadline)
            .await
            .unwrap();
        self.runtime
            .shutdown_connector_io_until(deadline)
            .await
            .unwrap();
        assert!(self.peer.settle().await);
    }

    pub(super) fn waiting(&self) -> bool {
        self.filters
            .owner()
            .state()
            .initial_split_feedback_wait(ScanNodeKey::new(FragmentId::from(2u32), 17), &[7].into())
            == InitialSplitFeedbackWait::Pending
    }

    pub(super) fn provide(&self, version: u64, payloads: Vec<Vec<u8>>) -> FilterResult {
        self.provide_for(self.task, REQUEST, version, payloads)
    }

    pub(super) fn provide_for(
        &self,
        task: TaskIdentity,
        request: AttemptRequestToken,
        version: u64,
        payloads: Vec<Vec<u8>>,
    ) -> FilterResult {
        let domains = payloads
            .into_iter()
            .enumerate()
            .map(|(index, payload)| TaskDynamicFilterDomain {
                version: index as u64 + 1,
                envelope: Some(filter::RuntimeFilterEnvelope {
                    kind: filter::RuntimeFilterEnvelopeKind::DegradedLogical as i32,
                    query_id: Some(novarocks_proto::common::UniqueId { hi: 212, lo: 9 }),
                    channel_id: 7,
                    deployment_epoch: 1,
                    schema_digest: vec![9; 32],
                    payload,
                    ..Default::default()
                }),
            })
            .collect();
        let result = novarocks_coordinator_rpc::reads::decode_dynamic_filter_response(
            "test worker",
            task,
            FetchTaskDynamicFiltersResponse {
                identity: Some(novarocks_rpc_codec::identity::encode_task_identity(task)),
                version,
                domains,
            },
        );
        self.filters.provide(READ, request, task, PAYLOAD, result)
    }
}

pub(super) fn exact() -> Vec<u8> {
    RuntimeFilterFeedbackDomain::Exact(ValueDomainDelta::new(MembershipValues::int64([41]), false))
        .encode(64 * 1024)
        .unwrap()
}
use novarocks_coordination::split::supply::InitialSplitFeedbackWait;

use novarocks_coordination::runtime_filter::declaration::{
    CoordinatorRuntimeFilterFeedbackChannel, CoordinatorRuntimeFilterFeedbackDeclaration,
    CoordinatorRuntimeFilterFeedbackPublisherOwner, CoordinatorRuntimeFilterFeedbackPublisherSlot,
    CoordinatorRuntimeFilterFeedbackScanBinding,
};

use novarocks_coordination::runtime_filter::facts::CoordinatorRuntimeFilterFeedbackWaitEligibility;

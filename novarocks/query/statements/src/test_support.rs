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

//! Development-only result-stream and frozen-schedule fixtures. They expose
//! observed transport behavior without granting production construction rights.

use novarocks_execution_types::QueryExecutionId;
use novarocks_execution_types::ResultPacketSequence;
use novarocks_workload_control::{
    CancellationReason, LocalResourceAuthority, ResourceConfig, RootWork, WorkClass, WorkRequest,
    WorkloadConfig, WorkloadControl,
};
use tokio::sync::watch;

use crate::api::{ExecutionOutputObligation, QueryExecutionError};
use novarocks_coordination::delivery::{ExecutionOutput, ResultField, ResultSchema};
use novarocks_coordination::delivery::{
    QueryResultTransport, ResultDelivery, ResultDeliveryDisposition, ResultDeliveryReceipt,
};

/// Test-only observation of one move-only protocol delivery.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TestResultDeliveryDisposition {
    Completed,
    Failed(QueryExecutionError),
    Dropped,
}

/// Test-only receipt for the actor side of one protocol delivery.
pub struct TestResultDeliveryReceipt(ResultDeliveryReceipt);

impl TestResultDeliveryReceipt {
    pub async fn wait(self) -> TestResultDeliveryDisposition {
        match self
            .0
            .await
            .expect("test result delivery owner remains alive")
        {
            ResultDeliveryDisposition::Completed => TestResultDeliveryDisposition::Completed,
            ResultDeliveryDisposition::Failed(error) => {
                TestResultDeliveryDisposition::Failed(*error)
            }
            ResultDeliveryDisposition::Dropped => TestResultDeliveryDisposition::Dropped,
        }
    }
}

/// Feature-gated producer for exercising a real [`novarocks_coordination::delivery::QueryResultStream`] from a
/// role adapter without exposing production construction authority.
pub struct ResultStreamTestProducer {
    execution_id: QueryExecutionId,
    transport: QueryResultTransport,
    failure: watch::Sender<Option<QueryExecutionError>>,
    _workload: WorkloadControl,
    root: Option<RootWork>,
    window: Option<novarocks_workload_control::ResultWindowGrant>,
    capacity: Option<novarocks_workload_control::ResultCapacityHandle>,
}

impl ResultStreamTestProducer {
    pub fn open(
        execution_id: QueryExecutionId,
        fields: Vec<ResultField>,
        delivery_capacity: usize,
        resource_config: ResourceConfig,
    ) -> Result<
        (
            Self,
            ExecutionOutputObligation,
            LocalResourceAuthority,
            TestResultDeliveryReceipt,
        ),
        QueryExecutionError,
    > {
        Self::open_with_carrier(
            execution_id,
            fields,
            delivery_capacity,
            resource_config,
            novarocks_coordination::delivery::ResultRowCarrier::relayed(
                novarocks_result_types::RootOutputKind::ClientRows,
                Some(
                    novarocks_result_types::ClientRowProfile::try_new(
                        novarocks_result_types::RootProfileV1::SEGMENT_BYTES,
                        novarocks_result_types::RootProfileV1::ROW_PAYLOAD_BYTES,
                    )
                    .expect("frozen client profile"),
                ),
            )?,
        )
    }

    pub fn open_with_carrier(
        execution_id: QueryExecutionId,
        fields: Vec<ResultField>,
        delivery_capacity: usize,
        resource_config: ResourceConfig,
        carrier: novarocks_coordination::delivery::ResultRowCarrier,
    ) -> Result<
        (
            Self,
            ExecutionOutputObligation,
            LocalResourceAuthority,
            TestResultDeliveryReceipt,
        ),
        QueryExecutionError,
    > {
        let workload = WorkloadControl::try_new(WorkloadConfig::default(), resource_config)
            .expect("test result workload config must be valid");
        let capacity = Some(workload.result_handles());
        workload
            .mark_ready()
            .expect("test result workload becomes ready");
        let root = workload
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .expect("test result root work is admitted");
        let window = capacity.as_ref().map(|capacity| {
            let class = match carrier {
                novarocks_coordination::delivery::ResultRowCarrier::Relayed {
                    kind: novarocks_result_types::RootOutputKind::ClientRows,
                    ..
                } => novarocks_workload_control::ResultWindowClass::Client,
                _ => novarocks_workload_control::ResultWindowClass::Internal,
            };
            capacity
                .try_acquire(&root.owner.scope(), class)
                .expect("test root window")
        });
        let schema = ResultSchema::new(fields);
        let (transport, schema_receipt, failure, stream) =
            novarocks_coordination::delivery::testing::channel(
                execution_id.query_id(),
                schema,
                carrier,
                delivery_capacity,
            )?;
        let obligation = ExecutionOutputObligation::new(
            root.owner.cancellation_requester(),
            ExecutionOutput::Rows(stream),
        );
        let resources = workload.resources().unwrap();
        Ok((
            Self {
                execution_id,
                transport,
                failure,
                _workload: workload,
                root: Some(root),
                window,
                capacity,
            },
            obligation,
            resources,
            TestResultDeliveryReceipt(schema_receipt),
        ))
    }

    pub fn result_capacity(&self) -> novarocks_workload_control::ResultCapacityHandle {
        self.capacity
            .as_ref()
            .expect("test relayed capacity")
            .clone()
    }

    /// Encoded ClientRows fixture transferred through the real V1 validator.
    pub async fn enqueue_client_body(
        &self,
        sequence: u64,
        body: Vec<u8>,
        rows: u64,
    ) -> Result<TestResultDeliveryReceipt, QueryExecutionError> {
        use novarocks_execution_types::TaskIdentity;
        use novarocks_execution_types::root_result::{
            RootReadOutcome, RootResultData, RootResultReply,
        };
        use novarocks_execution_types::{StageId, TaskId};
        use novarocks_result_types::{
            ClientRowProfile, ClientRowStreamCursor, RootOutputKind, RootProfileId, RootProfileV1,
        };
        let data = RootResultData::try_new(
            RootOutputKind::ClientRows,
            std::num::NonZeroU64::new(sequence.checked_add(1).ok_or_else(|| {
                crate::api::QueryExecutionError::new(
                    crate::api::QueryExecutionErrorKind::InvalidRequest,
                    "fixture sequence overflow",
                )
            })?)
            .unwrap(),
            bytes::Bytes::from(body),
            None,
        )
        .map_err(|error| {
            crate::api::QueryExecutionError::new(
                crate::api::QueryExecutionErrorKind::InvalidRequest,
                error.to_string(),
            )
        })?;
        self.enqueue_segment(
            sequence,
            RootResultReply {
                root_task: TaskIdentity::new(
                    self.execution_id,
                    StageId::new(1).unwrap(),
                    TaskId::new(1).unwrap(),
                    novarocks_cluster_types::testkit::worker_process_id(),
                ),
                profile: RootProfileId::V1,
                kind: RootOutputKind::ClientRows,
                accepted_consumed: sequence,
                outcome: RootReadOutcome::Data(data),
            },
            Some((
                ClientRowProfile::try_new(
                    RootProfileV1::SEGMENT_BYTES,
                    RootProfileV1::ROW_PAYLOAD_BYTES,
                )
                .unwrap(),
                ClientRowStreamCursor::default(),
            )),
            rows,
        )
        .await
    }

    /// Test-only transfer through the real move-only segment/receipt boundary.
    pub async fn enqueue_segment(
        &self,
        sequence: u64,
        reply: novarocks_execution_types::root_result::RootResultReply,
        client_rows: Option<(
            novarocks_result_types::ClientRowProfile,
            novarocks_result_types::ClientRowStreamCursor,
        )>,
        rows: u64,
    ) -> Result<TestResultDeliveryReceipt, QueryExecutionError> {
        let window = self
            .window
            .as_ref()
            .expect("relayed test stream has a window");
        let backing = match &reply.outcome {
            novarocks_execution_types::root_result::RootReadOutcome::Data(data) => {
                data.body().len() as u64 + 4096
            }
            _ => 4096,
        };
        let retained = novarocks_coordination::delivery::RetainedRootReply::try_new(
            novarocks_execution_types::root_result::RootReadResponse::Reply(reply),
            window.retain_alias(),
            backing,
        )
        .map_err(|error| {
            QueryExecutionError::new(
                crate::api::QueryExecutionErrorKind::InvalidRequest,
                error.to_string(),
            )
        })?;
        let (delivery, receipt) = novarocks_coordination::delivery::testing::segment(
            self.execution_id,
            ResultPacketSequence::new(sequence),
            retained,
            client_rows,
            rows,
        )?;
        let permit = self.transport.reserve_owned().await?;
        self.transport
            .enqueue(permit, ResultDelivery::Segment(delivery));
        Ok(TestResultDeliveryReceipt(receipt))
    }

    /// Component-only two-item resident window, using the original publish/take/freeze owners.
    /// This performs no fetch and proves no actor or task lifecycle.
    /// Both items have frontier zero and no piggyback End; no delivery receipt has completed.
    pub async fn enqueue_resident_client_pair(
        &self,
        replies: [novarocks_execution_types::root_result::RootResultReply; 2],
    ) -> Result<TestResultDeliveryReceipt, QueryExecutionError> {
        use novarocks_coordination::delivery::{
            RetainedRootReply, RootRelayResidentWindow, RootReplyView,
        };
        use novarocks_result_types::{
            ClientRowProfile, ClientRowStreamCursor, RootOutputKind, RootProfileId, RootProfileV1,
        };
        let invalid = || {
            QueryExecutionError::new(
                crate::api::QueryExecutionErrorKind::InvalidRequest,
                "component resident pair differs from one contiguous ClientRows task",
            )
        };
        let window = self.window.as_ref().expect("relayed test window");
        let [first, next] = replies;
        if first.root_task != next.root_task
            || first.root_task.query_execution_id() != self.execution_id
            || [&first, &next].iter().any(|reply| {
                reply.kind != RootOutputKind::ClientRows
                    || reply.profile != RootProfileId::V1
                    || reply.accepted_consumed != 0
            })
        {
            return Err(invalid());
        }
        let profile = ClientRowProfile::try_new(
            RootProfileV1::SEGMENT_BYTES,
            RootProfileV1::ROW_PAYLOAD_BYTES,
        )
        .unwrap();
        let resident = RootRelayResidentWindow::default();
        let mut cursor = ClientRowStreamCursor::new();
        let mut delivery = None;
        for (index, reply) in [first, next].into_iter().enumerate() {
            let backing = match &reply.outcome {
                novarocks_execution_types::root_result::RootReadOutcome::Data(data) => {
                    if data.end_after_data().is_some() {
                        return Err(invalid());
                    }
                    data.body().len() as u64 + 4096
                }
                _ => return Err(invalid()),
            };
            let retained = std::sync::Arc::new(
                RetainedRootReply::try_new(
                    novarocks_execution_types::root_result::RootReadResponse::Reply(reply),
                    window.retain_alias(),
                    backing,
                )
                .map_err(|_| invalid())?,
            );
            let RootReplyView::Data { sequence, body, .. } = retained.outcome() else {
                return Err(invalid());
            };
            if sequence.get() != index as u64 + 1 {
                return Err(invalid());
            }
            let after = cursor
                .validate_body(profile, body)
                .map_err(|_| invalid())?
                .after();
            let rows = after.completed_rows() - cursor.completed_rows();
            if !novarocks_coordination::delivery::testing::publish(
                &resident,
                sequence,
                retained.clone(),
                (profile, cursor),
                rows,
                index == 0,
            ) {
                return Err(invalid());
            }
            if index == 0 {
                delivery = Some(novarocks_coordination::delivery::testing::segment(
                    self.execution_id,
                    ResultPacketSequence::new(0),
                    retained,
                    Some((profile, cursor)),
                    rows,
                )?);
            }
            cursor = after;
        }
        cursor.validate_end().map_err(|_| invalid())?;
        let (delivery, receipt) = delivery.expect("first resident delivery");
        let permit = self.transport.reserve_owned().await?;
        self.transport.enqueue(
            permit,
            ResultDelivery::Segment(novarocks_coordination::delivery::testing::with_window(
                delivery, resident,
            )),
        );
        Ok(TestResultDeliveryReceipt(receipt))
    }

    pub async fn enqueue_end(&self, sequence: u64) -> TestResultDeliveryReceipt {
        let (delivery, receipt) = novarocks_coordination::delivery::testing::end(
            self.execution_id,
            ResultPacketSequence::new(sequence),
        );
        let permit = self
            .transport
            .reserve_owned()
            .await
            .expect("test result stream remains connected");
        self.transport
            .enqueue(permit, ResultDelivery::End(delivery));
        TestResultDeliveryReceipt(receipt)
    }

    pub fn fail(&self, error: QueryExecutionError) {
        self.failure.send_replace(Some(error));
    }

    pub fn cancellation_reason(&self) -> Option<CancellationReason> {
        self.root
            .as_ref()
            .expect("test result root remains active")
            .owner
            .scope()
            .cancellation()
            .expect("test result scope remains observable")
            .reason()
    }

    pub fn finish(mut self) {
        drop(self.transport);
        drop(self.failure);
        let root = self.root.take().expect("test result root finishes once");
        root.owner.complete();
        root.business.release();
    }
}

/// Build a real QA schedule for a role adapter's exact frozen fixture facts.
/// This test-support module is absent from production composition.
pub fn control_binding_schedule(
    execution: novarocks_execution_types::QueryExecutionId,
    coordinator: novarocks_cluster_types::CoordinatorProcessId,
    eligible: &[novarocks_cluster_types::WorkerProcessId],
    facts: &novarocks_coordination::ExecutionSchedulingFacts,
) -> novarocks_coordination::AttemptSchedule {
    novarocks_coordination::build_attempt_schedule(
        execution,
        coordinator,
        eligible,
        facts,
        #[cfg(novarocks_dev_controls)]
        Ok(None),
    )
    .expect("fixture uses the original QA schedule builder")
}

/// Schedule only the explicit placements of a finite role protocol fixture.
/// No actor, Root, request ticket, runtime or execution capability is created.
pub fn protocol_fixture_schedule(
    execution: novarocks_execution_types::QueryExecutionId,
    coordinator: novarocks_cluster_types::CoordinatorProcessId,
    facts: &novarocks_coordination::ExecutionSchedulingFacts,
    placements: &std::collections::BTreeMap<u32, Vec<novarocks_cluster_types::WorkerProcessId>>,
) -> Result<novarocks_coordination::AttemptSchedule, String> {
    novarocks_coordination::protocol_fixture_schedule(execution, coordinator, facts, placements)
        .map_err(|error| error.to_string())
}

mod governed_stream;
pub use governed_stream::GovernedStreamProducer;

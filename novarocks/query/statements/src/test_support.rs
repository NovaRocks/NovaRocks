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

use crate::cancellation::deadlines::StatementContext;
use crate::cancellation::deadlines::StatementService;
use novarocks_execution_types::QueryExecutionId;
use novarocks_execution_types::ResultPacketSequence;
use novarocks_query_admission::{AdmissionConfig, CancellationReason, StatementScheduling};
use novarocks_query_results::{ResultWindowClass, ResultWindowGrant};
use tokio::sync::watch;

use crate::api::result::{
    EndDelivery, QueryResultTransport, ResultDelivery, ResultDeliveryDisposition,
    ResultDeliveryReceipt,
};
use crate::api::{
    ExecutionOutput, ExecutionOutputObligation, QueryExecutionError, QueryResultStream,
    ResultField, ResultSchema,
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

/// Feature-gated producer for exercising a real [`QueryResultStream`] from a
/// role adapter without exposing production construction authority.
pub struct ResultStreamTestProducer {
    execution_id: QueryExecutionId,
    transport: QueryResultTransport,
    failure: watch::Sender<Option<QueryExecutionError>>,
    _workload: StatementService,
    root: Option<AdmittedQuery>,
    window: Option<novarocks_query_results::ResultWindowGrant>,
    capacity: Option<novarocks_query_results::QueryResults>,
}

impl ResultStreamTestProducer {
    pub fn open(
        execution_id: QueryExecutionId,
        fields: Vec<ResultField>,
        delivery_capacity: usize,
    ) -> Result<(Self, ExecutionOutputObligation, TestResultDeliveryReceipt), QueryExecutionError>
    {
        Self::open_with_carrier(
            execution_id,
            fields,
            delivery_capacity,
            crate::api::ResultRowCarrier::relayed(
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
        carrier: crate::api::ResultRowCarrier,
    ) -> Result<(Self, ExecutionOutputObligation, TestResultDeliveryReceipt), QueryExecutionError>
    {
        let workload = StatementService::test_ready(AdmissionConfig::default());
        let class = match carrier {
            crate::api::ResultRowCarrier::Relayed {
                kind: novarocks_result_types::RootOutputKind::ClientRows,
                ..
            } => ResultWindowClass::Client,
            _ => ResultWindowClass::Internal,
        };
        let (root, window) = workload.test_window(class);
        let capacity = Some(workload.results.clone());
        let schema = ResultSchema::new(fields);
        let (transport, schema_receipt, failure, stream) = QueryResultStream::try_channel(
            execution_id.query_id(),
            schema,
            carrier,
            delivery_capacity,
        )?;
        let obligation =
            ExecutionOutputObligation::new(root.statement.clone(), ExecutionOutput::Rows(stream));
        Ok((
            Self {
                execution_id,
                transport,
                failure,
                _workload: workload,
                root: Some(root),
                window: Some(window),
                capacity,
            },
            obligation,
            TestResultDeliveryReceipt(schema_receipt),
        ))
    }

    pub fn result_capacity(&self) -> novarocks_query_results::QueryResults {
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
        let retained = crate::api::RetainedRootReply::try_new(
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
        let (delivery, receipt) = crate::api::RootSegmentDelivery::try_new(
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
        use crate::api::{
            ResidentRootSegment, RetainedRootReply, RootRelayResidentWindow, RootReplyView,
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
            if !resident.publish(ResidentRootSegment {
                sequence,
                reply: retained.clone(),
                client_rows: Some((profile, cursor)),
                rows,
            }) {
                return Err(invalid());
            }
            if index == 0 {
                let _original_delivering = resident.take().ok_or_else(invalid)?;
                delivery = Some(crate::api::RootSegmentDelivery::try_new(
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
            ResultDelivery::Segment(delivery.with_resident_window(resident)),
        );
        Ok(TestResultDeliveryReceipt(receipt))
    }

    pub async fn enqueue_end(&self, sequence: u64) -> TestResultDeliveryReceipt {
        let (delivery, receipt) =
            EndDelivery::success_eof(self.execution_id, ResultPacketSequence::new(sequence));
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
            .statement
            .cancellation()
            .reason()
    }

    pub fn finish(mut self) {
        drop(self.transport);
        drop(self.failure);
        let root = self.root.take().expect("test result root finishes once");
        root.statement.settle();
    }
}

/// Build a real QA schedule for a role adapter's exact frozen fixture facts.
/// This test-support module is absent from production composition.
pub fn control_binding_schedule(
    execution: novarocks_execution_types::QueryExecutionId,
    coordinator: novarocks_cluster_types::CoordinatorProcessId,
    eligible: &[novarocks_cluster_types::WorkerProcessId],
    facts: &crate::api::ExecutionSchedulingFacts,
) -> crate::coordination::AttemptSchedule {
    crate::coordination::build_attempt_schedule(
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
    facts: &crate::api::ExecutionSchedulingFacts,
    placements: &std::collections::BTreeMap<u32, Vec<novarocks_cluster_types::WorkerProcessId>>,
) -> Result<crate::coordination::AttemptSchedule, String> {
    crate::coordination::protocol_fixture_schedule(execution, coordinator, facts, placements)
        .map_err(|error| error.to_string())
}

/// Development fixtures take the same queue and original window as SQL.
/// An unexpected wait is a fixture setup failure.
pub struct AdmittedQuery {
    pub statement: StatementContext,
}

impl StatementService {
    pub fn test_ready(config: AdmissionConfig) -> Self {
        let service = Self::new(config, std::task::Waker::wake).unwrap();
        service.admission.open();
        service
    }

    /// Check the independently owned positions after the fixture has joined its work.
    pub fn assert_idle(&self) {
        let admission = self.admission.snapshot();
        assert_eq!(
            (admission.admitted_queries, admission.queued_queries),
            (0, 0)
        );
        assert_eq!(self.results.snapshot().held_positions, [0; 4]);
    }

    pub async fn wait_until_idle(&self) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while self.admission.snapshot().admitted_queries != 0
                || self.admission.snapshot().queued_queries != 0
                || self.results.snapshot().held_positions != [0; 4]
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("statement and result positions must be returned");
    }

    pub fn test_query(&self) -> AdmittedQuery {
        self.test_admit(None, None).0
    }

    pub fn test_window(&self, class: ResultWindowClass) -> (AdmittedQuery, ResultWindowGrant) {
        let (query, window) = self.test_admit(Some(class), None);
        let window = window.unwrap_or_else(|| query.statement.results().internal());
        (query, window)
    }

    pub fn test_admit(
        &self,
        class: Option<ResultWindowClass>,
        deadline: Option<tokio::time::Instant>,
    ) -> (AdmittedQuery, Option<ResultWindowGrant>) {
        use futures::FutureExt;
        let statement = self.statement(deadline);
        let window = statement
            .submit(StatementScheduling::GLOBAL_DEFAULT, class)
            .unwrap()
            .now_or_never()
            .expect("fixture needs a free running position")
            .unwrap();
        (AdmittedQuery { statement }, window)
    }
}

mod governed_stream;
pub use governed_stream::GovernedStreamProducer;

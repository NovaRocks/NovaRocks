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

//! Controlled inputs to the original consumer, including its real receipts.
use crate::{
    api::{
        ExecutionOutput, ExecutionOutputObligation, QueryExecutionError, ResultField, ResultSchema,
        RetainedRootReply, RootSegmentDelivery,
    },
    coordination::executor::{ConsumerExecutor, ExecutorStep},
    protocol_delivery::StreamingStatementResult,
    session_control::GovernedQueryStatementOwner,
};
use novarocks_coordination::PlanSeal;
use novarocks_coordination_types::AttemptActivationIdentity;
use novarocks_execution_types::{
    QueryExecutionId, ResultPacketSequence, StageId, TaskId, TaskIdentity,
    root_result::{
        RootReadOutcome, RootReadResponse, RootResultData, RootResultEnd, RootResultReply,
    },
};
use novarocks_logical_execution::{
    effect::ConsumerEffect, input::ConsumerFact, start::RootCarrier,
};
use novarocks_result_types::{
    ClientPresentationFamily, ClientRenderSchema, ClientRowProfile, ClientRowStreamCursor,
    RenderColumn, RootOutputKind, RootProfileId, RootProfileV1,
};
use novarocks_workload_control::{ResultWindowAlias, WorkOwner};
use std::{
    num::{NonZeroU64, NonZeroUsize},
    sync::Arc,
};

pub struct GovernedStreamProducer {
    consumer: Arc<ConsumerExecutor>,
    activation: AttemptActivationIdentity,
    owner: Option<WorkOwner>,
    window: ResultWindowAlias,
    cursor: ClientRowStreamCursor,
    profile: ClientRowProfile,
    sequence: u64,
}

impl Drop for GovernedStreamProducer {
    fn drop(&mut self) {
        if let Some(owner) = self.owner.take() {
            owner.complete_after_terminal_cancel_settled();
        }
    }
}

impl GovernedStreamProducer {
    pub async fn open(
        mut statement: GovernedQueryStatementOwner,
        execution: QueryExecutionId,
        family: ClientPresentationFamily,
    ) -> (Self, StreamingStatementResult) {
        let field = ResultField::new(
            "value",
            novarocks_scalar_types::FunctionValueType::new(arrow::datatypes::DataType::Utf8, false),
        );
        let render = ClientRenderSchema::try_new(
            family,
            vec![RenderColumn {
                name: field.name().into(),
                field: novarocks_sql::compiler::render_field_for_declaration(field.value_type())
                    .unwrap(),
                source_ordinal: 0,
                source_slot: None,
            }],
            1,
        )
        .unwrap();
        let activation = AttemptActivationIdentity::from_parts(1, execution, 1);
        let profile = ClientRowProfile::try_new(
            RootProfileV1::SEGMENT_BYTES,
            RootProfileV1::ROW_PAYLOAD_BYTES,
        )
        .unwrap();
        let consumer = ConsumerExecutor::new_client(
            activation,
            ResultSchema::new(vec![field]).with_client_render(render),
            RootCarrier {
                kind: RootOutputKind::ClientRows,
                client_rows: Some(profile),
            },
            PlanSeal::Version(novarocks_physical_plan::PlanVersionId::try_new([37; 16]).unwrap()),
            NonZeroUsize::MIN,
            None,
        )
        .unwrap()
        .with_client_statement(Some(statement.decision().clone()));
        assert!(matches!(
            consumer
                .execute(ConsumerEffect::ExposeOutput { activation })
                .await,
            ConsumerFact::OutputExposed
        ));
        let owner = statement.take_execution_owner().unwrap();
        let window = statement.result_window_alias().unwrap();
        let result = StreamingStatementResult::try_from_execution(
            ExecutionOutputObligation::new(
                owner.cancellation_requester(),
                ExecutionOutput::Rows(consumer.take_exposed_output().unwrap()),
            ),
            statement,
        )
        .unwrap();
        (
            Self {
                consumer: Arc::new(consumer),
                activation,
                owner: Some(owner),
                window,
                cursor: ClientRowStreamCursor::new(),
                profile,
                sequence: 0,
            },
            result,
        )
    }

    pub async fn schema(&self) -> Result<(), QueryExecutionError> {
        match self
            .consumer
            .execute(ConsumerEffect::WriteSchema {
                activation: self.activation,
            })
            .await
        {
            ConsumerFact::SchemaWritten => Ok(()),
            ConsumerFact::Failed(error) => Err(error),
            _ => panic!("unexpected schema receipt"),
        }
    }

    pub async fn fail(&self, error: QueryExecutionError) {
        assert!(matches!(
            self.consumer
                .execute(ConsumerEffect::PublishFailure(error))
                .await,
            ConsumerFact::Applied
        ));
    }

    pub async fn send(&mut self, bytes: Vec<u8>) -> Result<(), QueryExecutionError> {
        let activation = self.activation;
        let after = self
            .cursor
            .validate_body(self.profile, &bytes)
            .unwrap()
            .after();
        let backing = bytes.len() as u64 + 4096;
        let data = RootResultData::try_new(
            RootOutputKind::ClientRows,
            NonZeroU64::new(self.sequence + 1).unwrap(),
            bytes.into(),
            None,
        )
        .unwrap();
        let reply = RootResultReply {
            root_task: TaskIdentity::new(
                activation.execution(),
                StageId::new(1).unwrap(),
                TaskId::new(1).unwrap(),
                novarocks_cluster_types::testkit::worker_process_id(),
            ),
            profile: RootProfileId::V1,
            kind: RootOutputKind::ClientRows,
            accepted_consumed: self.sequence,
            outcome: RootReadOutcome::Data(data),
        };
        let retained = RetainedRootReply::try_new(
            RootReadResponse::Reply(reply),
            self.window.clone(),
            backing,
        )
        .unwrap();
        let (delivery, receipt) = RootSegmentDelivery::try_new(
            activation.execution(),
            ResultPacketSequence::new(self.sequence),
            retained,
            Some((self.profile, self.cursor)),
            after.completed_rows() - self.cursor.completed_rows(),
        )?;
        let slot = self.consumer.reserve_segment(activation).await?;
        self.consumer
            .deliver_segment(activation, slot, delivery, receipt)
            .await?;
        self.sequence += 1;
        self.cursor = after;
        Ok(())
    }

    /// The returned future only waits for the real receipt. Dropping this
    /// producer before polling it leaves End with the last failure sender.
    pub async fn enqueue_end(&self) -> impl Future<Output = bool> + Send + use<> {
        let activation = self.activation;
        self.consumer
            .record_end(
                activation,
                RootResultEnd {
                    sequence: NonZeroU64::new(self.sequence + 1).unwrap(),
                    output_rows: self.cursor.completed_rows(),
                },
            )
            .unwrap();
        assert!(matches!(
            self.consumer
                .execute(ConsumerEffect::ReserveEndSlot { activation })
                .await,
            ConsumerFact::EndSlotReady
        ));
        let ExecutorStep::Wait(receipt) = self
            .consumer
            .start(ConsumerEffect::EnqueueEnd { activation })
        else {
            panic!("End was not handed off");
        };
        async move { matches!(receipt.await, ConsumerFact::EndSettled) }
    }
}

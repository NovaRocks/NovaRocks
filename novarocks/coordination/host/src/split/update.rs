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

//! One split update between its scheduling decision and its settlement.

use std::sync::{Arc, Mutex, OnceLock};

use super::SplitCodec;
use novarocks_connector_api::connector::{
    ConnectorReadWireEncoder, read_stack::ConnectorReadSplit,
};
use novarocks_coordination_types::{
    ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
};
use novarocks_execution_types::{
    OperationEnvelope, PlanNodeId, SplitOffer, TaskDomainUpdate, TaskIdentity, UpdateTask,
};
use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
/// The splits and sequences one task was given. The send job encodes them when
/// its connection is ready, and every replay reuses that request.
pub struct SplitUpdateSource {
    codec: &'static dyn SplitCodec,
    task: TaskIdentity,
    node: PlanNodeId,
    offer: SplitOffer,
    encoded_len: usize,
    encoder: Arc<dyn ConnectorReadWireEncoder>,
    /// Taken by the first materialization.
    splits: Mutex<Option<Vec<ConnectorReadSplit>>>,
    request: OnceLock<Result<Arc<UpdateTask>, ExecutionFailureInput>>,
}

impl SplitUpdateSource {
    /// `encoded_len` is the quoted length of the whole assignment.
    pub fn new(
        codec: &'static dyn SplitCodec,
        task: TaskIdentity,
        node: PlanNodeId,
        offer: SplitOffer,
        splits: Vec<ConnectorReadSplit>,
        encoded_len: usize,
        encoder: Arc<dyn ConnectorReadWireEncoder>,
    ) -> Self {
        Self {
            codec,
            task,
            node,
            offer,
            encoded_len,
            encoder,
            splits: Mutex::new(Some(splits)),
            request: OnceLock::new(),
        }
    }

    pub const fn task(&self) -> TaskIdentity {
        self.task
    }

    pub const fn node(&self) -> PlanNodeId {
        self.node
    }

    pub const fn offer(&self) -> SplitOffer {
        self.offer
    }

    pub const fn encoded_len(&self) -> usize {
        self.encoded_len
    }

    pub fn materialize(
        &self,
        envelope: OperationEnvelope,
    ) -> Result<Arc<UpdateTask>, ExecutionFailureInput> {
        let request = self
            .request
            .get_or_init(|| {
                let splits = self
                    .splits
                    .lock()
                    .unwrap()
                    .take()
                    .expect("one split update encoding");
                let assignment = self
                    .codec
                    .encode(self.encoder.as_ref(), self.node, self.offer, &splits)
                    .map_err(|error| {
                        ExecutionFailureInput::new(
                            error.failure_fact(),
                            SafeDetail::truncating(error.detail()),
                            ExecutionFailureSite::Coordinator,
                        )
                    })?;
                let domain = TaskDomainUpdate::SplitAssignment(assignment);
                let request = UpdateTask::try_new(envelope.operation_id(), self.task, domain)
                    .map_err(|error| {
                        ExecutionFailureInput::new(
                            error.failure_fact(),
                            SafeDetail::truncating(
                                "task operation request violates its frozen contract",
                            ),
                            ExecutionFailureSite::Coordinator,
                        )
                    })?;
                Ok(Arc::new(request.with_max_wait(envelope.max_wait())))
            })
            .as_ref()
            .map_err(Clone::clone)?;
        if request.envelope().operation_id() != envelope.operation_id() {
            return Err(ExecutionFailureInput::new(
                QueryFailureReason::PreparationProtocol.failure_fact(),
                SafeDetail::truncating("coordinator task protocol could not continue"),
                ExecutionFailureSite::Coordinator,
            ));
        }
        if request.envelope() == envelope {
            return Ok(request.clone());
        }
        Ok(Arc::new(
            request.as_ref().clone().with_max_wait(envelope.max_wait()),
        ))
    }

    /// Whether a send has already encoded this update.
    #[cfg(any(test, feature = "test-support"))]
    pub fn is_encoded(&self) -> bool {
        self.request.get().is_some()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn preview(&self) -> (&dyn ConnectorReadWireEncoder, Vec<ConnectorReadSplit>) {
        (
            self.encoder.as_ref(),
            self.splits
                .lock()
                .unwrap()
                .clone()
                .expect("an update nothing has sent"),
        )
    }
}

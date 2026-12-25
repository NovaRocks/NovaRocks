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

use novarocks_connector_api::connector::{
    ConnectorReadWireEncoder, read_stack::ConnectorReadSplit,
};
use novarocks_execution_types::{
    OperationEnvelope, PlanNodeId, SplitAssignmentIntent, SplitOffer, TaskDomainUpdate,
    TaskIdentity, UpdateTask,
};
use novarocks_proto::connector_read as dto;
use novarocks_rpc_codec::{
    connector_read::{ConnectorReadCodecError, ConnectorReadEncoder},
    domain::wire_split_assignment,
};

use crate::query_execution::split_assignment::SplitAssignmentSchedulerError;
use crate::task_execution::error::TaskExecutionError;

/// The splits and sequences one task was given. The send job encodes them when
/// its connection is ready, and every replay reuses that request.
pub(crate) struct SplitUpdateSource {
    task: TaskIdentity,
    node: PlanNodeId,
    offer: SplitOffer,
    encoded_len: usize,
    encoder: Arc<dyn ConnectorReadWireEncoder>,
    /// Taken by the first materialization.
    splits: Mutex<Option<Vec<ConnectorReadSplit>>>,
    request: OnceLock<Result<Arc<UpdateTask>, TaskExecutionError>>,
}

impl SplitUpdateSource {
    /// `encoded_len` is the quoted length of the whole assignment.
    pub(crate) fn new(
        task: TaskIdentity,
        node: PlanNodeId,
        offer: SplitOffer,
        splits: Vec<ConnectorReadSplit>,
        encoded_len: usize,
        encoder: Arc<dyn ConnectorReadWireEncoder>,
    ) -> Self {
        Self {
            task,
            node,
            offer,
            encoded_len,
            encoder,
            splits: Mutex::new(Some(splits)),
            request: OnceLock::new(),
        }
    }

    pub(crate) const fn task(&self) -> TaskIdentity {
        self.task
    }

    pub(crate) const fn node(&self) -> PlanNodeId {
        self.node
    }

    pub(crate) const fn offer(&self) -> SplitOffer {
        self.offer
    }

    pub(crate) const fn encoded_len(&self) -> usize {
        self.encoded_len
    }

    pub(crate) fn materialize(
        &self,
        envelope: OperationEnvelope,
    ) -> Result<Arc<UpdateTask>, TaskExecutionError> {
        let request = self
            .request
            .get_or_init(|| {
                let splits = self
                    .splits
                    .lock()
                    .unwrap()
                    .take()
                    .expect("one split update encoding");
                let assignment = self.encode(splits).map_err(|error| {
                    TaskExecutionError::SplitAssignment(SplitAssignmentSchedulerError::Codec(error))
                })?;
                let domain = TaskDomainUpdate::SplitAssignment(SplitAssignmentIntent::new(
                    self.node,
                    self.offer,
                    wire_split_assignment(assignment),
                ));
                let request = UpdateTask::try_new(envelope.operation_id(), self.task, domain)?;
                Ok(Arc::new(request.with_max_wait(envelope.max_wait())))
            })
            .as_ref()
            .map_err(Clone::clone)?;
        if request.envelope().operation_id() != envelope.operation_id() {
            return Err(TaskExecutionError::Schedule(
                "replay changed split update operation".into(),
            ));
        }
        if request.envelope() == envelope {
            return Ok(request.clone());
        }
        Ok(Arc::new(
            request.as_ref().clone().with_max_wait(envelope.max_wait()),
        ))
    }

    fn encode(
        &self,
        splits: Vec<ConnectorReadSplit>,
    ) -> Result<dto::SplitAssignment, ConnectorReadCodecError> {
        let first = self.offer.range().map_or(0, |(first, _)| first.get());
        let splits = splits
            .iter()
            .zip(first..)
            .map(|(split, sequence)| {
                self.encoder
                    .encode_scheduled_split(sequence, self.node.get(), split)
            })
            .collect::<Result<_, _>>()?;
        Ok(dto::SplitAssignment {
            plan_node_id: self.node.get(),
            splits,
            no_more_splits: self.offer.no_more_splits(),
        })
    }

    /// Whether a send has already encoded this update.
    #[cfg(test)]
    pub(crate) fn is_encoded(&self) -> bool {
        self.request.get().is_some()
    }

    /// What a send would carry, without starting one.
    #[cfg(test)]
    pub(crate) fn wire(&self) -> dto::SplitAssignment {
        let splits = self.splits.lock().unwrap().clone();
        self.encode(splits.expect("an update nothing has sent"))
            .unwrap()
    }
}

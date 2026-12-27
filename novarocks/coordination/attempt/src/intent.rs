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

//! Passive request metadata retained by the pure protocol owners.
use crate::effect::{OperationIntent, TaskDomainIntent};
use novarocks_execution_types::{
    OperationEnvelope, OperationKind, RequestError, TaskIdentity, TaskOperationId,
};
use std::sync::Arc;

#[derive(Clone, Debug)]
pub struct TaskUpdateRequest {
    envelope: OperationEnvelope,
    identity: TaskIdentity,
    domain: Arc<TaskDomainIntent>,
}
impl TaskUpdateRequest {
    /// Same shape checks as the original EC UpdateTask request author.
    pub fn try_new(
        operation: TaskOperationId,
        identity: TaskIdentity,
        domain: TaskDomainIntent,
        caps: novarocks_execution_types::OperationWaitCaps,
    ) -> Result<Self, RequestError> {
        match &domain {
            TaskDomainIntent::OpenExchangeEdges { edges } if edges.is_empty() => {
                return Err(RequestError::EmptyEdgeSet);
            }
            TaskDomainIntent::CloseExchangeDestination { destinations }
                if destinations.is_empty() =>
            {
                return Err(RequestError::EmptyDestinationSet);
            }
            _ => {}
        }
        Ok(Self {
            envelope: OperationEnvelope::new(
                operation,
                OperationKind::UpdateTask,
                caps.for_kind(OperationKind::UpdateTask),
            ),
            identity,
            domain: Arc::new(domain),
        })
    }
    pub const fn envelope(&self) -> OperationEnvelope {
        self.envelope
    }
    pub const fn identity(&self) -> TaskIdentity {
        self.identity
    }
    pub fn domain(&self) -> &TaskDomainIntent {
        &self.domain
    }
    pub fn intent(&self) -> OperationIntent {
        OperationIntent::UpdateTask {
            envelope: self.envelope,
            identity: self.identity,
            domain: Arc::clone(&self.domain),
        }
    }
}

impl crate::effect::DispatchBatch {
    pub fn backend(&self) -> novarocks_cluster_types::WorkerProcessId {
        self.backend
    }
    pub fn lane(&self) -> crate::config::DispatchLane {
        self.lane
    }
    pub fn operations(&self) -> &[OperationIntent] {
        &self.operations
    }
    pub fn header(&self) -> Option<&OperationIntent> {
        self.operations
            .first()
            .filter(|x| x.kind() == OperationKind::CreationHeader)
    }
    pub fn items(&self) -> &[OperationIntent] {
        &self.operations[usize::from(self.header().is_some())..]
    }
}

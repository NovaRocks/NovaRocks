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

//! Observation of the Root acknowledgement decided by the node writer.
use novarocks_execution_types::{OperationOutcome, TaskIdentity, TaskStatusVersion};
use std::{future::Future, pin::Pin};
/// An EOF answer is available only after the actual owner has adjudicated the
/// original drain and committed its required result/status publications.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskRootDrainOutcome {
    EndPublished {
        version: TaskStatusVersion,
    },
    AlreadyTerminal {
        state: novarocks_execution_types::TaskState,
    },
    AwaitTerminalControl,
    OwnerFailed {
        fact: novarocks_execution_types::failure::FailureFact,
    },
    Refused(OperationOutcome),
}
pub type TaskRootDrainFuture = Pin<Box<dyn Future<Output = TaskRootDrainOutcome> + Send + 'static>>;
pub trait TaskRootDrainCapability: Send {
    /// Dropping an observer cannot revoke the acknowledgement already submitted by the channel.
    fn submit(self: Box<Self>) -> TaskRootDrainFuture;
    fn revoke_unused(self: Box<Self>);
}
#[must_use = "A root drain consumes its own already admitted request role"]
pub struct TaskRootDrainPermit {
    identity: TaskIdentity,
    capability: Option<Box<dyn TaskRootDrainCapability>>,
}
impl std::fmt::Debug for TaskRootDrainPermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskRootDrainPermit")
            .field("identity", &self.identity)
            .finish_non_exhaustive()
    }
}
impl TaskRootDrainPermit {
    pub(crate) fn from_admitted_capability(
        identity: TaskIdentity,
        capability: Box<dyn TaskRootDrainCapability>,
    ) -> Self {
        Self {
            identity,
            capability: Some(capability),
        }
    }
    pub const fn identity(&self) -> TaskIdentity {
        self.identity
    }
    pub fn submit(mut self) -> TaskRootDrainFuture {
        self.capability
            .take()
            .expect("one original root drain request")
            .submit()
    }
}
impl Drop for TaskRootDrainPermit {
    fn drop(&mut self) {
        if let Some(capability) = self.capability.take() {
            capability.revoke_unused();
        }
    }
}

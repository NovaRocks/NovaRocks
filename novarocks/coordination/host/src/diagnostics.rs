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

//! Final observations do not authorize computation or change its verdict.
pub mod collector;
pub mod profile;
pub mod rollup;
use futures::future::BoxFuture;
use novarocks_execution_types::{
    FinalTaskInfo, FinalTaskInfoKey, NodeExecutionRef, OperationOutcome,
};
use std::{fmt, sync::Arc};

/// What a final task info read answered.
///
/// Losing final info costs diagnostics only, so absence is a reported category
/// rather than an error: success and failure are decided by `TaskStatus`
/// alone.
#[derive(Clone, Debug)]
pub enum FinalTaskInfoRead {
    Available(Arc<FinalTaskInfo>),
    Unavailable(OperationOutcome),
}

#[derive(Debug, Clone)]
pub enum FinalNodeExecutionInfoRead {
    Available(rollup::RuntimeFilterParticipantTerminalTelemetryValue),
    Unavailable(OperationOutcome),
}

/// Why one read of a frozen final record produced no answer.
///
/// The record never changes, so asking again is only useful if the request
/// was not answered. Whether to ask again is the caller's decision.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FinalReadError {
    /// No answer arrived. Another attempt addresses the same record.
    Unanswered(String),
    /// Another attempt would end the same way.
    Refused(String),
}

impl fmt::Display for FinalReadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unanswered(detail) | Self::Refused(detail) => formatter.write_str(detail),
        }
    }
}

/// Each call is one attempt, bounded by the caller's deadline from connection
/// to reply. The caller decides whether an unanswered read is asked again.
pub trait TaskResultTransport: Send + Sync + 'static {
    fn final_node_execution_info(
        &self,
        node_execution: NodeExecutionRef,
        deadline: tokio::time::Instant,
    ) -> BoxFuture<'_, Result<FinalNodeExecutionInfoRead, FinalReadError>>;
    /// Reads one stopped task's bounded final info without blocking a turn.
    /// The caller keeps this future in its original local owner while pending;
    /// a read result is not a Task lifecycle or resource-exit receipt.
    fn final_task_info(
        &self,
        key: FinalTaskInfoKey,
        deadline: tokio::time::Instant,
    ) -> BoxFuture<'_, Result<FinalTaskInfoRead, FinalReadError>>;
}

/// The statement retains the original detail or the reason for its absence.
pub trait TaskDetails: Send + Sync {
    /// False once nobody can see these details any more.
    fn wanted(&self) -> bool;
    fn observe(
        &self,
        task: novarocks_execution_types::TaskIdentity,
        result: &Result<Arc<FinalTaskInfo>, profile::ProfileDiagnosticMissing>,
    );
}

#[cfg(novarocks_dev_controls)]
pub trait RootReadObserver: Send + Sync + 'static {
    fn observe_first_root_read(
        &self,
        request: &novarocks_execution_types::root_result::RootResultRead,
    );
    fn observe_root_delivery(&self, root: novarocks_execution_types::TaskIdentity, sequence: u64);
}

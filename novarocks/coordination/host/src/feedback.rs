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

//! Synchronous feedback to the original statement and custody of unfinished work.
use crate::{delivery::ClientFailure, logical_source::LogicalFuture};
use novarocks_coordination_types::QueryExecutionError;
use std::sync::Arc;
use tokio::time::Instant;

pub trait ExecutionStatement: ClientFailure {
    fn associate_execution(&self, query: novarocks_execution_types::QueryId);
    fn query_id(&self) -> &Arc<str>;
    fn report_failure(&self, error: QueryExecutionError);
    fn shorten_cleanup(&self, at: Instant);
    fn cleanup_deadline(&self) -> Option<Instant>;
    fn due(&self) -> LogicalFuture<'_, ()>;
    fn recovery(&self) -> Option<&dyn ExecutionRecovery>;
}

#[derive(Clone, Copy, Debug)]
pub enum CleanupKind {
    LogicalCleanup,
    InternalCompute,
}

pub struct DetachedExecution {
    pub query_id: Arc<str>,
    pub kind: CleanupKind,
}

/// The original work, including partially polled jobs and their actual joins.
/// An unresolved exit returns its custody to the receiver.
pub type RemainingExecutionWork = LogicalFuture<'static, Result<&'static str, Box<dyn Send>>>;

pub trait ExecutionRecovery: Send + Sync {
    fn continue_cleanup(&self, execution: DetachedExecution, work: RemainingExecutionWork);
    fn retain(&self, execution: DetachedExecution, original: Box<dyn Send>);
}

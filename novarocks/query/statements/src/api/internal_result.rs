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

use novarocks_coordination::delivery::InternalConsumerActivation;
use novarocks_coordination_types::QueryExecutionError;
use std::{future::Future, pin::Pin};
pub type InternalConsumerFuture =
    Pin<Box<dyn Future<Output = Result<(), QueryExecutionError>> + Send + 'static>>;

/// The registered application owner implements actual decoding, domain proof
/// and custody. It receives no retry, cancellation or finish-policy callback.
pub trait InternalComputationConsumer: Send + Sync + std::fmt::Debug + 'static {
    /// Close admission to this original consumer's local computation jobs.
    /// The execution owner first revokes the activation's production authority.
    fn begin_local_close(&self);

    /// Observe the same original local jobs and their actual exit. This is
    /// independent of consumer-task, Backend, remote and payload convergence.
    /// An owner that never issues local jobs supplies its explicit no-issue
    /// implementation; an empty field or cancellation is not exit evidence.
    fn poll_local_closed(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), crate::api::StatementBackendHealthFailure>>;

    /// Borrow the original abnormal local custody after its actual consumer
    /// join. Ordinary domain errors have no process-health projection.
    fn local_health_failure(&self) -> Option<crate::api::StatementBackendHealthFailure> {
        None
    }
    fn consume(&self, activation: InternalConsumerActivation) -> InternalConsumerFuture;
}

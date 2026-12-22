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

//! Statement lifecycle and counter window observations.

#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "The execution writer installs this module at cutover"
    )
)]

use crate::query_execution::logical_binding::OriginalAttemptObservation;
use novarocks_attempt::{
    failure::AttemptFailure,
    port_output::{AttemptTerminal, AttemptToLogical, AttemptToLogicalBody},
};
use novarocks_coordination_types::{AttemptConvergenceClosure, RuntimeFilterDiagnostic};
use novarocks_execution_types::QueryExecutionId;
use novarocks_query::query_control::StatementExecutionWriter;
use std::sync::Arc;

/// This wait belongs to the writer. It is dropped as soon as observations close.
pub(crate) async fn counter_window(
    execution: QueryExecutionId,
    writer: Option<StatementExecutionWriter>,
) {
    if let Some(writer) = writer {
        writer.counter_observation_closed(execution).await;
    }
}

/// The original graph was registered but activation failed before issuing work.
pub(crate) fn close_unstarted(execution: QueryExecutionId, writer: &StatementExecutionWriter) {
    if let Err(detail) = writer.close_unstarted_attempt(execution) {
        tracing::error!(?execution, %detail, "Unstarted statement graph observation conflicts");
    }
}

/// Apply a refusal before handing the same failure to the logical core. Only
/// an explicit rejection without custody proves the Task never started.
pub(crate) fn record_create_rejection(
    writer: Option<&StatementExecutionWriter>,
    message: &AttemptToLogical<AttemptFailure>,
) {
    if let AttemptToLogicalBody::AttemptTerminal(AttemptTerminal::Failed(failure)) = &message.body
        && let Some(task) = failure.rejected_create_without_custody()
        && let Some(writer) = writer
        && let Err(error) = writer.reject_create(task)
    {
        tracing::error!(activation = ?message.activation, %error, "Original statement Create observation conflicts");
    }
}

/// Keep only the pointers needed after the logical core accepts this message.
pub(crate) struct ConvergenceObservation {
    local: bool,
    closure: Option<Arc<AttemptConvergenceClosure>>,
    lifecycle: Option<Arc<RuntimeFilterDiagnostic>>,
}

impl ConvergenceObservation {
    pub(crate) fn prepare(message: &AttemptToLogical<AttemptFailure>) -> Option<Self> {
        let AttemptToLogicalBody::ConvergenceProgress {
            local_exited,
            closure,
            lifecycle_runtime_filters,
        } = &message.body
        else {
            return None;
        };
        Some(Self {
            local: *local_exited,
            closure: closure.clone(),
            lifecycle: lifecycle_runtime_filters.clone(),
        })
    }

    /// Close the statement attempt and local observation, in that order,
    /// before the writer can report the actual resource exit.
    pub(crate) fn committed(
        self,
        writer: Option<&StatementExecutionWriter>,
        observation: &OriginalAttemptObservation,
    ) {
        let activation = observation.activation();
        let execution = activation.execution();
        if let Some(AttemptConvergenceClosure::RemoteTrackingEnded {
            exact_node_executions,
            resolved,
        }) = self.closure.as_deref()
        {
            let unconfirmed: Vec<_> = exact_node_executions
                .iter()
                .filter(|p| !resolved.contains_key(*p))
                .collect();
            tracing::warn!(?activation, ?unconfirmed, "Worker closure deadline expired");
        }
        let closure = self.closure.is_some();
        if let Some(writer) = writer {
            if let Some(closure) = self.closure
                && let Err(error) = writer.close_attempt(execution, closure)
            {
                tracing::error!(?activation, %error, "Original statement convergence observation conflicts");
            }
            if self.local
                && let Err(error) = writer.close_local_observation(execution)
            {
                tracing::error!(?activation, %error, "Original statement observation exit conflicts");
            }
        }
        observation.convergence_committed(activation, self.local, closure, self.lifecycle);
    }
}

#[cfg(test)]
pub(super) mod tests;

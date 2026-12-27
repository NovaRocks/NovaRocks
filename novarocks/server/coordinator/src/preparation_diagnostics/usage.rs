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

use super::StatementObservationHandle;
use novarocks_execution_types::{TaskExecutionCounters, TaskIdentity};
use novarocks_query::cancellation::StatementDecision;
use novarocks_query::statement_usage::StatementUsageReader;

#[derive(Clone)]
pub(crate) struct UsageObservation {
    handle: StatementObservationHandle,
    reader: StatementUsageReader,
}

impl UsageObservation {
    pub(crate) fn new(handle: StatementObservationHandle, decision: &StatementDecision) -> Self {
        let original = handle.clone();
        decision.observe_permit_return(move |usage| {
            if let Some((token, statement)) = original.statement_target() {
                eprintln!(
                    "{} token={token} session_key={} statement_generation={} cpu_ms={} total_bytes={}",
                    novarocks_observation_markers::STATEMENT_USAGE_RETURNED,
                    statement.session().key().get(), statement.generation(),
                    usage.cpu_time_millis, usage.physical_input_bytes,
                );
            }
        });
        Self {
            handle,
            reader: decision.usage_reader(),
        }
    }

    /// The published batch is already committed. Do not keep the publisher
    /// lock while checking the journal generation or writing diagnostics.
    pub(crate) fn accepted(
        &self,
        task: TaskIdentity,
        source: &str,
        version: u64,
        counters: TaskExecutionCounters,
        batch: u64,
    ) {
        let Some((token, statement)) = self.handle.statement_target() else {
            return;
        };
        let execution = task.query_execution_id();
        let selected = self
            .handle
            .nomination_for_exact_execution(execution)
            .is_some();
        let usage = self.reader.read();
        eprintln!(
            "{} token={token} session_key={} statement_generation={} execution_id={}:{}:{} stage={} task={} backend={} source={source} version={version} cpu_ns={:?} input_bytes={:?} written_bytes={:?} batch={batch} selected={selected} cpu_ms={} total_bytes={}",
            novarocks_observation_markers::TASK_USAGE_ACCEPTED,
            statement.session().key().get(),
            statement.generation(),
            execution.query_id().high(),
            execution.query_id().low(),
            execution.attempt_id().get(),
            task.stage_id().get(),
            task.task_id().get(),
            task.worker_process_id(),
            counters.cpu_time_nanos,
            counters.physical_input_bytes,
            counters.physical_written_bytes,
            usage.cpu_time_millis,
            usage.physical_input_bytes,
        );
    }
}

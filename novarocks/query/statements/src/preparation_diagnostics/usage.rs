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
use crate::cancellation::StatementDecision;
use crate::statement_usage::StatementUsageReader;
use novarocks_execution_types::{TaskExecutionCounters, TaskIdentity};
use novarocks_observation_markers as markers;
use novarocks_query_admission::{QuotaEvent, QuotaEventKind};

#[derive(Clone)]
pub struct UsageObservation {
    handle: StatementObservationHandle,
    reader: StatementUsageReader,
}

impl UsageObservation {
    pub fn new(handle: StatementObservationHandle, decision: &StatementDecision) -> Self {
        let admission = handle.clone();
        decision.observe_quotas(move |event| {
            // A delayed notification must still belong to this live journal generation.
            if let Some((token, statement)) = admission.statement_target() {
                report_quota(&token, statement, event);
            }
        });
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
    pub fn accepted(
        &self,
        task: TaskIdentity,
        source: &str,
        version: u64,
        counters: TaskExecutionCounters,
        user_memory: Option<u64>,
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
            "{} token={token} session_key={} statement_generation={} execution_id={}:{}:{} stage={} task={} backend={} source={source} version={version} cpu_ns={:?} input_bytes={:?} written_bytes={:?} network_bytes={:?} processed_rows={:?} total_drivers={:?} queued_drivers={:?} running_drivers={:?} blocked_drivers={:?} completed_drivers={:?} memory_waiting={:?} user_memory={:?} scheduled_ns={:?} read_ns={:?} input_rows={:?} network_rows={:?} processed_bytes={:?} output_rows={:?} output_bytes={:?} written_rows={:?} logical_written_bytes={:?} batch={batch} selected={selected} cpu_ms={} total_bytes={}",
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
            counters.internal_network_input_bytes,
            counters.processed_rows,
            counters.total_drivers,
            counters.queued_drivers,
            counters.running_drivers,
            counters.blocked_drivers,
            counters.completed_drivers,
            counters.waiting_for_memory,
            user_memory,
            counters.scheduled_nanos,
            counters.physical_input_read_nanos,
            counters.physical_input_rows,
            counters.internal_network_input_rows,
            counters.processed_bytes,
            counters.output_rows,
            counters.output_bytes,
            counters.written_rows,
            counters.logical_written_bytes,
            usage.cpu_time_millis,
            usage.physical_input_bytes,
        );
    }
}

fn report_quota(token: &str, statement: super::StatementToken, event: &QuotaEvent) {
    fn value(v: Option<impl ToString>) -> String {
        v.map_or_else(|| "none".to_owned(), |n| n.to_string())
    }

    let (kind, sample) = match event.kind {
        QuotaEventKind::Queued => (markers::QUOTA_QUEUED, None),
        QuotaEventKind::Granted => (markers::QUOTA_GRANTED, None),
        QuotaEventKind::Applied(sample) => (markers::QUOTA_APPLIED, Some(sample)),
        QuotaEventKind::Returned(sample) => (markers::QUOTA_RETURNED, Some(sample)),
    };
    for (index, group) in event.groups.iter().enumerate() {
        eprintln!(
            concat!(
                "{} token={} session_key={} statement_generation={} request_id={} sequence={} event={} at_ns={} boundary_seconds={} depth={}",
                " running={} queued={} hard_concurrency={} effective_concurrency={} cpu_blocked={} scan_blocked={} concurrency_full={}",
                " spent_cpu_ms={} spent_bytes={} soft_cpu_ms={} hard_cpu_ms={} hard_bytes={} cpu_rate={} scan_rate={}",
                " cpu_ms={} total_bytes={} previous_cpu_ms={} previous_bytes={} delta_cpu_ms={} delta_bytes={}",
            ),
            markers::ADMISSION_QUOTA,
            token,
            statement.session().key().get(),
            statement.generation(),
            event.request_id,
            event.sequence,
            kind,
            event.at_ns,
            event.boundary_seconds,
            index + 1,
            group.running,
            group.queued,
            group.hard_concurrency,
            group.effective_concurrency,
            group.cpu_blocked,
            group.scan_blocked,
            group.concurrency_full,
            group.spent_cpu_ms,
            group.spent_bytes,
            value(group.soft_cpu_ms),
            value(group.hard_cpu_ms),
            value(group.hard_bytes),
            value(group.cpu_rate),
            value(group.scan_rate),
            value(sample.map(|s| s.read.cpu_ms)),
            value(sample.map(|s| s.read.physical_bytes)),
            value(sample.map(|s| s.previous.cpu_ms)),
            value(sample.map(|s| s.previous.physical_bytes)),
            value(sample.map(|s| s.delta.cpu_ms)),
            value(sample.map(|s| s.delta.physical_bytes)),
        );
    }
}

impl super::StatementObservationOwner {
    pub fn observe_admission(
        self: &std::sync::Arc<Self>,
        bindings: &std::sync::Arc<novarocks_dev_controls::observation_binding::ObservationBindings>,
        decision: &StatementDecision,
        sql: &str,
    ) {
        use sha2::{Digest, Sha256};
        use std::sync::Arc;
        let statement = decision.token();
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if !self.active(&mut state) {
            return;
        }
        let digest: [u8; 32] = Sha256::digest(sql.as_bytes()).into();
        let Some((token, run)) = state.runs.iter().find(|(_, run)| {
            matches!(&run.target, super::ObservationTarget::ClientQuery(_))
                && run.session == Some(statement.session())
                && run.sql_digest == digest
                && run.binding_error.is_none()
        }) else {
            return;
        };
        let Ok(input) = self.input_for_session(statement.session(), token, digest) else {
            return;
        };
        if !bindings.observes_admission(&input) {
            return;
        }
        let generation = run.generation;
        let owner = Arc::downgrade(self);
        let binding = Arc::downgrade(bindings);
        let admission = decision.place.observation();
        decision.place.observe_memory(move |event| {
            let Some((owner,bindings)) = owner.upgrade().zip(binding.upgrade()) else { return };
            let Ok(mut state) = owner.state.lock() else { return };
            if !owner.active(&mut state) {return}
            let token = &input.statement_run_token;
            let Some(run) = state.runs.get(token) else { return };
            if run.generation != generation || run.session != Some(statement.session())
                || run.statement.is_some_and(|s| s != statement) || run.binding_error.is_some()
                || !bindings.observes_admission(&input) { return }
            drop(state);
            let Some(path) = admission.group() else {return};
            let levels = event.path.groups.iter().map(|g|serde_json::json!({
                "index":g.index, "running":g.quota.running,"queued":g.quota.queued,
                "used":g.bytes, "limit":g.limit, "started":g.started,
                "memory":g.limit.is_some_and(|limit| g.bytes > limit),
                "cpu":g.quota.cpu_blocked,"scan":g.quota.scan_blocked,
                "concurrency":g.quota.concurrency_full
            })).collect::<Vec<_>>();
            let body = serde_json::json!({
                "process":input.coordinator_process_id, "request":event.request_id, "sequence":event.sequence,
                "kind":format!("{:?}",event.kind),"update":event.path.update.sequence,
                "source":format!("{:?}",event.path.update.source),
                "path":path.segments(),"levels":levels,
                "view":event.path.memory.map(|m|serde_json::json!({
                    "version":m.version,"capacity":m.capacity,"members":m.members,
                    "sampled":m.sampled,"retained":m.retained
                }))
            });
            eprintln!("{} token={token} session_key={} statement_generation={} event={body}",
                markers::ADMISSION_MEMORY, statement.session().key().get(),statement.generation());
        });
    }
}

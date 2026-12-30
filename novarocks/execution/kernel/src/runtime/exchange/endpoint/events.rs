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
//! Development-only observations of one receive endpoint.

use std::sync::Arc;
use std::time::Instant;

use novarocks_execution_types::ExchangeStreamIdentity;
use novarocks_execution_types::exchange_stream::{
    ExchangeStreamFacts, ExchangeUnitCloseDisposition, ExchangeUnitSequence,
};

use super::ExchangeReceiveEndpoint;
use crate::runtime::exchange::{TestEventObserver, emit_exchange_snapshot_marker};

#[derive(Clone)]
pub struct ExchangeEndpointObserver {
    pub observer: Arc<dyn TestEventObserver>,
    /// Zero point of the reported times.
    pub origin: Instant,
}

impl ExchangeReceiveEndpoint {
    pub(crate) fn observe_merge(&self, path: &'static str, rows: u64, skipped: u64) {
        let Some(observer) = &self.observer else {
            return;
        };
        let task = self.key.task;
        let execution = task.query_execution_id();
        emit_exchange_snapshot_marker(Some(observer.observer.as_ref()), || {
            format!(
                "event={} execution_id={}:{}:{} destination_task_key={} destination_stage={} destination_task={} node_id={} path={path} rows={rows} skipped_rows={skipped} sender_count={}",
                novarocks_observation_markers::EXCHANGE_MERGE,
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get(),
                task.task_key(),
                task.stage_id().get(),
                task.task_id().get(),
                self.key.node_id,
                self.expected_senders()
            )
        });
    }

    /// Capture the unshared window before any sender can register demand.
    pub(super) fn observe_open(&self, senders: usize, (granted, queued): (u64, u64)) {
        let Some(observer) = &self.observer else {
            return;
        };
        let task = self.key.task;
        let execution = task.query_execution_id();
        emit_exchange_snapshot_marker(Some(observer.observer.as_ref()), || {
            format!(
                "event={} execution_id={}:{}:{} destination={} destination_stage={} destination_task={} node_id={} window_bytes={} sender_count={senders} granted_before={granted} queued_before={queued}",
                novarocks_observation_markers::EXCHANGE_WINDOW_OPENED,
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get(),
                task.worker_process_id(),
                task.stage_id().get(),
                task.task_id().get(),
                self.key.node_id,
                self.window_bytes
            )
        });
    }

    /// Observers may synchronize a bounded test: call this without a lock.
    pub(crate) fn observe_unit(
        &self,
        event: &str,
        stream: ExchangeStreamIdentity,
        sequence: ExchangeUnitSequence,
        details: impl FnOnce() -> String,
    ) {
        let Some(observer) = &self.observer else {
            return;
        };
        let destination = stream.destination();
        let execution = destination.query_execution_id();
        emit_exchange_snapshot_marker(Some(observer.observer.as_ref()), || {
            format!(
                "event={event} execution_id={}:{}:{} sequence={} source_task_key={} sender_ordinal={} destination_task_key={} destination_stage={} destination_task={} node_id={}{}",
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get(),
                sequence.get(),
                stream.source().task().task_key(),
                stream.source().sender_ordinal(),
                stream.destination().task_key(),
                destination.stage_id().get(),
                destination.task_id().get(),
                stream.destination_node().get(),
                details(),
            )
        });
    }

    pub(in crate::runtime) fn observed_at(&self) -> Option<u128> {
        self.observer
            .as_ref()
            .map(|observer| observer.origin.elapsed().as_nanos())
    }

    pub(super) fn observe_consumed(
        &self,
        stream: ExchangeStreamIdentity,
        facts: ExchangeStreamFacts,
    ) {
        let (Some(observer), Some(ExchangeUnitCloseDisposition::Consumed { final_sequence })) =
            (&self.observer, facts.receiver_closed)
        else {
            return;
        };
        let source = stream.source().task();
        let destination = stream.destination();
        let execution = destination.query_execution_id();
        emit_exchange_snapshot_marker(Some(observer.observer.as_ref()), || {
            format!(
                "event=receiver_consumed execution_id={}:{}:{} source={} source_stage={} source_task={} destination={} destination_stage={} destination_task={} node_id={} sender_ordinal={} sequence={}",
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get(),
                source.worker_process_id(),
                source.stage_id().get(),
                source.task_id().get(),
                destination.worker_process_id(),
                destination.stage_id().get(),
                destination.task_id().get(),
                stream.destination_node().get(),
                stream.source().sender_ordinal(),
                final_sequence.get(),
            )
        });
    }
}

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

//! Coordinator-only Runtime Filter terminal projection.
//!
//! Participant admission and de-duplication belong to the caller.  This module
//! deliberately only reads the set it is handed: it preserves each
//! participant's validated wire facts and computes diagnostic query totals
//! without introducing another owner of participant identity.

use novarocks_cluster_types::WorkerProcessId;
#[derive(Clone, Debug, PartialEq)]
pub struct TerminalChannel {
    pub channel_binding_id: u32,
    pub channel_id: u32,
    pub install_state: &'static str,
    pub terminal_state: &'static str,
    pub latest_published_logical_version: Option<u64>,
    pub published_count: u64,
    pub completed_count: u64,
    pub unavailable_count: u64,
    pub cancelled_count: u64,
}
#[derive(Clone, Debug, PartialEq)]
pub struct TerminalProducerStream {
    pub channel_binding_id: u32,
    pub channel_id: u32,
    pub producer_task_key: novarocks_cluster_types::UniqueId,
    pub partition_id: u32,
    pub latest_accepted_sequence: Option<u64>,
    pub accepted_count: u64,
    pub duplicate_count: u64,
    pub stale_count: u64,
    pub conflict_count: u64,
    pub resource_limit_count: u64,
}
#[derive(Clone, Debug, PartialEq)]
pub struct TerminalTransportRoute {
    pub channel_binding_id: u32,
    pub channel_id: u32,
    pub route_edge_id: u64,
    pub sent_count: u64,
    pub sent_bytes: u64,
    pub retried_count: u64,
    pub retried_bytes: u64,
    pub acked_count: u64,
    pub acked_bytes: u64,
    pub fail_open_count: u64,
    pub fail_open_bytes: u64,
}
#[derive(Clone, Debug, PartialEq)]
pub struct TerminalConsumer {
    pub channel_binding_id: u32,
    pub channel_id: u32,
    pub consumer_binding_id: u32,
    pub task_key: novarocks_cluster_types::UniqueId,
    pub latest_delivered_logical_version: Option<u64>,
    pub latest_applied_logical_version: Option<u64>,
    pub subscription_terminal: &'static str,
    pub row_evaluations: u64,
    pub input_rows: u64,
    pub output_rows: u64,
}

/// A deterministic, query-scoped projection of Runtime Filter terminal facts.
#[derive(Clone, Debug, PartialEq)]
pub struct RuntimeFilterTerminalRollup {
    /// In the order the caller supplied the contributions.
    pub participants: Vec<RuntimeFilterParticipantTerminalTelemetry>,
    pub totals: RuntimeFilterTerminalTotalsTelemetry,
}

/// Participant identity prefixes every owner-local Runtime Filter detail.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct RuntimeFilterTerminalParticipant {
    pub process_id: WorkerProcessId,
}

/// The explicit P2 telemetry variant emitted by one terminal participant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RuntimeFilterTerminalUnavailable {
    pub stage: String,
    pub code: String,
}

/// One participant's complete terminal telemetry.
#[derive(Clone, Debug, PartialEq)]
pub struct RuntimeFilterParticipantTerminalTelemetry {
    pub participant: RuntimeFilterTerminalParticipant,
    pub telemetry: RuntimeFilterParticipantTerminalTelemetryValue,
}

/// Available details retain the original participant facts; unavailable
/// telemetry never pretends that an empty contribution was observed.
#[derive(Clone, Debug, PartialEq)]
pub enum RuntimeFilterParticipantTerminalTelemetryValue {
    Available(RuntimeFilterParticipantTerminalDetails),
    Unavailable(RuntimeFilterTerminalUnavailable),
}

/// All four participant-local Runtime Filter sections.
///
/// The enclosing participant identity is the required prefix for every leaf.
#[derive(Clone, Debug, PartialEq)]
pub struct RuntimeFilterParticipantTerminalDetails {
    pub channels: Vec<TerminalChannel>,
    pub producer_streams: Vec<TerminalProducerStream>,
    pub transport_routes: Vec<TerminalTransportRoute>,
    pub consumers: Vec<TerminalConsumer>,
}

/// Query totals are diagnostic-only: either the complete checked sum or an
/// explicit reason why no honest total can be represented.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RuntimeFilterTerminalTotalsTelemetry {
    Available(RuntimeFilterTerminalTotals),
    Unavailable(RuntimeFilterTerminalTotalsUnavailable),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeFilterTerminalTotalsUnavailable {
    ParticipantTelemetryUnavailable,
    CounterOverflow,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RuntimeFilterTerminalTotals {
    pub channels: RuntimeFilterTerminalChannelTotals,
    pub producer_streams: RuntimeFilterTerminalProducerStreamTotals,
    pub transport_routes: RuntimeFilterTerminalTransportRouteTotals,
    pub consumers: RuntimeFilterTerminalConsumerTotals,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RuntimeFilterTerminalChannelTotals {
    pub count: u64,
    pub published_count: u64,
    pub completed_count: u64,
    pub unavailable_count: u64,
    pub cancelled_count: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RuntimeFilterTerminalProducerStreamTotals {
    pub count: u64,
    pub accepted_count: u64,
    pub duplicate_count: u64,
    pub stale_count: u64,
    pub conflict_count: u64,
    pub resource_limit_count: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RuntimeFilterTerminalTransportRouteTotals {
    pub count: u64,
    pub sent_count: u64,
    pub sent_bytes: u64,
    pub retried_count: u64,
    pub retried_bytes: u64,
    pub acked_count: u64,
    pub acked_bytes: u64,
    pub fail_open_count: u64,
    pub fail_open_bytes: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RuntimeFilterTerminalConsumerTotals {
    pub count: u64,
    pub row_evaluations: u64,
    pub input_rows: u64,
    pub output_rows: u64,
}

pub fn rollup_projected_node_execution_contributions(
    participants: Vec<RuntimeFilterParticipantTerminalTelemetry>,
) -> RuntimeFilterTerminalRollup {
    let mut totals = RuntimeFilterTerminalTotals::default();
    let mut unavailable = None;
    for participant in &participants {
        match &participant.telemetry {
            RuntimeFilterParticipantTerminalTelemetryValue::Available(details) => {
                if unavailable.is_none() && add_contribution_totals(&mut totals, details).is_err() {
                    unavailable = Some(RuntimeFilterTerminalTotalsUnavailable::CounterOverflow);
                }
            }
            RuntimeFilterParticipantTerminalTelemetryValue::Unavailable(_) => {
                unavailable =
                    Some(RuntimeFilterTerminalTotalsUnavailable::ParticipantTelemetryUnavailable);
            }
        }
    }
    RuntimeFilterTerminalRollup {
        participants,
        totals: match unavailable {
            Some(reason) => RuntimeFilterTerminalTotalsTelemetry::Unavailable(reason),
            None => RuntimeFilterTerminalTotalsTelemetry::Available(totals),
        },
    }
}

fn add_contribution_totals(
    totals: &mut RuntimeFilterTerminalTotals,
    contribution: &RuntimeFilterParticipantTerminalDetails,
) -> Result<(), ()> {
    for channel in &contribution.channels {
        checked_add(&mut totals.channels.count, 1)?;
        checked_add(
            &mut totals.channels.published_count,
            channel.published_count,
        )?;
        checked_add(
            &mut totals.channels.completed_count,
            channel.completed_count,
        )?;
        checked_add(
            &mut totals.channels.unavailable_count,
            channel.unavailable_count,
        )?;
        checked_add(
            &mut totals.channels.cancelled_count,
            channel.cancelled_count,
        )?;
    }
    for stream in &contribution.producer_streams {
        checked_add(&mut totals.producer_streams.count, 1)?;
        checked_add(
            &mut totals.producer_streams.accepted_count,
            stream.accepted_count,
        )?;
        checked_add(
            &mut totals.producer_streams.duplicate_count,
            stream.duplicate_count,
        )?;
        checked_add(&mut totals.producer_streams.stale_count, stream.stale_count)?;
        checked_add(
            &mut totals.producer_streams.conflict_count,
            stream.conflict_count,
        )?;
        checked_add(
            &mut totals.producer_streams.resource_limit_count,
            stream.resource_limit_count,
        )?;
    }
    for route in &contribution.transport_routes {
        checked_add(&mut totals.transport_routes.count, 1)?;
        checked_add(&mut totals.transport_routes.sent_count, route.sent_count)?;
        checked_add(&mut totals.transport_routes.sent_bytes, route.sent_bytes)?;
        checked_add(
            &mut totals.transport_routes.retried_count,
            route.retried_count,
        )?;
        checked_add(
            &mut totals.transport_routes.retried_bytes,
            route.retried_bytes,
        )?;
        checked_add(&mut totals.transport_routes.acked_count, route.acked_count)?;
        checked_add(&mut totals.transport_routes.acked_bytes, route.acked_bytes)?;
        checked_add(
            &mut totals.transport_routes.fail_open_count,
            route.fail_open_count,
        )?;
        checked_add(
            &mut totals.transport_routes.fail_open_bytes,
            route.fail_open_bytes,
        )?;
    }
    for consumer in &contribution.consumers {
        checked_add(&mut totals.consumers.count, 1)?;
        checked_add(
            &mut totals.consumers.row_evaluations,
            consumer.row_evaluations,
        )?;
        checked_add(&mut totals.consumers.input_rows, consumer.input_rows)?;
        checked_add(&mut totals.consumers.output_rows, consumer.output_rows)?;
    }
    Ok(())
}

fn checked_add(current: &mut u64, delta: u64) -> Result<(), ()> {
    *current = current.checked_add(delta).ok_or(())?;
    Ok(())
}

use novarocks_execution_types::QueryExecutionId;
/// Immutable, query-scoped terminal convergence evidence. It is intentionally
/// produced by the attempt that owns the execution id, never reconstructed
/// from process metrics or logs.
#[derive(Clone, Debug, PartialEq)]
pub struct QueryLifecycleConvergenceSnapshot {
    pub execution_id: QueryExecutionId,
    pub primary_error: Option<String>,
    /// Original attempt terminal input, not a second logical failure acceptor.
    pub failure: Option<novarocks_coordination_types::ExecutionFailureInput>,
    /// Set only after the original convergence future returned proof.
    pub worker_node_executions_converged: bool,
    /// Runtime Filter terminal facts are normalized only from a complete set
    /// of participant contributions. The unavailable variant records why no
    /// such set existed for this attempt.
    pub runtime_filter: RuntimeFilterTerminalRollupSnapshot,
}

#[derive(Clone, Debug, PartialEq)]
#[expect(
    clippy::large_enum_variant,
    reason = "The available variant owns the complete terminal runtime-filter snapshot."
)]
pub enum RuntimeFilterTerminalRollupSnapshot {
    Available(RuntimeFilterTerminalRollup),
    Unavailable(RuntimeFilterTerminalRollupUnavailable),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeFilterTerminalRollupUnavailable {
    TerminalOutcomesIncomplete,
}

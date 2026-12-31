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

//! Exchange acceptance uses the real Unit path and the original owners.
//! Receive windows cover granted and unclaimed wire payload bytes.
//! A missing or contended snapshot is unavailable.

use super::connector::{
    await_resource_convergence, connector_launch_config, create_catalog, create_warehouse,
    require_three_backends, resource_baseline,
};
use super::mv_uea7::ManagedMvRestFixture;
use super::sql_execution_controls::{SelectedStatement, SqlIntentOwner, StatementSpec};
use crate::actors::sql::{self, SqlSession, StatementFailure, StatementResult, TrinoValue};
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use crate::scenario::{ScenarioDeclaration, ScenarioFixture, ScenarioObservation};
use crate::scenarios::declarations::DOCKER_ENVIRONMENT;
use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::isolated_iceberg_rest::LocalWarehouseRestFixture;
use novarocks_cluster_harness::rpc_root_reply_fault::{
    ExchangeFaultAction, ExchangeFaultCandidate, ExchangeFaultObservation, ExchangeFaultSelector,
    RootReplyFaultBounds, RootReplyFaultControl,
};
use novarocks_cluster_harness::{
    CrossProcessRootReplyFaultConfig, CrossProcessRpcFaultProxyConfig, LaunchProfile,
    QueryLifecycleStatementObservation, TestClusterOwner,
};
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use novarocks_test_trino_client::{CancelHandle, TrinoError};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Mutex, MutexGuard, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

#[path = "exchange_flow_cte_retained.rs"]
mod cte_retained;
#[path = "merging_exchange.rs"]
pub(super) mod merging_exchange;

const REQUIRED_BACKENDS: usize = 3;

const CATALOG: &str = "exchange_flow";
const DATABASE: &str = "flow";
const TABLE: &str = "rows";
const BROADCAST_BUILD: &str = "broadcast_build";
const FILES: i64 = 6;
// With two minimum-weight files per sender, a sorted output exceeds one
// 8192-row Task page and the sealed backlog still fits 128 KiB of credit.
const ROWS_PER_FILE: i64 = 4608;
const BROADCAST_BUILD_ROWS_PER_FILE: i64 = 2048;
const ROWS: i64 = FILES * ROWS_PER_FILE;
const TRANSPORT_MILLIS: u64 = 1000;
const RECEIVE_WINDOW_BYTES: u64 = 32 * 1024;
const BOUNDED_RECEIVE_WINDOW_BYTES: u64 = 16 * 1024;
const REPLAY_RECEIVE_WINDOW_BYTES: u64 = 128 * 1024;
const SEND_BUFFER_BYTES: u64 = 256 * 1024;
// One 4608-row BIGINT file supplies about 12 KiB per group on a
// three-destination shuffle, above its share of the 8 KiB budget.
// Each sender scans two files, so its successor can wait for receive credit.
const PARTITIONING_BUFFER_BYTES: u64 = 8192;
const HELD_BACKEND: usize = 0;
const RECEIVER_HOLD: &str =
    novarocks_dev_controls::QueryLifecycleFaultKind::ExchangeDeliveryReceiverHold.as_str();
const REPLAY_SEND_HOLD: &str =
    novarocks_dev_controls::QueryLifecycleFaultKind::ExchangeDeliverBeforeDemandHold.as_str();
const HOLD: Duration = Duration::from_millis(2500);
const POLL: Duration = Duration::from_millis(20);

#[derive(Clone, Debug, Serialize)]
pub(super) struct FlowSnapshot {
    pub(super) backend_index: usize,
    pub(super) granted_not_received_bytes: u64,
    pub(super) received_not_claimed_bytes: u64,
    pub(super) max_instance_window_used_bytes: u64,
    pub(super) receive_window_bytes: u64,
    pub(super) retained_send_buffer_bytes: u64,
    pub(super) send_buffer_threshold_bytes: u64,
    pub(super) preparing: u64,
    pub(super) decoding: u64,
    pub(super) pending_demands: u64,
    pub(super) live_instances: u64,
    pub(super) closed_instances: u64,
    pub(super) transport_timeout_ms: u64,
    pub(super) replays: u64,
    pub(super) calls: u64,
    pub(super) bytes: u64,
    pub(super) waiting_streams: u64,
    pub(super) send_data_rpcs: u64,
    pub(super) send_units: u64,
    pub(super) send_replay_units: u64,
    pub(super) send_wire_bytes: u64,
    pub(super) send_replay_wire_bytes: u64,
    pub(super) credit_publications: u64,
    pub(super) standalone_backlogs: u64,
    pub(super) standalone_ends: u64,
    pub(super) piggybacked_backlogs: u64,
    pub(super) piggybacked_ends: u64,
}

impl FlowSnapshot {
    fn idle(&self) -> bool {
        self.granted_not_received_bytes == 0
            && self.received_not_claimed_bytes == 0
            && self.retained_send_buffer_bytes == 0
            && self.preparing == 0
            && self.decoding == 0
            && self.pending_demands == 0
            && self.calls == 0
            && self.bytes == 0
            && self.waiting_streams == 0
    }
}

pub(super) fn metric(text: &str, name: &str, label: Option<(&str, &str)>) -> Result<u64> {
    let mut found = None;
    for line in text.lines().filter(|line| !line.starts_with('#')) {
        let mut parts = line.split_whitespace();
        let Some(identity) = parts.next() else {
            continue;
        };
        let (family, labels) = identity
            .split_once('{')
            .map_or((identity, None), |(family, labels)| {
                (family, Some(labels.trim_end_matches('}')))
            });
        if family != name {
            continue;
        }
        let selected = match (label, labels) {
            (None, None) => true,
            (Some((key, value)), Some(labels)) => labels
                .split(',')
                .any(|entry| entry == format!("{key}=\"{value}\"")),
            _ => false,
        };
        if !selected {
            continue;
        }
        ensure!(
            found.is_none(),
            "duplicate Prometheus metric {name} {label:?}"
        );
        let value = parts
            .next()
            .with_context(|| format!("Prometheus metric {name} has no value"))?
            .parse::<f64>()?;
        ensure!(
            value.is_finite() && value >= 0.0 && value.fract() == 0.0 && value < u64::MAX as f64,
            "invalid Prometheus metric {name}={value}"
        );
        found = Some(value as u64);
    }
    found.with_context(|| format!("missing Prometheus metric {name} {label:?}"))
}

/// None preserves the original author's explicitly unavailable snapshot.
pub(super) fn flow_snapshots(context: &mut ScenarioContext) -> Result<Option<Vec<FlowSnapshot>>> {
    let mut snapshots = Vec::new();
    for index in 0..context.handle().be_count() {
        let text = context.handle().worker_metrics_text(index)?;
        match metric(&text, "novarocks_exchange_flow_snapshot_available", None)? {
            0 => return Ok(None),
            1 => {}
            other => bail!("invalid Exchange snapshot availability: {other}"),
        }
        let operation = |state| {
            metric(
                &text,
                "novarocks_exchange_flow_operations",
                Some(("state", state)),
            )
        };
        let receive = |state| {
            metric(
                &text,
                "novarocks_exchange_receive_window_bytes",
                Some(("state", state)),
            )
        };
        let send = |state| {
            metric(
                &text,
                "novarocks_exchange_send_buffer_bytes",
                Some(("state", state)),
            )
        };
        let activity = |name| {
            metric(
                &text,
                "novarocks_exchange_send_activity",
                Some(("resource", name)),
            )
        };
        let send_event = |event| {
            metric(
                &text,
                "novarocks_exchange_send_events_total",
                Some(("event", event)),
            )
        };
        let send_bytes = |kind| {
            metric(
                &text,
                "novarocks_exchange_send_wire_bytes_total",
                Some(("kind", kind)),
            )
        };
        let snapshot = FlowSnapshot {
            backend_index: index,
            granted_not_received_bytes: receive("granted_not_received")?,
            received_not_claimed_bytes: receive("received_not_claimed")?,
            max_instance_window_used_bytes: receive("max_instance_used")?,
            receive_window_bytes: receive("limit_per_instance")?,
            retained_send_buffer_bytes: send("retained")?,
            send_buffer_threshold_bytes: send("threshold_per_output")?,
            preparing: operation("preparing")?,
            decoding: operation("decoding")?,
            pending_demands: operation("pending_demands")?,
            live_instances: operation("live_instances")?,
            closed_instances: operation("closed_instances")?,
            transport_timeout_ms: metric(
                &text,
                "novarocks_exchange_flow_limits",
                Some(("limit", "transport_timeout_ms")),
            )?,
            replays: metric(&text, "novarocks_exchange_unit_replays_total", None)?,
            calls: activity("calls")?,
            bytes: activity("bytes")?,
            waiting_streams: activity("waiting_streams")?,
            send_data_rpcs: send_event("data_rpcs")?,
            send_units: send_event("data_units")?,
            send_replay_units: send_event("replay_units")?,
            send_wire_bytes: send_bytes("all")?,
            send_replay_wire_bytes: send_bytes("replay")?,
            credit_publications: metric(
                &text,
                "novarocks_exchange_credit_events_total",
                Some(("event", "credit_publications")),
            )?,
            standalone_backlogs: send_event("standalone_backlogs")?,
            standalone_ends: send_event("standalone_ends")?,
            piggybacked_backlogs: send_event("piggybacked_backlogs")?,
            piggybacked_ends: send_event("piggybacked_ends")?,
        };
        ensure!(
            snapshot.receive_window_bytes > 0
                && snapshot.send_buffer_threshold_bytes > 0
                && snapshot.transport_timeout_ms > 0,
            "invalid actual Exchange limits: {snapshot:?}"
        );
        ensure!(
            snapshot.max_instance_window_used_bytes
                <= snapshot
                    .granted_not_received_bytes
                    .saturating_add(snapshot.received_not_claimed_bytes),
            "an Exchange instance exceeds total outstanding bytes on its backend: {snapshot:?}"
        );
        snapshots.push(snapshot);
    }
    Ok(Some(snapshots))
}

pub(super) fn await_flow_idle(context: &mut ScenarioContext) -> Result<Vec<FlowSnapshot>> {
    loop {
        context.remaining("await returned Exchange credit and actual call guards exiting")?;
        if let Some(snapshots) = flow_snapshots(context)?
            && snapshots.iter().all(FlowSnapshot::idle)
        {
            return Ok(snapshots);
        }
        thread::park_timeout(POLL);
    }
}

pub(super) fn retain(context: &ScenarioContext, name: &str, value: &impl Serialize) -> Result<()> {
    std::fs::write(
        context.scenario_root().join(name),
        serde_json::to_vec_pretty(value)?,
    )?;
    Ok(())
}

fn combine<T>(primary: Result<T>, cleanup: Result<()>) -> Result<T> {
    match (primary, cleanup) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
        (Err(primary), Err(cleanup)) => Err(ExchangeFailure { primary, cleanup }.into()),
    }
}
struct ExchangeFailure {
    primary: anyhow::Error,
    cleanup: anyhow::Error,
}
impl std::fmt::Display for ExchangeFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}; original Exchange scenario cleanup: {}",
            self.primary, self.cleanup
        )
    }
}
impl std::fmt::Debug for ExchangeFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
impl std::error::Error for ExchangeFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.primary.as_ref())
    }
}

/// The scenario owns and joins this original query job on every path.
pub(super) struct QueryJob {
    client_query_id: String,
    cancel: CancelHandle,
    selected: SelectedStatement,
    observation: QueryLifecycleStatementObservation,
    result: Option<mpsc::Receiver<std::result::Result<StatementResult, StatementFailure>>>,
    actor: Option<JoinHandle<Result<()>>>,
    deadline: Instant,
    settled: bool,
}

impl QueryJob {
    pub(super) fn start(
        context: &mut ScenarioContext,
        selected: SelectedStatement,
        settings: Vec<String>,
    ) -> Result<Self> {
        let deadline = context.deadline();
        let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
        for setting in settings {
            session.execute(setting)?;
        }
        // This exact query is registered before any GET. Save its cancellation
        // owner immediately; dropping a Pending is not server cancellation.
        let pending = session.submit(&selected.sql)?;
        let cancel = pending.cancel_handle();
        let client_query_id = pending.query_id.clone();
        let (pending, observation) = selected.arm_pending(context, pending, &selected.sql)?;
        let (result_tx, result) = mpsc::sync_channel(1);
        let actor = match thread::Builder::new()
            .name("exchange-flow-selected-sql".into())
            .spawn(move || {
                let outcome = session.run_pending(pending);
                match result_tx.send(outcome) {
                    Ok(()) => Ok(()),
                    Err(mpsc::SendError(Err(actual))) => Err(actual.into()),
                    Err(mpsc::SendError(Ok(_))) => {
                        bail!("original Exchange SQL result owner closed before delivery")
                    }
                }
            }) {
            Ok(actor) => actor,
            Err(primary) => {
                let cancelled = cancel.delete(deadline).map_err(Into::into);
                let drained = context
                    .handle()
                    .drain_query_lifecycle_statement_binding(&observation, deadline);
                return combine(Err(primary.into()), combine(cancelled, drained));
            }
        };
        Ok(Self {
            client_query_id,
            cancel,
            selected,
            observation,
            result: Some(result),
            actor: Some(actor),
            deadline,
            settled: false,
        })
    }

    pub(super) fn is_in_flight(&self) -> bool {
        self.actor
            .as_ref()
            .is_some_and(|actor| !actor.is_finished())
    }

    pub(super) fn has_unjoined_client(&self) -> bool {
        self.actor.is_some()
    }

    /// The original FE is gone, so finish the client without issuing a new
    /// control request against its successor.
    pub(super) fn finish_after_coordinator_exit(&mut self, deadline: Instant) -> Result<Value> {
        let receiver = self
            .result
            .take()
            .context("original client already consumed")?;
        let outcome = receiver.recv_timeout(deadline.saturating_duration_since(Instant::now()));
        let actor = self
            .actor
            .take()
            .context("original client already joined")?;
        let joined = join_actor(actor);
        self.settled = true;
        let result = combine(outcome.context("receive original client result"), joined)?;
        match result {
            Err(error @ StatementFailure::Transport(_)) => Ok(json!({
                "client_query_id": self.client_query_id,
                "outcome": "transport_failure",
                "failure": error,
            })),
            actual => bail!("expected original client transport failure: {actual:?}"),
        }
    }

    fn cancel(&self) -> Result<()> {
        self.cancel.delete(self.deadline).map_err(Into::into)
    }

    fn finish(&mut self, context: &mut ScenarioContext, expected: Outcome) -> Result<Value> {
        self.finish_with_rows(context, expected, ROWS)
    }

    fn finish_with_rows(
        &mut self,
        context: &mut ScenarioContext,
        expected: Outcome,
        expected_rows: i64,
    ) -> Result<Value> {
        let receiver = self
            .result
            .take()
            .context("Exchange SQL outcome already consumed")?;
        let mut sql_terminal = false;
        let mut consumed = false;
        let mut primary = (|| -> Result<Value> {
            let actual = receiver
                .recv_timeout(context.remaining("receive original Exchange SQL outcome")?)?;
            consumed = true;
            sql_terminal = matches!(&actual, Ok(_) | Err(StatementFailure::Trino(_)));
            match (expected, actual) {
                (Outcome::Ordered { skip, take }, Ok(result)) => {
                    let rows = sql::integer_column(&result)?;
                    ensure!(
                        rows.iter().copied().eq(skip + 1..=ROWS.min(skip + take)),
                        "ordered Exchange returned a wrong position, duplicate or missing row"
                    );
                    Ok(
                        json!({"outcome":"rows","client_query_id":self.client_query_id,
                        "rows":rows.len(),"first":rows.first(),"last":rows.last(),"offset":skip,"limit":take}),
                    )
                }
                (Outcome::Rows, Ok(result)) => {
                    let mut rows = sql::integer_column(&result)?;
                    rows.sort_unstable();
                    ensure!(
                        rows.len() == expected_rows as usize,
                        "Exchange result row cardinality changed"
                    );
                    ensure!(
                        rows.iter().copied().eq(1..=expected_rows),
                        "Exchange result contains a missing, repeated or wrong row"
                    );
                    Ok(
                        json!({"outcome":"rows","client_query_id":self.client_query_id,"rows":expected_rows,"independent_oracle":"every integer from one through the fixture cardinality exactly once"}),
                    )
                }
                (Outcome::Deadline, Err(failure)) => {
                    let error = expected_failure(failure, Outcome::Deadline)?;
                    Ok(
                        json!({"outcome":"query_deadline","client_query_id":self.client_query_id,
                        "trino_error_code":error.error_code,"trino_error_name":error.error_name,
                        "trino_error_type":error.error_type,"message":error.message}),
                    )
                }
                (Outcome::Cancelled, Err(failure)) => {
                    let error = expected_failure(failure, Outcome::Cancelled)?;
                    // Direct DELETE owns a typed protocol cancellation. Its
                    // original public message has no promised NovaCode prefix;
                    // the same-query Execution observation proves owner exit.
                    Ok(
                        json!({"outcome":"query_cancelled","client_query_id":self.client_query_id,
                        "trino_error_code":error.error_code,"trino_error_name":error.error_name,
                        "trino_error_type":error.error_type,"message":error.message}),
                    )
                }
                (Outcome::QueryMemoryLimitPerNode(..), Err(failure)) => {
                    let error = expected_failure(failure, expected)?;
                    Ok(
                        json!({"outcome":"query_memory_limit_per_node","client_query_id":self.client_query_id,
                        "trino_error_code":error.error_code,"trino_error_name":error.error_name,
                        "trino_error_type":error.error_type,"message":error.message}),
                    )
                }
                (_, Err(error)) => Err(error.into()),
                (_, Ok(_)) => {
                    bail!("selected Exchange SQL succeeded instead of its declared terminal")
                }
            }
        })();
        let mut cleanup = Ok(());
        if primary.is_err() && !sql_terminal {
            cleanup = self.cancel();
            if cleanup.is_err() {
                cleanup = combine(cleanup, context.shutdown());
            }
        }
        if let Some(actor) = self.actor.take() {
            cleanup = combine(cleanup, join_actor(actor));
        }
        // Keep a late original result even when the original wait failed.
        // It remains cleanup evidence after that earlier primary failure.
        if !consumed && let Ok(Err(actual)) = receiver.try_recv() {
            cleanup = combine(cleanup, Err(actual.into()));
        }
        let terminal = context
            .handle()
            .await_query_lifecycle_statement_observation(
                &self.observation,
                matches!(expected, Outcome::Rows | Outcome::Ordered { .. }) && primary.is_ok(),
                self.deadline,
            );
        cleanup = combine(cleanup, terminal.and_then(|terminal| {
            if let Outcome::QueryMemoryLimitPerNode(limit, held_producer, artifact) = expected {
                let Some(novarocks_cluster_harness::QueryLifecycleFailureSite::Task {
                    identity,
                    phase: novarocks_execution_types::TaskFailurePhase::Execution,
                }) = terminal.failure_site.as_ref() else {
                    bail!("the per-node query memory limit did not originate during Task execution: {terminal:?}");
                };
                ensure!(
                    identity.query_execution_id() == held_producer.query_execution_id()
                        && identity.worker_process_id() == held_producer.worker_process_id(),
                    "the per-node query memory limit did not originate in the held attempt on its Worker: {terminal:?}"
                );
                let fact = terminal.failure_fact.context("original per-node query memory limit fact is absent")?;
                super::execution_failure::assert_query_memory_per_node_fact(fact, terminal.failure_detail.as_deref(), limit)?;
                let detail = terminal.failure_detail.as_deref().context("original memory failure detail")?;
                let memory = novarocks_execution_types::local_memory::LocalMemoryLimitFacts::from_failure(fact,detail)
                    .context("original query memory refusal")?;
                let resource = fact.resource().expect("checked per-node query memory limit resources");
                ensure!(
                    terminal.worker_node_executions_converged,
                    "the refused query did not converge its original Worker owners: {terminal:?}"
                );
                let query_memory_limit_per_node = json!({
                    "failure_site": format!("{:?}", terminal.failure_site),
                    "query_id": identity.query_execution_id().query_id().to_string(),
                    "attempt_id": identity.query_execution_id().attempt_id().get(),
                    "worker_process_id": identity.worker_process_id().to_string(),
                    "stage": identity.stage_id().get(),
                    "task": identity.task_id().get(),
                    "failure_fact": format!("{fact:?}"),
                    "failure_detail": detail,
                    "allocated_bytes": memory.allocated_bytes,
                    "committed_bytes": resource.committed,
                    "limit_bytes": resource.limit,
                    "requested": resource.requested,
                    "required_growth": resource.required_growth,
                    "live": resource.live,
                    "worker_node_executions_converged": terminal.worker_node_executions_converged,
                });
                retain(context, artifact, &query_memory_limit_per_node)?;
                if let Ok(primary) = &mut primary {
                    primary["query_memory_limit_per_node"] = query_memory_limit_per_node;
                }
            }
            Ok(())
        }));
        cleanup = combine(
            cleanup,
            context
                .handle()
                .drain_query_lifecycle_statement_binding(&self.observation, self.deadline),
        );
        self.settled = true;
        combine(primary, cleanup)
    }

    pub(super) fn settle(&mut self, context: &mut ScenarioContext) -> Result<()> {
        if self.settled {
            return Ok(());
        }
        let mut cleanup = Ok(());
        // A finished local worker may still have an unknown HTTP/transport
        // outcome. The original handle cancels only its known continuation;
        // completed typed results have already cleared that URI.
        cleanup = combine(cleanup, self.cancel());
        if cleanup.is_err() {
            cleanup = combine(cleanup, context.shutdown());
        }
        if let Some(actor) = self.actor.take() {
            cleanup = combine(cleanup, join_actor(actor));
        }
        if let Some(receiver) = self.result.take()
            && let Ok(Err(actual)) = receiver.try_recv()
        {
            cleanup = combine(cleanup, Err(actual.into()));
        }
        cleanup = combine(
            cleanup,
            context
                .handle()
                .drain_query_lifecycle_statement_binding(&self.observation, self.deadline),
        );
        self.settled = true;
        cleanup
    }
}

impl Drop for QueryJob {
    fn drop(&mut self) {
        if let Some(actor) = self.actor.take() {
            if !self.settled {
                let _ = self.cancel();
            }
            let _ = join_actor(actor);
        }
    }
}

fn join_actor(actor: JoinHandle<Result<()>>) -> Result<()> {
    actor
        .join()
        .map_err(|payload| anyhow::Error::new(ExchangePanic(std::sync::Mutex::new(payload))))?
}

struct ExchangePanic(std::sync::Mutex<Box<dyn std::any::Any + Send>>);
impl std::fmt::Display for ExchangePanic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let _ = &self.0;
        f.write_str("original Exchange SQL actor panicked; payload retained")
    }
}
impl std::fmt::Debug for ExchangePanic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
impl std::error::Error for ExchangePanic {}

fn expected_failure(failure: StatementFailure, expected: Outcome) -> Result<TrinoError> {
    match failure {
        StatementFailure::Trino(error)
            if match expected {
                Outcome::Deadline => {
                    error.error_code == 131075
                        && error.error_name == "EXCEEDED_TIME_LIMIT"
                        && error.error_type == "INSUFFICIENT_RESOURCES"
                        && error
                            .message
                            .starts_with("[query.execution.deadline_exceeded] ")
                }
                Outcome::Cancelled => {
                    error.error_code == 3
                        && error.error_name == "USER_CANCELED"
                        && error.error_type == "USER_ERROR"
                }
                Outcome::QueryMemoryLimitPerNode(..) => {
                    super::execution_failure::assert_query_memory_per_node_error(&error).is_ok()
                }
                Outcome::Rows | Outcome::Ordered { .. } => false,
            } =>
        {
            Ok(error)
        }
        actual => Err(anyhow::Error::new(actual)
            .context("selected Exchange SQL did not return its original declared terminal")),
    }
}

#[derive(Clone, Copy)]
enum Outcome {
    Rows,
    Ordered { skip: i64, take: i64 },
    QueryMemoryLimitPerNode(u64, novarocks_execution_types::TaskIdentity, &'static str),
    Deadline,
    Cancelled,
}

pub(super) type FileGeometryRow = (i32, String, String, i64, i64);

pub(super) fn file_geometry(result: &StatementResult) -> Result<Vec<FileGeometryRow>> {
    ensure!(
        result.is_result_set() && result.columns.len() == 5,
        "Exchange file geometry must be the original five-column result set"
    );
    let names = result
        .columns
        .iter()
        .map(|column| column.name.as_str())
        .collect::<Vec<_>>();
    ensure!(
        names
            == [
                "content",
                "file_path",
                "file_format",
                "record_count",
                "file_size_in_bytes"
            ],
        "Exchange file geometry declaration changed: {names:?}"
    );
    result
        .rows
        .iter()
        .map(|row| match row.as_slice() {
            [
                TrinoValue::Integer(content),
                TrinoValue::Text(path),
                TrinoValue::Text(format),
                TrinoValue::Integer(records),
                TrinoValue::Integer(bytes),
            ] => Ok((
                i32::try_from(*content)?,
                path.clone(),
                format.clone(),
                *records,
                *bytes,
            )),
            _ => bail!("Exchange file geometry has NULL, wrong types or width: {row:?}"),
        })
        .collect()
}
fn plan_text(result: &StatementResult) -> Result<String> {
    ensure!(
        result.is_result_set() && result.columns.len() == 1,
        "Exchange EXPLAIN must retain its one text column"
    );
    ensure!(
        matches!(
            result.columns[0].type_signature.raw_type.as_str(),
            "varchar" | "char"
        ),
        "Exchange EXPLAIN column is not text"
    );
    result
        .rows
        .iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Text(text)] => Ok(text.clone()),
            _ => bail!("Exchange EXPLAIN changed text/NULL/cardinality: {row:?}"),
        })
        .collect::<Result<Vec<_>>>()
        .map(|lines| lines.join("\n"))
}

fn seed(
    context: &mut ScenarioContext,
    include_broadcast_build: bool,
    preconfigured: bool,
) -> Result<Option<LocalWarehouseRestFixture>> {
    let warehouse = (!preconfigured)
        .then(|| create_warehouse(context, "exchange-flow"))
        .transpose()?;
    let mut control =
        SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
    if let Some(local) = &warehouse {
        create_catalog(&mut control, CATALOG, local)?;
    }
    control.execute(format!("CREATE SCHEMA {CATALOG}.{DATABASE}"))?;
    // With six minimum-weight splits, the initial assignment gives each
    // of the three BE Tasks two files. A Parquet page belongs to one split.
    let files = seed_files(&mut control, TABLE, ROWS_PER_FILE)?;
    retain(context, "exchange-seed-file-geometry.json", &files)?;
    if include_broadcast_build {
        // Give each build sender multiple file batches while keeping the
        // build smaller than the probe so the optimizer can choose broadcast.
        let files = seed_files(&mut control, BROADCAST_BUILD, BROADCAST_BUILD_ROWS_PER_FILE)?;
        retain(
            context,
            "exchange-broadcast-build-file-geometry.json",
            &files,
        )?;
    }
    Ok(warehouse)
}

fn qualified_table(relation: &str) -> String {
    format!("{CATALOG}.{DATABASE}.{relation}")
}

fn seed_files(
    control: &mut SqlSession,
    relation: &str,
    rows_per_file: i64,
) -> Result<Vec<FileGeometryRow>> {
    let table = qualified_table(relation);
    control.execute(format!("CREATE TABLE {table} (k BIGINT NOT NULL)"))?;
    // Independent committed files make the scan eligible on the live BE
    // roster. Actual selected participants are checked, never guessed.
    for file in 0..FILES {
        let first = file * rows_per_file + 1;
        let last = first + rows_per_file - 1;
        control.execute(format!(
            "INSERT INTO {table} SELECT sequential_number FROM TABLE(sequence({first},{last}))"
        ))?;
    }
    let files = file_geometry(&control.execute(format!(
        "SELECT content,file_path,file_format,record_count,file_size_in_bytes FROM {CATALOG}.{DATABASE}.\"{relation}$files\" ORDER BY file_path"
    )).context("read original Exchange fixture file geometry")?)?;
    // Each file must receive Iceberg's minimum split weight, 0.05 of its
    // 128 MiB target.
    ensure!(
        files.len() == FILES as usize
            && files
                .iter()
                .all(|(content, _, format, rows, bytes)| *content == 0
                    && format == "PARQUET"
                    && *rows == rows_per_file
                    && *bytes > 0
                    && *bytes <= 128 * 1024 * 1024 / 20),
        "Exchange fixture {table} requires {FILES} {rows_per_file}-row, minimum-weight Parquet files: {files:?}"
    );
    Ok(files)
}

fn gather_sql() -> String {
    // A plain scan can deliver several root streams without an Exchange.
    // The original global ordering property requires a real singleton input.
    format!("SELECT k FROM {} ORDER BY k", qualified_table(TABLE))
}

fn join_sql() -> String {
    let table = qualified_table(TABLE);
    format!("SELECT p.k FROM {table} p JOIN {table} b ON p.k=b.k")
}

fn broadcast_join_sql() -> String {
    // Keep the full probe result and a smaller build with enough data to
    // occupy the configured Exchange windows.
    format!(
        "SELECT p.k FROM {} p LEFT JOIN {} b ON p.k=b.k",
        qualified_table(TABLE),
        qualified_table(BROADCAST_BUILD)
    )
}

pub(super) fn settings(partitioned: bool, seconds: u64) -> Vec<String> {
    vec![
        format!("SET SESSION query_max_run_time = '{seconds}s'"),
        format!(
            "SET SESSION join_distribution_type = '{}'",
            if partitioned {
                "PARTITIONED"
            } else {
                "BROADCAST"
            }
        ),
        // Exercise actual ordered join inputs, independently of optional RF
        // admission. The affected V3 RF suites cover that separate contract.
        "SET SESSION enable_dynamic_filtering = false".into(),
        // Gather unordered rows into one global sort.
        "SET SESSION distributed_sort = false".into(),
    ]
}

#[derive(Clone, Copy)]
enum Case {
    Merge(merging_exchange::Run),
    Bounded,
    CrossQuery,
    Replay,
    Rebuild,
    LongWait,
    Control,
}

struct ExchangeFlow {
    case: Case,
    intent: SqlIntentOwner,
    shared_warehouse: Mutex<Option<ManagedMvRestFixture>>,
}

pub(super) fn scenarios() -> Vec<Box<dyn Scenario>> {
    [
        Case::Bounded,
        Case::CrossQuery,
        Case::Replay,
        Case::Rebuild,
        Case::LongWait,
        Case::Control,
    ]
    .into_iter()
    .map(|case| Box::new(ExchangeFlow::new(case)) as Box<dyn Scenario>)
    .chain(cte_retained::scenarios())
    .collect()
}

impl ExchangeFlow {
    fn new(case: Case) -> Self {
        Self {
            case,
            intent: SqlIntentOwner::default(),
            shared_warehouse: Mutex::new(None),
        }
    }

    fn warehouse_profile(&self) -> ScenarioFixture {
        match self.case {
            Case::Merge(_) | Case::Bounded | Case::Replay => ScenarioFixture::PrivateWarehouseRest,
            _ => ScenarioFixture::PrivateLocalWarehouseRest,
        }
    }

    fn warehouse(&self) -> Result<MutexGuard<'_, Option<ManagedMvRestFixture>>> {
        self.shared_warehouse
            .lock()
            .map_err(|_| anyhow::anyhow!("Exchange warehouse lock poisoned"))
    }

    fn receive_window_bytes(&self) -> u64 {
        match self.case {
            // The selected shuffle stream holds two Units totaling about 22 KiB.
            // Keep one funded while its successor waits for receive credit.
            Case::Merge(run) => run.window(),
            Case::Bounded => BOUNDED_RECEIVE_WINDOW_BYTES,
            Case::Replay => REPLAY_RECEIVE_WINDOW_BYTES,
            _ => RECEIVE_WINDOW_BYTES,
        }
    }

    fn sqls(&self) -> Vec<String> {
        match self.case {
            Case::Merge(run) => run.queries(),
            Case::Bounded => vec![
                gather_sql(),
                broadcast_join_sql(),
                join_sql(),
                gather_sql(),
                gather_sql(),
                gather_sql(),
            ],
            Case::Control => vec![join_sql(), join_sql(), join_sql(), join_sql()],
            Case::CrossQuery => vec![join_sql(), join_sql()],
            Case::LongWait => vec![join_sql(), join_sql()],
            Case::Replay | Case::Rebuild => vec![gather_sql()],
        }
    }
}

fn exchange_launch_config(receive_window_bytes: u64) -> Result<ScenarioLaunchConfig> {
    let mut config = connector_launch_config();

    for (key, bytes) in [
        ("exchange.max-buffer-size", receive_window_bytes),
        ("sink.max-buffer-size", SEND_BUFFER_BYTES),
        (
            "driver.max-page-partitioning-buffer-size",
            PARTITIONING_BUFFER_BYTES,
        ),
    ] {
        config.config_overlay.set(
            RoleTarget::AllBe,
            RoleFile::Config,
            key,
            format!("{bytes}B"),
        );
    }

    config.config_overlay.set(
        RoleTarget::AllBe,
        RoleFile::Sidecar,
        "novarocks.runtime.exchange-transport-timeout-ms",
        TRANSPORT_MILLIS.to_string(),
    );
    config.rpc_root_reply_fault = Some(CrossProcessRootReplyFaultConfig {
        backend_indices: (0..3).collect(),
        bounds: RootReplyFaultBounds::default(),
    });
    config.fault_proxies = CrossProcessRpcFaultProxyConfig {
        // Keep the existing Root actor's separate Control TCP budget.
        backend_retained_byte_limits: (0..3).map(|index| (index, 1024 * 1024)).collect(),
    };
    Ok(config)
}

impl Scenario for ExchangeFlow {
    fn is_explicit_stage(&self) -> bool {
        matches!(self.case, Case::Merge(_))
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary(match self.case {
            Case::Merge(run) => return run.features(),
            Case::Bounded | Case::LongWait | Case::Control => "exchange.flow",
            Case::CrossQuery | Case::Replay | Case::Rebuild => "exchange.lifecycle",
        })
    }

    fn name(&self) -> &'static str {
        match self.case {
            Case::Merge(run) => run.name(),
            Case::Bounded => "exchange/bounded-backpressure",
            Case::CrossQuery => "exchange/cross-query-probe-build",
            Case::Replay => "exchange/unit-replay",
            Case::Rebuild => "exchange/grant-subscription-rebuild",
            Case::LongWait => "exchange/long-wait-without-idle-failure",
            Case::Control => "exchange/control-liveness",
        }
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::container(file!());
        if let Case::Merge(run) = self.case {
            declaration
                .owned_inputs
                .extend(run.declaration().owned_inputs);
            declaration = declaration.with_heavy(super::declarations::EXPLICIT_DISTRIBUTED);
        }
        declaration
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(self.warehouse_profile())
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "Task protocol and Exchange snapshots for the selected SQL and its original holds",
            ))
    }

    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }

    fn validate_runner_inputs(&self, profile: LaunchProfile) -> Result<()> {
        ensure!(
            profile == LaunchProfile::FaultScenario,
            "Exchange acceptance requires the authenticated fault-scenario profile"
        );
        Ok(())
    }

    fn launch_config(&self, _: &Path) -> Result<ScenarioLaunchConfig> {
        let mut config = exchange_launch_config(self.receive_window_bytes())?;
        if let Case::Merge(run) = self.case {
            run.configure(&mut config);
        }
        if matches!(self.case, Case::Control) {
            config.config_overlay.set(
                RoleTarget::AllBe,
                RoleFile::Sidecar,
                "novarocks.runtime.internal-communication-ingress.max-blocking-threads",
                "1",
            );
        }
        Ok(config)
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        crate::scenario::check_scenario_deadline(deadline)?;
        let mut config = self.launch_config(root)?;
        if self.warehouse_profile().uses_selected_object_store()
            && let Some(rest) = ManagedMvRestFixture::start_shared_warehouse(root, deadline)?
        {
            let mut owner = self.warehouse()?;
            ensure!(owner.is_none(), "Exchange warehouse launched twice");
            let fixture = owner.insert(rest);
            // Install the same catalog on every role before startup. Keep the
            // original exchange limits and both RPC fault configurations.
            let launch = fixture.static_launch(root, CATALOG, fixture.rest_uri())?;
            config.child_environment = launch.child_environment;
            config.config_overlay.catalogs = launch.config_overlay.catalogs;
            config
                .config_overlay
                .role_overrides
                .extend(launch.config_overlay.role_overrides);
        }
        Ok(config)
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        ensure!(
            cluster_size == REQUIRED_BACKENDS,
            "Exchange acceptance requires real 1FE+3BE"
        );
        let specs = self
            .sqls()
            .into_iter()
            .enumerate()
            .map(|(ordinal, sql)| StatementSpec {
                sql,
                faults: match (self.case, ordinal) {
                    (Case::Replay | Case::Merge(merging_exchange::Run::Replay), _)
                    | (Case::Control, 2) => (0..cluster_size)
                        .map(|index| (index, REPLAY_SEND_HOLD))
                        .collect(),
                    // Only the selected receiver should lose its blocking
                    // job. Leave the other two destinations free to progress.
                    (Case::Control, 3) => vec![(HELD_BACKEND, RECEIVER_HOLD)],
                    _ => vec![],
                },
                observations: (0..cluster_size)
                    .flat_map(|index| {
                        [
                            (
                                index,
                                novarocks_observation_markers::ObservationAction::TaskProtocol
                                    .as_str(),
                                Some(1),
                            ),
                            (
                                index,
                                novarocks_observation_markers::ObservationAction::ExchangeSnapshot
                                    .as_str(),
                                Some(1),
                            ),
                        ]
                    })
                    .collect(),
            })
            .collect();
        if let Case::Merge(run) = self.case
            && let Some(memory) = run.memory_schedule()
        {
            return self
                .intent
                .freeze_memory(specs, &memory, None, cluster_size, deadline)
                .map(Some);
        }
        Ok(Some(self.intent.freeze(
            specs,
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        context.recheck_live_process_launch_identities()?;
        // Bind the authenticated live BE pairs before ordinary seed SQL can
        // open long-lived grant subscriptions. No fault is captured here.
        let fault = context.handle().rpc_exchange_fault(0)?;
        let baseline = resource_baseline(context)?;
        let preconfigured = self.warehouse()?.is_some();
        let _warehouse = seed(context, matches!(self.case, Case::Bounded), preconfigured)?;
        await_resource_convergence(context, &baseline, "ordinary private Exchange seed SQL")?;
        let idle = await_flow_idle(context)?;
        ensure!(
            idle.len() == context.handle().be_count(),
            "Exchange backend roster changed"
        );
        for snapshot in &idle {
            ensure!(
                snapshot.receive_window_bytes == self.receive_window_bytes()
                    && snapshot.send_buffer_threshold_bytes == SEND_BUFFER_BYTES
                    && snapshot.transport_timeout_ms == TRANSPORT_MILLIS,
                "actual Exchange test configuration changed: {snapshot:?}"
            );
        }
        retain(context, "exchange-initial-flow.json", &idle)?;
        let mut jobs = Vec::new();
        let mut evidence = json!({"schema_version":1,"scenario":self.name(),"rows":ROWS,
            "oracle":"full unique integer domain, independent of received rows", "phases":[]});
        let primary = match self.case {
            Case::Merge(run) => self.merge(run, context, &fault, &mut jobs, &mut evidence),
            Case::Bounded => self.bounded(context, &fault, &mut jobs, &mut evidence),
            Case::CrossQuery => self.cross_query(context, &fault, &mut jobs, &mut evidence),
            Case::Replay => require_unknown_route_refusal(context, &mut evidence)
                .and_then(|()| self.replay(context, &fault, &mut jobs, &mut evidence)),
            Case::Rebuild => self.rebuild(context, &fault, &mut jobs, &mut evidence),
            Case::LongWait => self.long_wait(context, &fault, &mut jobs, &mut evidence),
            Case::Control => self.control(context, &fault, &mut jobs, &mut evidence),
        };
        // Release the original fault owner before joining failure cleanup.
        // Every job is retained until its original query thread actually exits.
        fault.release_exchange();
        let mut cleanup = Ok(());
        for job in &mut jobs {
            cleanup = combine(cleanup, job.settle(context));
        }
        let result = combine(primary, cleanup);
        let result = combine(
            result,
            await_fault_exit(context, &fault).map(|observation| {
                evidence["final_fault"] = json!(observation);
            }),
        );
        let result = combine(
            result,
            await_flow_idle(context).map(|snapshots| {
                evidence["final_flow"] = json!(snapshots);
            }),
        );
        let result = combine(
            result,
            await_resource_convergence(context, &baseline, self.name()),
        );
        let result = combine(
            result,
            retain(context, "exchange-flow-evidence.json", &evidence),
        );
        // Actual role exit remains the existing managed process owner's job;
        // the runner records and joins it on success and failure alike.
        result
    }

    fn teardown(&self) -> Result<()> {
        let warehouse = self.warehouse()?.take();
        match warehouse {
            Some(mut fixture) => fixture.shutdown(),
            None => Ok(()),
        }
    }
}

#[derive(Serialize)]
pub(super) struct ExplainedPlan {
    physical_tree: String,
    pub(super) contract: String,
}

impl ExplainedPlan {
    pub(super) fn declaration() -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
    }

    fn new(physical_tree: String, contract: String) -> Result<Self> {
        ensure!(
            physical_tree
                .lines()
                .any(|line| line.starts_with("PLAN FRAGMENT ")),
            "EXPLAIN VERBOSE did not return the original physical tree"
        );
        ensure!(
            contract.starts_with("PHYSICAL PLAN version=") && !plan_nodes(&contract)?.is_empty(),
            "EXPLAIN CONTRACT did not return original frozen node identities"
        );
        Ok(Self {
            physical_tree,
            contract,
        })
    }

    fn gather_receiver(&self) -> Result<ExplainedReceiver> {
        ensure!(
            self.physical_tree.lines().any(|line| {
                let label = line.trim_start().split_once(':').map(|(_, label)| label);
                label.is_some_and(|label| label.starts_with("SORT BY "))
            }) && self.physical_tree.lines().any(|line| {
                line.trim_start()
                    .split_once(':')
                    .is_some_and(|(_, label)| label == "GATHER" || label.starts_with("GATHER "))
            }),
            "gather physical tree has no actual global Sort and Gather: {}",
            self.physical_tree
        );
        receiver_contract(&self.contract, singleton_receiver_node(&self.contract)?)
    }

    fn require_join_distribution(&self, partitioned: bool) -> Result<()> {
        let label = if partitioned {
            "HASH JOIN (PARTITIONED,"
        } else {
            "HASH JOIN (BROADCAST,"
        };
        ensure!(
            self.physical_tree.contains(label) && self.contract.contains(label),
            "join distribution differs from the required physical tree/Contract: {}",
            self.physical_tree
        );
        Ok(())
    }

    fn build_receiver(&self, partitioned: bool) -> Result<ExplainedReceiver> {
        self.require_join_distribution(partitioned)?;
        receiver_contract(&self.contract, build_receiver_node(&self.contract)?)
    }

    /// The bound source handoff observes the EdgeId as well as the original
    /// receiver node, so its consumers can keep repeated local NodeIds.
    pub(super) fn exact_join_receiver(
        &self,
        partitioned: bool,
        build: bool,
    ) -> Result<ExplainedReceiver> {
        self.require_join_distribution(partitioned)?;
        receiver_contract_on(&self.contract, &join_receiver_node(&self.contract, build)?)
    }

    pub(super) fn partial_group_receiver(&self) -> Result<ExplainedReceiver> {
        let nodes = plan_nodes(&self.contract)?;
        let mut selected = None;
        for (index, node) in nodes.iter().enumerate() {
            if !node.header.trim_start().starts_with("HASH EXCHANGE (") {
                continue;
            }
            let edge = receiver_contract_on(&self.contract, node)?;
            let local = nodes
                .iter()
                .find(|source| source.fragment == edge.source_fragment);
            let global = nodes[..index].iter().rfind(|parent| {
                parent.fragment == edge.destination_fragment && parent.depth < node.depth
            });
            if local.is_some_and(|node| {
                node.header
                    .trim_start()
                    .starts_with("HASH AGGREGATE (LOCAL)")
            }) && global.is_some_and(|parent| {
                parent.depth + 1 == node.depth
                    && parent
                        .header
                        .trim_start()
                        .starts_with("HASH AGGREGATE (GLOBAL)")
            }) {
                ensure!(
                    selected.is_none(),
                    "group has more than one local-to-global hash edge"
                );
                selected = Some(edge);
            }
        }
        selected.context("group has no actual local-to-global hash edge")
    }

    pub(super) fn require_canonical_json_group_key(&self, edge: &ExplainedReceiver) -> Result<()> {
        let (source, destination) = self
            .edge_text(edge)?
            .split_once(" destination={")
            .context("group edge omitted its frozen destination")?;
        let hash_key = |side: &str| -> Result<u32> {
            let key = side
                .split_once("distribution=hash(keys=[")
                .and_then(|(_, tail)| tail.split_once("], space="))
                .context("group edge omitted its frozen hash key")?
                .0;
            contract_value_id(key)
        };
        let source_key = hash_key(source)?;
        let destination_key = hash_key(destination)?;
        let source_fragment = fragment_contract(&self.contract, edge.source_fragment)?;
        let target_fragment = fragment_contract(&self.contract, edge.destination_fragment)?;

        let cut = format!(
            "inbound edge{} kind=stream source=f{} destination=n{} imports=[",
            edge.edge, edge.source_fragment, edge.node
        );
        let import = format!("v{source_key}:BinaryView/nullable->v{destination_key}");
        ensure!(
            target_fragment.lines().any(|line| {
                line.trim_start()
                    .strip_prefix(&cut)
                    .and_then(|rest| rest.split_once("] source-distribution="))
                    .is_some_and(|(imports, _)| imports.split(',').any(|entry| entry == import))
            }),
            "group edge did not import its exact BinaryView key: {import}"
        );

        // Resolve the source ValueId through its original project root. The
        // displayed name can follow the input expression through each phase.
        let value = source_fragment
            .lines()
            .find_map(|line| {
                let (value, declaration) = line.trim_start().split_once(" : ")?;
                (contract_value_id(value).ok() == Some(source_key)).then_some(declaration)
            })
            .context("group source fragment omitted its hash key value definition")?;
        let origin = value
            .strip_prefix("BinaryView/nullable origin=expr(")
            .context("group source hash key is not an expression-authored BinaryView")?;
        let node = number_after::<i32>(origin, "node=n")?;
        let root = number_after::<u32>(origin, "root=r")?;
        let root_prefix = format!("n{node}:r{root} = n{node}:e");
        let root_line = source_fragment
            .lines()
            .map(str::trim_start)
            .find(|line| line.starts_with(&root_prefix))
            .context("group source hash key omitted its original root definition")?;
        let expression = number_after::<u32>(root_line, &root_prefix)?;
        let canonical = format!(
            "n{node}:e{expression} = {}@",
            novarocks_scalar_types::JSON_CANONICAL_VIEW_FUNCTION_ID
        );
        ensure!(
            source_fragment.lines().any(|line| {
                line.trim_start().starts_with(&canonical)
                    && line.ends_with(" : BinaryView/nullable")
            }),
            "group source hash key did not originate from the exact canonical JSON function"
        );
        Ok(())
    }

    pub(super) fn join_distribution(&self) -> Result<&'static str> {
        ["PARTITIONED", "BROADCAST", "SINGLETON"]
            .into_iter()
            .find(|kind| {
                let label = format!("HASH JOIN ({kind},");
                self.contract.contains(&label) && self.physical_tree.contains(&label)
            })
            .context("missing physical join distribution")
    }

    pub(super) fn require_contract_text(&self, text: &str) -> Result<()> {
        ensure!(
            self.contract.contains(text),
            "EXPLAIN CONTRACT omitted {text}: {}",
            self.contract
        );
        Ok(())
    }

    pub(super) fn require_edge_text(&self, edge: &ExplainedReceiver, text: &str) -> Result<()> {
        ensure!(
            self.edge_text(edge)?.contains(text),
            "EXPLAIN CONTRACT edge {} omitted {text}",
            edge.edge
        );
        Ok(())
    }

    pub(super) fn require_probe_scan(&self, build: &ExplainedReceiver, table: &str) -> Result<()> {
        ensure!(
            plan_nodes(&self.contract)?.iter().any(|node| {
                node.fragment == build.destination_fragment
                    && node.header.trim_start().starts_with("SCAN ")
                    && node.header.contains(table)
            }),
            "broadcast join has no local probe scan for {table}"
        );
        Ok(())
    }

    pub(super) fn joined_result_receiver(
        &self,
        build: &ExplainedReceiver,
    ) -> Result<ExplainedReceiver> {
        let nodes = plan_nodes(&self.contract)?;
        let mut selected = None;
        for node in nodes
            .iter()
            .filter(|node| node.header.contains("(EXCHANGE ID:"))
        {
            let result = receiver_contract_on(&self.contract, node)?;
            if result.source_fragment == build.destination_fragment
                && self
                    .edge_text(&result)?
                    .split_once(" destination={")
                    .is_some_and(|(_, dest)| {
                        dest.contains("distribution=singleton, multiplicity=single-copy")
                    })
            {
                ensure!(
                    selected.is_none(),
                    "join has multiple singleton result edges"
                );
                selected = Some(result);
            }
        }
        selected.context("distributed join has no singleton result edge")
    }

    fn edge_text(&self, edge: &ExplainedReceiver) -> Result<&str> {
        contract_edge_line(&self.contract, edge.edge)
    }
}

#[derive(Debug, Serialize)]
pub(super) struct ExplainedReceiver {
    pub(super) destination_fragment: u32,
    pub(super) node: i32,
    pub(super) edge: u32,
    pub(super) source_fragment: u32,
}

fn receiver_contract(plan: &str, node: i32) -> Result<ExplainedReceiver> {
    let nodes = plan_nodes(plan)?;
    // The transport selector accepts a node within an actual Task. It cannot
    // reconstruct the scheduler's StageId from a display fragment ordinal.
    // This fixed corpus must therefore have one unambiguous receiver with
    // this original node ID before using that selector across its Tasks.
    let receivers: Vec<_> = nodes
        .iter()
        .filter(|actual| actual.node == node && actual.header.contains("(EXCHANGE ID:"))
        .collect();
    ensure!(
        receivers.len() == 1,
        "original receiver node is ambiguous across frozen fragments"
    );
    receiver_contract_on(plan, receivers[0])
}

fn receiver_contract_at(plan: &str, fragment: u32, node: i32) -> Result<ExplainedReceiver> {
    let nodes = plan_nodes(plan)?;
    let mut receivers = nodes.iter().filter(|actual| {
        actual.fragment == fragment
            && actual.node == node
            && actual.header.contains("(EXCHANGE ID:")
    });
    let receiver = receivers
        .next()
        .context("missing exact original receiver")?;
    ensure!(
        receivers.next().is_none(),
        "duplicate exact original receiver"
    );
    receiver_contract_on(plan, receiver)
}

fn contract_edge_line(plan: &str, edge: u32) -> Result<&str> {
    let edge_prefix = format!("edge{edge} kind=");
    let mut edges = plan
        .lines()
        .filter(|line| line.trim_start().starts_with(&edge_prefix));
    let found = edges
        .next()
        .context("selected receiver has no original edge")?;
    ensure!(
        edges.next().is_none(),
        "selected receiver repeats an original edge"
    );
    Ok(found)
}

fn fragment_contract(plan: &str, fragment: u32) -> Result<&str> {
    let header = format!("\nPLAN FRAGMENT {fragment}\n");
    let (_, fragment) = plan
        .split_once(&header)
        .context("EXPLAIN omitted a group fragment")?;
    Ok(fragment
        .split_once("\nPLAN FRAGMENT ")
        .map_or(fragment, |(body, _)| body))
}

fn contract_value_id(value: &str) -> Result<u32> {
    let value = value
        .strip_prefix('v')
        .context("expected an original ValueId")?;
    let extent = value
        .find(|ch: char| !ch.is_ascii_digit())
        .unwrap_or(value.len());
    let (id, label) = value.split_at(extent);
    ensure!(
        label.is_empty()
            || label
                .strip_prefix('{')
                .and_then(|text| text.strip_suffix('}'))
                .is_some_and(|text| !text.contains('}')),
        "expected one original ValueId"
    );
    id.parse().context("invalid original ValueId")
}

fn receiver_contract_on(plan: &str, receiver: &PlanNode<'_>) -> Result<ExplainedReceiver> {
    let edge = number_after::<u32>(receiver.header, "(EXCHANGE ID: ")?;
    let (source, destination) = contract_edge_line(plan, edge)?
        .split_once(" destination={")
        .context("edge has no frozen destination")?;
    let destination_fragment = number_after(destination, "fragment=f")?;
    ensure!(
        destination_fragment == receiver.fragment
            && number_after::<i32>(destination, "node=n")? == receiver.node,
        "receiver node and frozen edge destination disagree"
    );
    Ok(ExplainedReceiver {
        destination_fragment,
        node: receiver.node,
        edge,
        source_fragment: number_after(source, "source={fragment=f")?,
    })
}

fn explain(context: &mut ScenarioContext, sql: &str, partitioned: bool) -> Result<ExplainedPlan> {
    explain_with_settings(context, sql, &settings(partitioned, 120))
}

pub(super) fn explain_with_settings(
    context: &mut ScenarioContext,
    sql: &str,
    settings: &[String],
) -> Result<ExplainedPlan> {
    let mut control =
        SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
    for setting in settings {
        control.execute(setting)?;
    }
    let physical_tree = plan_text(&control.execute(format!(
        "EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE' {sql}"
    ))?)?;
    let contract = plan_text(&control.execute(format!(
        "EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT' {sql}"
    ))?)?;
    // Retain both original replies even if the subsequent format/identity
    // checks reject the fixture. No display ordinal is used as a wire ID.
    let input = serde_json::to_vec(&(settings, sql))?;
    let digest = format!("{:x}", Sha256::digest(input));
    retain(
        context,
        &format!("exchange-explain-{digest}.json"),
        &json!({"sql":sql,"settings":settings,
            "physical_tree":physical_tree,"contract":contract}),
    )?;
    ExplainedPlan::new(physical_tree, contract)
}

#[derive(Clone, Copy)]
struct PlanNode<'a> {
    header: &'a str,
    line: usize,
    fragment: u32,
    node: i32,
    depth: usize,
}

fn plan_nodes(plan: &str) -> Result<Vec<PlanNode<'_>>> {
    plan.lines()
        .enumerate()
        .filter(|(_, header)| header.contains("[fragment="))
        .map(|(line, header)| {
            Ok(PlanNode {
                header,
                line,
                fragment: number_after(header, "[fragment=")?,
                node: number_after(header, "node=")?,
                depth: number_after(header, "depth=")?,
            })
        })
        .collect()
}

fn singleton_receiver_node(plan: &str) -> Result<i32> {
    let destinations = plan
        .lines()
        .filter_map(|line| line.split_once(" destination={").map(|(_, value)| value))
        .filter(|destination| {
            destination
                .split_once("distribution=")
                .is_some_and(|(_, value)| value.starts_with("singleton,"))
        })
        .map(|destination| {
            Ok((
                number_after::<u32>(destination, "fragment=f")?,
                number_after::<i32>(destination, "node=n")?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    ensure!(
        destinations.len() == 1,
        "gather case requires one exact singleton Exchange edge: {plan}"
    );
    let (fragment, node) = destinations[0];
    let nodes = plan_nodes(plan)?;
    let receivers: Vec<_> = nodes
        .iter()
        .enumerate()
        .filter(|(_, actual)| {
            actual.fragment == fragment
                && actual.node == node
                && actual.header.contains("EXCHANGE (EXCHANGE ID:")
        })
        .collect();
    ensure!(
        receivers.len() == 1,
        "singleton edge has no exact receiver node"
    );
    let (receiver_index, receiver) = receivers[0];
    ensure!(
        nodes[..receiver_index]
            .iter()
            .enumerate()
            .any(|(index, ancestor)| {
                ancestor.fragment == fragment
                    && ancestor.depth < receiver.depth
                    && ancestor.header.trim_start().starts_with("SORT ")
                    && nodes[index + 1..receiver_index].iter().all(|between| {
                        between.fragment == fragment && between.depth > ancestor.depth
                    })
            }),
        "singleton receiver is not the actual global Sort input"
    );
    Ok(node)
}

fn explain_gather(context: &mut ScenarioContext, evidence_file: &str) -> Result<ExplainedReceiver> {
    let sql = gather_sql();
    let plan = explain(context, &sql, false)?;
    let receiver = plan.gather_receiver()?;
    retain(
        context,
        evidence_file,
        &json!({"sql":sql,"plan":plan,"receiver":receiver}),
    )?;
    Ok(receiver)
}

fn number_after<T: std::str::FromStr>(text: &str, prefix: &str) -> Result<T>
where
    T::Err: std::fmt::Display,
{
    let value = text
        .split_once(prefix)
        .with_context(|| format!("missing plan field {prefix}"))?
        .1;
    let value = value
        .split(|ch: char| !ch.is_ascii_digit())
        .next()
        .unwrap_or("");
    value
        .parse()
        .map_err(|error| anyhow::anyhow!("invalid plan field {prefix}: {error}"))
}

/// EXPLAIN is an independent shape oracle; the actor later binds the actual
/// Task/query/BE identities. A node number alone never supplies Task authority.
fn build_receiver_node(plan: &str) -> Result<i32> {
    Ok(join_receiver_node(plan, true)?.node)
}

fn build_receiver_input(plan: &str) -> Result<(u32, i32)> {
    let receiver = join_receiver_node(plan, true)?;
    Ok((receiver.fragment, receiver.node))
}

fn join_receiver_node(plan: &str, build: bool) -> Result<PlanNode<'_>> {
    let lines: Vec<_> = plan.lines().collect();
    let nodes = plan_nodes(plan)?;
    let joins: Vec<_> = nodes
        .iter()
        .enumerate()
        .filter(|(_, node)| node.header.contains("HASH JOIN ("))
        .collect();
    ensure!(
        joins.len() == 1,
        "expected exactly one actual hash join: {plan}"
    );
    let (join_index, join) = joins[0];
    let next = nodes
        .get(join_index + 1)
        .context("hash join has no actual inputs")?;
    let detail = lines[join.line + 1..next.line].join("\n");
    let build_ordinal = if detail.contains("build-side=right,") {
        1
    } else {
        ensure!(
            detail.contains("build-side=left,"),
            "hash join omitted its build side"
        );
        0
    };
    let ordinal = if build {
        build_ordinal
    } else {
        1 - build_ordinal
    };
    let children: Vec<_> = nodes[join_index + 1..]
        .iter()
        .enumerate()
        .take_while(|(_, node)| node.fragment == join.fragment && node.depth > join.depth)
        .filter(|(_, node)| node.depth == join.depth + 1)
        .collect();
    ensure!(children.len() == 2, "hash join has no exact two-input tree");
    let branch_index = join_index + 1 + children[ordinal].0;
    let branch = &nodes[branch_index];
    let exchanges: Vec<_> = nodes[branch_index..]
        .iter()
        .enumerate()
        .take_while(|(offset, node)| {
            *offset == 0 || (node.fragment == branch.fragment && node.depth > branch.depth)
        })
        .filter(|(_, node)| node.header.contains("(EXCHANGE ID:"))
        .map(|(_, node)| *node)
        .collect();
    ensure!(
        exchanges.len() == 1,
        "selected join input is not one actual remote Exchange: {plan}"
    );
    Ok(exchanges[0])
}

/// Return candidate [source stage, destination stage, receiver node] for the
/// two actual plan edges. The scenario must still bind the deployed streams
/// to its selected statement and their original Task and process identities.
pub(super) fn explain_partitioned_join_streams(
    context: &mut ScenarioContext,
    sql: &str,
) -> Result<[[u32; 3]; 2]> {
    let plan = explain(context, sql, true)?;
    retain(context, "join-explain.json", &plan)?;
    let build = plan.exact_join_receiver(true, true)?;
    let probe = plan.exact_join_receiver(true, false)?;
    ensure!(
        build.source_fragment != probe.source_fragment
            && build.destination_fragment == probe.destination_fragment,
        "original join does not have distinct remote build/probe edges"
    );
    // The scheduler allocates the original StageIds in sorted FragmentId order.
    let fragments = plan_nodes(&plan.contract)?
        .into_iter()
        .map(|node| node.fragment)
        .collect::<std::collections::BTreeSet<_>>();
    let stage_of = |fragment| -> Result<u32> {
        let index = fragments
            .iter()
            .position(|candidate| *candidate == fragment)
            .context("original join fragment has no stage candidate")?;
        Ok(u32::try_from(index + 1)?)
    };
    let stream = |receiver: &ExplainedReceiver| -> Result<[u32; 3]> {
        Ok([
            stage_of(receiver.source_fragment)?,
            stage_of(receiver.destination_fragment)?,
            u32::try_from(receiver.node)?,
        ])
    };
    let candidates = [stream(&build)?, stream(&probe)?];
    retain(
        context,
        "join-stream-candidates.json",
        &json!({"build":build, "probe":probe, "candidates":candidates}),
    )?;
    Ok(candidates)
}

fn capture(
    context: &mut ScenarioContext,
    fault: &RootReplyFaultControl,
    action: ExchangeFaultAction,
    node: Option<i32>,
) -> Result<()> {
    capture_selected(
        context,
        fault,
        action,
        ExchangeFaultSelector {
            destination_node: node,
            require_multi_unit_delivery: action == ExchangeFaultAction::DropAcceptedReply,
            ..Default::default()
        },
    )
}

fn capture_selected(
    context: &mut ScenarioContext,
    fault: &RootReplyFaultControl,
    action: ExchangeFaultAction,
    selector: ExchangeFaultSelector,
) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(5);
    ensure!(
        deadline < context.deadline(),
        "original scenario budget cannot cover capture"
    );
    fault.begin_exchange_capture_on(action, selector, deadline)
}

fn bind_candidate(
    context: &mut ScenarioContext,
    fault: &RootReplyFaultControl,
    job: &QueryJob,
    receiver: &ExplainedReceiver,
) -> Result<ExchangeFaultCandidate> {
    loop {
        context
            .remaining("bind actual Exchange candidate to nominated query and live BE roster")?;
        capture_healthy(fault)?;
        if let Some(candidate) = fault.exchange_candidate() {
            let stream = candidate.target.stream();
            ensure!(
                stream.destination_node().get() == receiver.node,
                "fault candidate differs from the actual explained receiver node"
            );
            let source = stream.source().task();
            let destination = stream.destination();
            ensure!(
                source.query_execution_id() == destination.query_execution_id(),
                "fault stream crosses attempts"
            );
            ensure!(
                candidate.caller == source.worker_process_id(),
                "signed caller differs from original stream source"
            );
            ensure!(
                context
                    .handle()
                    .worker_process_id(candidate.backend_index)?
                    == destination.worker_process_id(),
                "candidate listener differs from exact destination BE"
            );
            let mut source_found = false;
            let mut destination_found = false;
            for index in 0..context.handle().be_count() {
                let process = context.handle().worker_process_id(index)?;
                if process != source.worker_process_id()
                    && process != destination.worker_process_id()
                {
                    continue;
                }
                let Some(binding) = context.handle().selected_execution_observation_binding(
                    index,
                    novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                    &job.selected.token,
                    Some(1),
                )?
                else {
                    continue;
                };
                ensure!(
                    binding.execution()? == source.query_execution_id()
                        && binding.process()? == process,
                    "candidate is not the exact nominated statement attempt"
                );
                let snapshot = context.handle().selected_execution_observation_binding(
                    index,
                    novarocks_observation_markers::ObservationAction::ExchangeSnapshot.as_str(),
                    &job.selected.token,
                    Some(1),
                )?;
                ensure!(
                    snapshot.as_ref() == Some(&binding),
                    "source observation and Task nomination differ"
                );
                source_found |= process == source.worker_process_id();
                destination_found |= process == destination.worker_process_id();
            }
            if source_found && destination_found {
                fault.arm_exchange_exact(&candidate)?;
                let token_digest = format!("{:x}", Sha256::digest(job.selected.token.as_bytes()));
                retain(
                    context,
                    &format!("exchange-armed-candidate-{token_digest}.json"),
                    &json!({
                        "schema_version": 1,
                        "statement_run_token": job.selected.token,
                        "receiver": receiver,
                        "candidate": candidate,
                        "armed": true,
                    }),
                )?;
                return Ok(candidate);
            }
        }
        thread::park_timeout(POLL);
    }
}

pub(super) fn await_fault_exit(
    context: &mut ScenarioContext,
    fault: &RootReplyFaultControl,
) -> Result<ExchangeFaultObservation> {
    loop {
        context.remaining("await original target H2 stream future exits")?;
        let observation = fault.exchange_observation();
        if observation.active_target_streams == 0
            && observation
                .attempts
                .iter()
                .all(|attempt| attempt.stream_future_exited_at_millis.is_some())
        {
            let transport = fault.observation();
            ensure!(
                transport.failures.is_empty() && !transport.failure_overflow,
                "original bounded fault actor failed: {transport:?}"
            );
            return Ok(observation);
        }
        thread::park_timeout(POLL);
    }
}

fn await_pressure(
    context: &mut ScenarioContext,
    fault: &RootReplyFaultControl,
    candidate: &ExchangeFaultCandidate,
) -> Result<Vec<FlowSnapshot>> {
    loop {
        context.remaining("observe receiver saturation and pending Exchange demand")?;
        capture_healthy(fault)?;
        let observed = fault.exchange_observation();
        ensure!(
            original_still_held(&observed),
            "held Unit was sent before release"
        );
        // The receiver has outstanding credit for the held Unit and a complete
        // successor still needs credit. The exact window may contain a queue head
        // larger than its configured size under the empty-window floor.
        if let Some(snapshots) = flow_snapshots(context)?
            && snapshots.iter().any(|snapshot| {
                snapshot.backend_index == candidate.backend_index
                    && snapshot.granted_not_received_bytes > 0
                    && snapshot.max_instance_window_used_bytes > 0
                    && snapshot.pending_demands > 0
            })
        {
            return Ok(snapshots);
        }
        thread::park_timeout(POLL);
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub(super) struct Park {
    driver: i32,
    epoch: u64,
    generation: u64,
    line: String,
}

pub(super) fn scalar<T: std::str::FromStr>(line: &str, name: &str) -> Result<T> {
    let prefix = format!("{name}=");
    let values: Vec<_> = line
        .split_whitespace()
        .filter_map(|word| word.strip_prefix(&prefix))
        .collect();
    ensure!(values.len() == 1, "exchange event omits or repeats {name}");
    values[0]
        .parse()
        .map_err(|_| anyhow::anyhow!("invalid exchange event {name}"))
}

pub(super) fn parked(
    context: &mut ScenarioContext,
    candidate: &ExchangeFaultCandidate,
) -> Result<Option<Park>> {
    let task = candidate.target.stream().destination();
    let identity = format!(
        "task={task} attempt={} ",
        task.query_execution_id().attempt_id().get()
    );
    let source = format!(
        "source_name=\"EXCHANGE_SOURCE (id={})\"",
        candidate.target.stream().destination_node().get()
    );
    let text = context
        .handle()
        .be_stdout_contents(candidate.backend_index, usize::MAX)?;
    current_park(&text, &identity, &source)
}

fn driver_wakes(text: &str, identity: &str) -> Result<BTreeMap<(i32, u64), (u64, u64)>> {
    let mut wakes = BTreeMap::new();
    for line in text.lines().filter(|line| {
        line.contains(novarocks_observation_markers::EXCHANGE_SNAPSHOT)
            && line.contains(identity)
            && line.contains("event=driver_wake ")
    }) {
        let key = (scalar(line, "driver_id")?, scalar(line, "block_epoch")?);
        let generations = (
            scalar(line, "blocked_generation")?,
            scalar(line, "current_generation")?,
        );
        ensure!(
            wakes.insert(key, generations).is_none(),
            "duplicate actual driver wake epoch"
        );
    }
    Ok(wakes)
}

fn current_park(text: &str, identity: &str, source: &str) -> Result<Option<Park>> {
    // A dispatcher may publish wake before the registering thread flushes
    // its park line. Pair by the actual epoch, never by log arrival order.
    let wakes = driver_wakes(text, identity)?;
    let mut latest = None;
    for line in text.lines().filter(|line| {
        line.contains(novarocks_observation_markers::EXCHANGE_SNAPSHOT) && line.contains(identity)
    }) {
        if line.contains("event=driver_park ")
            && line.contains(source)
            && line.contains("reason=InputEmpty ")
        {
            let park = Park {
                driver: scalar(line, "driver_id")?,
                epoch: scalar(line, "block_epoch")?,
                generation: scalar(line, "frozen_generation")?,
                line: line.to_owned(),
            };
            let current: u64 = scalar(line, "current_generation")?;
            ensure!(
                park.driver >= 0 && park.epoch > 0,
                "invalid actual driver park identity"
            );
            if let Some((blocked, _)) = wakes.get(&(park.driver, park.epoch)) {
                ensure!(
                    *blocked == park.generation,
                    "actual wake disagrees with its original parked generation"
                );
            } else if current == park.generation {
                // The first Unit can be held before the Source receives any
                // input. Its initial generation is a real park until it wakes.
                latest = Some(park);
            }
        }
    }
    Ok(latest)
}

fn hold_parked(
    context: &mut ScenarioContext,
    fault: &RootReplyFaultControl,
    candidate: &ExchangeFaultCandidate,
    minimum_duration: Duration,
) -> Result<(Park, FlowSnapshot)> {
    let mut stable: Option<(Park, Instant)> = None;
    loop {
        context.remaining("observe the original Exchange source's actual park")?;
        capture_healthy(fault)?;
        let observation = fault.exchange_observation();
        ensure!(
            original_still_held(&observation),
            "source park was measured after actual upstream admission"
        );
        if let Some(park) = parked(context, candidate)? {
            if stable.as_ref().is_none_or(|(old, _)| old != &park) {
                stable = Some((park, Instant::now()));
            }
            if let Some((park, since)) = &stable
                && since.elapsed() >= minimum_duration
                && let Some(snapshots) = flow_snapshots(context)?
                && let Some(receiver_window) = snapshots.into_iter().find(|snapshot| {
                    snapshot.backend_index == candidate.backend_index
                        && snapshot.granted_not_received_bytes > 0
                        && snapshot.max_instance_window_used_bytes > 0
                })
            {
                // The held Unit occupies funded byte credit even when the
                // remaining backlog has already fit the receive window.
                return Ok((park.clone(), receiver_window));
            }
        } else {
            stable = None;
        }
        thread::park_timeout(POLL);
    }
}

fn require_unknown_route_refusal(
    context: &mut ScenarioContext,
    evidence: &mut Value,
) -> Result<()> {
    let backend = context.handle().worker_process_id(2)?;
    use super::rpc::{authorization_header, raw_unary};
    use bytes::Bytes;
    use novarocks_proto::novarocks as proto;
    // This fixture has a signed BE identity outside the replay proxy's live
    // roster. Exercise the original BE Data listener's route validation.
    let advertised = context.handle().rpc_be_endpoint(2)?;
    let data_port = context.handle().runtime().be[2].grpc;
    let endpoint =
        novarocks_cluster_types::RpcEndpoint::from_host_port(advertised.host(), data_port)
            .map_err(anyhow::Error::msg)
            .context("construct the route probe's BE Data listener endpoint")?;
    let mode = context.handle().rpc_trust_mode();
    let connector = context.handle().rpc_probe_connector(endpoint, mode)?;
    let trust = context.handle().rpc_backend_probe_trust()?;
    let authorization = authorization_header(&trust)?;
    // An internally complete fixture identity reaches the unknown-route cut;
    // malformed payload must still be rejected before any decoder runs.
    let query = novarocks_execution_types::QueryExecutionId::new(
        novarocks_execution_types::QueryId::new(11, 12),
        novarocks_execution_types::AttemptId::new(1)?,
    )?;
    let process = match trust.local_process_identity() {
        Some(novarocks_rpc_trust::RpcProcessIdentity::Worker(process)) => process,
        _ => anyhow::bail!("Exchange probe requires its authenticated backend process"),
    };
    let source = novarocks_execution_types::TaskIdentity::new(
        query,
        novarocks_execution_types::StageId::new(2)?,
        novarocks_execution_types::TaskId::new(1)?,
        process,
    );
    let destination = novarocks_execution_types::TaskIdentity::new(
        query,
        novarocks_execution_types::StageId::new(1)?,
        novarocks_execution_types::TaskId::new(1)?,
        backend,
    );
    let stream = novarocks_execution_types::ExchangeStreamIdentity::try_new(
        novarocks_execution_types::ExchangeSource::new(source, 0),
        destination,
        novarocks_execution_types::FragmentNodeId::new(0),
    )?;
    use novarocks_execution_types::exchange_stream::{
        ExchangeBatchRange, ExchangeEnd, ExchangeUnitRange, ExchangeUnitSequence,
    };
    use novarocks_rpc_codec::exchange_unit_codec as codec;
    let sequence = ExchangeUnitSequence::FIRST;
    let exchange = codec::encode_delivery_request(codec::DecodedExchangeUnitFrame {
        stream,
        sender_count: 1,
        units: vec![codec::DecodedExchangeUnit {
            range: ExchangeUnitRange {
                sequence,
                start_offset: 0,
                wire_bytes: 1,
            },
            payload: Bytes::from_static(&[0xff]),
        }],
        terminal_end: Some(ExchangeEnd {
            sequence: sequence.checked_next()?,
            end_offset: 1,
        }),
        backlog: None,
    });
    let response: proto::DeliverExchangeUnitResponse = raw_unary(
        connector,
        "/novarocks.WorkerService/DeliverExchangeUnit",
        &authorization,
        exchange,
        context.deadline(),
    )?;
    let outcome = codec::decode_delivery_response(
        &response,
        stream,
        ExchangeBatchRange {
            first: sequence,
            last: sequence,
        },
        novarocks_rpc_codec::FieldPath::root("unknown_exchange_probe"),
    )?;
    ensure!(
        matches!(outcome,codec::DecodedExchangeDeliveryOutcome::Refused(fact) if fact.reason().code()==460),
        "unknown malformed Exchange Unit must reject at the frozen route before decode, got {outcome:?}"
    );
    phase(
        evidence,
        json!({
            "unknown_route": {
                "outcome": "Refused",
                "reason_code": 460,
                "source_process_id": process.to_string(),
                "destination_process_id": backend.to_string(),
            },
        }),
    );
    context.action("unknown Exchange route was refused before Unit decoding");
    Ok(())
}

fn phase(evidence: &mut Value, value: Value) {
    evidence["phases"]
        .as_array_mut()
        .expect("phase evidence array")
        .push(value);
}

pub(super) fn capture_healthy(fault: &RootReplyFaultControl) -> Result<()> {
    let original = fault.observation();
    ensure!(
        original.failures.is_empty() && !original.failure_overflow,
        "original authenticated fault actor failed: {original:?}"
    );
    ensure!(
        fault.exchange_observation().elapsed_millis
            < RootReplyFaultBounds::default().maximum_capture_millis,
        "original absolute Exchange fault capture deadline expired"
    );
    Ok(())
}

pub(super) fn original_still_held(observation: &ExchangeFaultObservation) -> bool {
    let Some(candidate) = observation.candidate.as_ref() else {
        return false;
    };
    let original = || {
        observation
            .attempts
            .iter()
            .filter(|attempt| attempt.candidate.target == candidate.target)
    };
    original().any(|attempt| attempt.data_forward_held_at_millis.is_some())
        && original().all(|attempt| attempt.request_forwarded_at_millis.is_none())
}

fn applied_successor(observation: &ExchangeFaultObservation) -> bool {
    let Some(candidate) = observation.candidate.as_ref() else {
        return false;
    };
    let Some(first) = candidate.target.sequence() else {
        return false;
    };
    let Some(last) = candidate.message_range.map(|range| range.last) else {
        return false;
    };
    let Ok(next) = last.checked_next() else {
        return false;
    };
    // Applied with no close follows the receive queue commit.
    // Contiguous custody stays below the held Deliver's first Unit.
    observation.attempts.iter().any(|attempt| {
        attempt.candidate.target.stream() == candidate.target.stream()
            && attempt.candidate.target.sequence() == Some(next)
            && attempt.verdict == Some("Applied")
            && attempt.receiver_closed == Some(false)
            && attempt
                .custody_through
                .is_some_and(|custody| custody < first.get())
    })
}

fn short_query(context: &mut ScenarioContext) -> Result<()> {
    let mut control =
        SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
    let actual = sql::integer_column(&control.execute("SELECT 17")?)?;
    ensure!(
        actual == [17],
        "short query failed while Exchange positions were held"
    );
    Ok(())
}

fn require_wake(
    context: &mut ScenarioContext,
    candidate: &ExchangeFaultCandidate,
    park: &Park,
) -> Result<()> {
    let task = candidate.target.stream().destination();
    let identity = format!(
        "task={task} attempt={} ",
        task.query_execution_id().attempt_id().get()
    );
    let text = context
        .handle()
        .be_stdout_contents(candidate.backend_index, usize::MAX)?;
    let wakes = driver_wakes(&text, &identity)?;
    let (blocked, current) = wakes
        .get(&(park.driver, park.epoch))
        .context("held Source's original driver/block epoch never actually woke")?;
    ensure!(
        *blocked == park.generation && *current > park.generation,
        "actual Source wake did not advance the original parked driver frontier generation"
    );
    Ok(())
}

#[derive(Serialize)]
struct ReplayBacklog {
    backend: usize,
    units: u64,
    wire_bytes: u64,
    line: String,
}

fn await_replay_backlog(
    context: &mut ScenarioContext,
    job: &QueryJob,
    receiver: &ExplainedReceiver,
) -> Result<ReplayBacklog> {
    let marker = novarocks_observation_markers::EXCHANGE_GRANT_ONLY_PROBE;
    let action = novarocks_observation_markers::ObservationAction::ExchangeSnapshot.as_str();
    loop {
        context.remaining("await a sealed, held multi-Unit Exchange backlog")?;
        ensure!(
            job.actor.as_ref().is_some_and(|actor| !actor.is_finished()),
            "replay query exited before capturing its held backlog"
        );
        for backend in 0..context.handle().be_count() {
            let Some(binding) = context.handle().selected_execution_observation_binding(
                backend,
                action,
                &job.selected.token,
                Some(1),
            )?
            else {
                continue;
            };
            let execution = binding.execution()?;
            let execution_id = format!(
                "{}:{}:{}",
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get()
            );
            let log = context.handle().be_current_log_contents(backend)?;
            for line in log.lines().filter(|line| {
                line.contains(marker) && line.contains("event=dispatch_backlog_sealed ")
            }) {
                if scalar::<String>(line, "execution_id")? != execution_id
                    || scalar::<i32>(line, "node_id")? != receiver.node
                    || scalar::<String>(line, "source")? != binding.process()?.to_string()
                {
                    continue;
                }
                let units = scalar(line, "retained_units")?;
                if units < 2 {
                    continue;
                }
                let wire_bytes = scalar(line, "retained_wire_bytes")?;
                ensure!(
                    wire_bytes > 0 && wire_bytes <= REPLAY_RECEIVE_WINDOW_BYTES,
                    "sealed replay backlog must fit one receive window: {line}"
                );
                return Ok(ReplayBacklog {
                    backend,
                    units,
                    wire_bytes,
                    line: line.to_owned(),
                });
            }
        }
        thread::park_timeout(POLL);
    }
}

fn end_replay_holds(context: &mut ScenarioContext, token: &str) -> Result<()> {
    end_holds(context, token, REPLAY_SEND_HOLD)
}

fn end_holds(context: &mut ScenarioContext, token: &str, kind: &'static str) -> Result<()> {
    let mut ended = Ok(());
    for backend in 0..context.handle().be_count() {
        let result = match context
            .handle()
            .armed_query_lifecycle_fault_token(backend, kind)
        {
            Ok(Some(original)) if original == token => context
                .handle()
                .end_selected_query_lifecycle_fault(backend, kind, token),
            Ok(None) => Ok(()),
            Ok(Some(_)) => Err(anyhow::anyhow!(
                "Exchange cleanup encountered another statement's hold"
            )),
            Err(error) => Err(error),
        };
        ended = combine(ended, result);
    }
    ended
}

impl ExchangeFlow {
    fn bounded(
        &self,
        context: &mut ScenarioContext,
        fault: &RootReplyFaultControl,
        jobs: &mut Vec<QueryJob>,
        evidence: &mut Value,
    ) -> Result<()> {
        for ordinal in 0..3 {
            let sql = self.sqls()[ordinal].clone();
            let partitioned = ordinal == 2;
            let plan = explain(context, &sql, partitioned)?;
            let receiver = if ordinal == 0 {
                plan.gather_receiver()?
            } else {
                plan.build_receiver(partitioned)?
            };
            let node = receiver.node;
            retain(
                context,
                &format!("exchange-shape-{ordinal}.json"),
                &json!({"sql":sql,"plan":plan,"receiver":receiver}),
            )?;
            capture(
                context,
                fault,
                ExchangeFaultAction::HoldDataBeforeForward,
                Some(node),
            )?;
            let target = jobs.len();
            jobs.push(QueryJob::start(
                context,
                self.intent.take(ordinal)?,
                settings(partitioned, 120),
            )?);
            let candidate = bind_candidate(context, fault, &jobs[target], &receiver)?;
            let pressure = await_pressure(context, fault, &candidate)?;
            let concurrent = jobs.len();
            jobs.push(QueryJob::start(
                context,
                self.intent.take(ordinal + 3)?,
                settings(false, 120),
            )?);
            let healthy = jobs[concurrent].finish(context, Outcome::Rows)?;
            ensure!(
                jobs[target]
                    .actor
                    .as_ref()
                    .is_some_and(|job| !job.is_finished()),
                "held query completed without its required original Unit"
            );
            // The held batch can use the empty-window floor. Prove pressure via
            // the actual receiver wait and independent query completion even
            // when the window cannot grant a separate same-stream successor.
            let (park, _) = hold_parked(context, fault, &candidate, Duration::ZERO)?;
            let same_stream_successor_applied = applied_successor(&fault.exchange_observation());
            fault.release_exchange();
            let rows = jobs[target].finish(context, Outcome::Rows)?;
            require_wake(context, &candidate, &park)?;
            let receipt = await_fault_exit(context, fault)?;
            let idle = await_flow_idle(context)?;
            phase(
                evidence,
                json!({"shape": (["gather","broadcast","shuffle"][ordinal]),"candidate":candidate,
                "actual_pressure":pressure,"actual_park":park,"actual_wake_same_epoch":true,
                "same_stream_successor_applied_before_release":same_stream_successor_applied,
                "concurrent_result":healthy,"result":rows,"fault":receipt,"idle":idle}),
            );
        }
        Ok(())
    }

    fn cross_query(
        &self,
        context: &mut ScenarioContext,
        fault: &RootReplyFaultControl,
        jobs: &mut Vec<QueryJob>,
        evidence: &mut Value,
    ) -> Result<()> {
        let plan = explain(context, &join_sql(), true)?;
        let receiver = plan.build_receiver(true)?;
        let node = receiver.node;
        retain(
            context,
            "exchange-probe-build-plan.json",
            &json!({"sql":join_sql(),"plan":plan,"receiver":receiver}),
        )?;
        capture(
            context,
            fault,
            ExchangeFaultAction::HoldDataBeforeForward,
            Some(node),
        )?;
        jobs.push(QueryJob::start(
            context,
            self.intent.take(0)?,
            settings(true, 120),
        )?);
        let candidate = bind_candidate(context, fault, &jobs[0], &receiver)?;
        let (park, receiver_window) = hold_parked(context, fault, &candidate, Duration::ZERO)?;
        jobs.push(QueryJob::start(
            context,
            self.intent.take(1)?,
            settings(true, 120),
        )?);
        let healthy = jobs[1].finish(context, Outcome::Rows)?;
        ensure!(
            original_still_held(&fault.exchange_observation())
                && jobs[0].actor.as_ref().is_some_and(|job| !job.is_finished()),
            "other query progress was measured after releasing the held build"
        );
        fault.release_exchange();
        let first = jobs[0].finish(context, Outcome::Rows)?;
        phase(
            evidence,
            json!({"candidate":candidate,"receiver_window":receiver_window,"actual_park":park,
                "second_query_finished_before_release":healthy,"first_query":first}),
        );
        Ok(())
    }

    fn replay(
        &self,
        context: &mut ScenarioContext,
        fault: &RootReplyFaultControl,
        jobs: &mut Vec<QueryJob>,
        evidence: &mut Value,
    ) -> Result<()> {
        let selected = self.intent.take(0)?;
        let token = selected.token.clone();
        let primary = self.replay_with_held_backlog(context, fault, jobs, evidence, selected);
        if primary.is_err() {
            fault.release_exchange();
        }
        combine(primary, end_replay_holds(context, &token))
    }

    fn replay_with_held_backlog(
        &self,
        context: &mut ScenarioContext,
        fault: &RootReplyFaultControl,
        jobs: &mut Vec<QueryJob>,
        evidence: &mut Value,
        selected: SelectedStatement,
    ) -> Result<()> {
        let (receiver, expected) = match self.case {
            Case::Merge(run) => (run.receiver(context)?, run.outcome()),
            _ => (
                explain_gather(context, "exchange-replay-plan.json")?,
                Outcome::Rows,
            ),
        };
        let before = await_flow_idle(context)?;
        let token = selected.token.clone();
        jobs.push(QueryJob::start(context, selected, settings(false, 120))?);
        let backlog = await_replay_backlog(context, &jobs[0], &receiver)?;
        retain(context, "exchange-replay-held-backlog.json", &backlog)?;
        capture(
            context,
            fault,
            ExchangeFaultAction::DropAcceptedReply,
            Some(receiver.node),
        )?;
        context.handle().end_selected_query_lifecycle_fault(
            backlog.backend,
            REPLAY_SEND_HOLD,
            &token,
        )?;
        let candidate = bind_candidate(context, fault, &jobs[0], &receiver)?;
        let stream = candidate.target.stream();
        let source = stream.source().task();
        let destination = stream.destination();
        ensure!(
            source.worker_process_id().to_string() == scalar::<String>(&backlog.line, "source")?
                && source.stage_id().get() == scalar::<u32>(&backlog.line, "source_stage")?
                && source.task_id().get() == scalar::<u32>(&backlog.line, "source_task")?
                && destination.worker_process_id().to_string()
                    == scalar::<String>(&backlog.line, "destination")?
                && destination.stage_id().get()
                    == scalar::<u32>(&backlog.line, "destination_stage")?
                && destination.task_id().get() == scalar::<u32>(&backlog.line, "destination_task")?
                && stream.source().sender_ordinal()
                    == scalar::<u32>(&backlog.line, "sender_ordinal")?,
            "replay candidate is not the exact stream that sealed its backlog while held"
        );
        let sequence = candidate
            .target
            .sequence()
            .context("replay selected a non-Unit target")?
            .get();
        let batch = candidate
            .message_range
            .context("replay selected without a data message range")?;
        ensure!(
            batch.first.get() == 1 && batch.last.get() == backlog.units,
            "replay must observe the entire sealed multi-Unit backlog in one Deliver"
        );
        loop {
            context.remaining(
                "observe original admitted Unit reply loss and actual idempotent replay",
            )?;
            capture_healthy(fault)?;
            let observation = fault.exchange_observation();
            if observation.replies_dropped == 1 && observation.replay_idempotent > 0 {
                ensure!(
                    observation
                        .attempts
                        .iter()
                        .any(|attempt| attempt.reply_dropped
                            && attempt
                                .custody_through
                                .is_some_and(|custody| custody >= batch.last.get())
                            && attempt.admission_observed_at_millis.is_some()),
                    "first reply was not lost after real accepted custody"
                );
                ensure!(
                    observation.attempts.iter().any(|attempt| attempt.replay
                        && attempt.verdict == Some("Idempotent")
                        && attempt.candidate.target == candidate.target
                        && attempt.candidate.unit_end_offset == candidate.unit_end_offset
                        && attempt.candidate.unit_payload_sha256 == candidate.unit_payload_sha256
                        && attempt
                            .candidate
                            .target
                            .sequence()
                            .is_some_and(|replayed| replayed.get() == sequence)),
                    "replay changed its exact original stream, sequence or bytes"
                );
                phase(
                    evidence,
                    json!({"candidate":candidate,"lost_reply_and_replay":observation}),
                );
                break;
            }
            thread::park_timeout(POLL);
        }
        fault.release_exchange();
        end_replay_holds(context, &token)?;
        let rows = jobs[0].finish(context, expected)?;
        let receipt = await_fault_exit(context, fault)?;
        let after = await_flow_idle(context)?;
        if let Case::Merge(run) = self.case {
            run.account(context, &candidate, evidence)?;
        }
        // The fault identifies the receiver. Compute sender deltas across all
        // workers, matching each process's counters before summing them.
        ensure!(
            before
                .iter()
                .map(|s| s.backend_index)
                .eq(after.iter().map(|s| s.backend_index)),
            "Exchange worker set changed during replay"
        );
        let increase = |name: &str, read: fn(&FlowSnapshot) -> u64| -> Result<u64> {
            let mut total = 0_u64;
            for (old, new) in before.iter().zip(&after) {
                let delta = read(new).checked_sub(read(old)).with_context(|| {
                    format!("Exchange {name} regressed on worker {}", old.backend_index)
                })?;
                total = total
                    .checked_add(delta)
                    .context("Exchange send delta overflow")?;
            }
            ensure!(total > 0, "Exchange {name} did not increase during replay");
            Ok(total)
        };
        let data_rpcs = increase("data_rpcs", |s| s.send_data_rpcs)?;
        let units = increase("data_units", |s| s.send_units)?;
        let replay_units = increase("replay_units", |s| s.send_replay_units)?;
        let bytes = increase("all wire bytes", |s| s.send_wire_bytes)?;
        let replay_bytes = increase("replay wire bytes", |s| s.send_replay_wire_bytes)?;
        ensure!(
            replay_units <= units && replay_bytes <= bytes,
            "Exchange replay exceeds total sends: {replay_units}/{units} Units, {replay_bytes}/{bytes} bytes"
        );
        ensure!(
            after[candidate.backend_index].replays > before[candidate.backend_index].replays,
            "reply replay did not reach the original receiver admission author"
        );
        phase(
            evidence,
            json!({"result":rows,"receiver_before":before,"receiver_after":after,"fault":receipt,
                "send_delta":{"data_rpcs":data_rpcs,"data_units":units,"replay_units":replay_units,
                    "wire_bytes":bytes,"replay_wire_bytes":replay_bytes}}),
        );
        Ok(())
    }

    fn rebuild(
        &self,
        context: &mut ScenarioContext,
        fault: &RootReplyFaultControl,
        jobs: &mut Vec<QueryJob>,
        evidence: &mut Value,
    ) -> Result<()> {
        let receiver = explain_gather(context, "exchange-rebuild-plan.json")?;
        let node = receiver.node;
        capture(
            context,
            fault,
            ExchangeFaultAction::CutGrantSubscription,
            Some(node),
        )?;
        jobs.push(QueryJob::start(
            context,
            self.intent.take(0)?,
            settings(false, 120),
        )?);
        let candidate = bind_candidate(context, fault, &jobs[0], &receiver)?;
        let original = candidate
            .target
            .generation()
            .context("grant rebuild selected a non-subscription target")?
            .get();
        loop {
            context.remaining(
                "observe exact grant subscription cut and complete new-generation snapshot",
            )?;
            capture_healthy(fault)?;
            let observation = fault.exchange_observation();
            if observation.subscriptions_cut == 1 && observation.rebuilt_snapshot_complete {
                ensure!(
                    observation
                        .rebuilt_generation
                        .is_some_and(|generation| generation != original && generation > 0),
                    "grant subscription did not change its generation"
                );
                ensure!(
                    observation
                        .rebuilt_stream
                        .is_some_and(|target| target.stream() == candidate.target.stream()),
                    "rebuilt subscription changed its original demand stream"
                );
                ensure!(
                    observation
                        .original_subscription_state
                        .zip(observation.rebuilt_stream_state)
                        .is_some_and(|(original, rebuilt)| {
                            rebuilt.credit_end_offset > 0
                                && rebuilt.credit_end_offset >= original.credit_end_offset
                                && rebuilt.custody_through >= original.custody_through
                                && original
                                    .observed_end_sequence
                                    .is_none_or(|end| rebuilt.observed_end_sequence == Some(end))
                        }),
                    "new snapshot omitted a known credit, custody prefix or End of the original stream"
                );
                phase(
                    evidence,
                    json!({"candidate":candidate,"rebuilt":observation}),
                );
                break;
            }
            thread::park_timeout(POLL);
        }
        fault.release_exchange();
        let result = jobs[0].finish(context, Outcome::Rows)?;
        phase(evidence, json!({"result":result}));
        Ok(())
    }

    fn long_wait(
        &self,
        context: &mut ScenarioContext,
        fault: &RootReplyFaultControl,
        jobs: &mut Vec<QueryJob>,
        evidence: &mut Value,
    ) -> Result<()> {
        let plan = explain(context, &join_sql(), true)?;
        let receiver = plan.build_receiver(true)?;
        let node = receiver.node;
        retain(
            context,
            "exchange-long-wait-plan.json",
            &json!({"sql":join_sql(),"plan":plan,"receiver":receiver}),
        )?;
        capture(
            context,
            fault,
            ExchangeFaultAction::HoldDataBeforeForward,
            Some(node),
        )?;
        jobs.push(QueryJob::start(
            context,
            self.intent.take(0)?,
            settings(true, 120),
        )?);
        let candidate = bind_candidate(context, fault, &jobs[0], &receiver)?;
        let (park, receiver_window) = hold_parked(context, fault, &candidate, HOLD)?;
        ensure!(
            HOLD.as_millis() > u128::from(TRANSPORT_MILLIS),
            "long-wait interval does not exceed actual transport deadline"
        );
        fault.release_exchange();
        let success = jobs[0].finish(context, Outcome::Rows)?;
        require_wake(context, &candidate, &park)?;
        let first_fault = await_fault_exit(context, fault)?;
        let first_idle = await_flow_idle(context)?;
        phase(
            evidence,
            json!({"candidate":candidate,"receiver_window":receiver_window,"actual_park":park,"continuous_park_millis":HOLD.as_millis(),
            "transport_millis":TRANSPORT_MILLIS,"result":success,"actual_wake_same_epoch":true,"fault":first_fault,"idle":first_idle}),
        );

        // The second statement retains its own original query deadline. The
        // transport rule remains held until that QueryOwner has terminated it.
        capture(
            context,
            fault,
            ExchangeFaultAction::HoldDataBeforeForward,
            Some(node),
        )?;
        jobs.push(QueryJob::start(
            context,
            self.intent.take(1)?,
            settings(true, 1),
        )?);
        let deadline_candidate = bind_candidate(context, fault, &jobs[1], &receiver)?;
        let deadline = jobs[1].finish(context, Outcome::Deadline)?;
        let held = fault.exchange_observation();
        ensure!(
            original_still_held(&held),
            "query deadline was measured after data release"
        );
        fault.release_exchange();
        phase(
            evidence,
            json!({"short_deadline_candidate":deadline_candidate,"query_owner":deadline,"still_held_at_query_terminal":held}),
        );
        Ok(())
    }

    fn control(
        &self,
        context: &mut ScenarioContext,
        fault: &RootReplyFaultControl,
        jobs: &mut Vec<QueryJob>,
        evidence: &mut Value,
    ) -> Result<()> {
        let plan = explain(context, &join_sql(), true)?;
        let receiver = plan.build_receiver(true)?;
        let node = receiver.node;
        retain(
            context,
            "exchange-control-plan.json",
            &json!({"sql":join_sql(),"plan":plan,"receiver":receiver}),
        )?;
        capture(
            context,
            fault,
            ExchangeFaultAction::HoldDataBeforeForward,
            Some(node),
        )?;
        jobs.push(QueryJob::start(
            context,
            self.intent.take(0)?,
            settings(true, 120),
        )?);
        let candidate = bind_candidate(context, fault, &jobs[0], &receiver)?;
        let (park, receiver_window) = hold_parked(context, fault, &candidate, Duration::ZERO)?;
        short_query(context)?;
        jobs.push(QueryJob::start(
            context,
            self.intent.take(1)?,
            settings(true, 120),
        )?);
        let other = jobs[1].finish(context, Outcome::Rows)?;
        ensure!(
            original_still_held(&fault.exchange_observation()),
            "control work ran only after releasing the held stream"
        );
        jobs[0].cancel()?;
        let cancelled = jobs[0].finish(context, Outcome::Cancelled)?;
        // Cancellation does not release the actor's original target lease.
        // Observe its real exit separately before releasing the rule itself.
        let exited = await_fault_exit(context, fault)?;
        ensure!(
            exited.peer_cancels > 0,
            "client query cancellation did not reach the original held RPC owner"
        );
        fault.release_exchange();
        short_query(context)?;
        phase(
            evidence,
            json!({"candidate":candidate,"receiver_window":receiver_window,"actual_park":park,"short_query_before_release":true,
            "healthy_query":other,"client_cancel_query_owner":cancelled,"actual_rpc_exits_before_rule_release":exited}),
        );
        await_flow_idle(context)?;
        self.blocked_data(context, jobs, evidence)
    }

    // A separate real receiver Task stays installed until its own Cancel.
    // Its terminal state and actual stop must arrive on the same Worker.
    fn cancel_during_delivery(context: &mut ScenarioContext, backend: usize) -> Result<Value> {
        use super::task_creation::{
            RawBackendSession, RawCreate, await_installed, ensure_accepted,
            observe_task_terminal_and_stopped, outcome, raw_create_identity, receipt_verdict,
            session_control,
        };
        use novarocks_proto::novarocks as proto;
        let target = context.handle().worker_process_id(backend)?;
        let session = RawBackendSession::establish_on_worker(context, backend, target)
            .context("establish independent Task on the held receiver")?;
        let result = (|| {
            let mut task = RawCreate::values(&session, 1);
            task.exchange_input = true;
            task.pipeline_dop = 1;
            ensure_accepted(&session, &task)?;
            await_installed(context, &session, &task)?;
            let identity = raw_create_identity(&task);
            let receipt = session_control(
                &session,
                proto::task_control_operation::Control::CancelTask(proto::CancelTaskRequest {
                    identity: Some(identity.clone()),
                    reason: proto::TaskCancelReason::UpstreamNoLongerNeeded as i32,
                }),
            )?;
            ensure!(
                outcome(&receipt)? == proto::TaskOperationOutcome::Accepted
                    && matches!(receipt_verdict(&receipt)?.ack.as_ref(),Some(proto::task_operation_verdict::Ack::CancelTask(status)) if status.identity.as_ref()==Some(&identity)),
                "missing original independent cancellation {receipt:?}"
            );
            observe_task_terminal_and_stopped(
                context,
                &session,
                &identity,
                proto::TaskState::Canceled,
            )?;
            Ok(
                json!({"identity":format!("{identity:?}"),"worker":session.backend.to_string(),"actual_stop":true}),
            )
        })();
        combine(
            result,
            session.release(context).and_then(|outcome| {
                ensure!(
                    outcome == proto::TaskOperationOutcome::Accepted,
                    "independent Task release {outcome:?}"
                );
                Ok(())
            }),
        )
    }

    fn matching_delivery(
        context: &mut ScenarioContext,
        worker: &str,
        original: &str,
        event: &str,
    ) -> Result<Option<String>> {
        for index in 0..context.handle().be_count() {
            let log = context.handle().be_current_log_contents(index)?;
            for line in log.lines().filter(|line| {
                line.starts_with(novarocks_observation_markers::EXCHANGE_DELIVERY_ATTEMPT)
            }) {
                if scalar::<String>(line, "event")? != event
                    || scalar::<String>(line, "backend")? != worker
                {
                    continue;
                }
                let mut same = true;
                for key in [
                    "execution_id",
                    "source_task_key",
                    "destination_task_key",
                    "node_id",
                    "sender_ordinal",
                ] {
                    same &= scalar::<String>(line, key)? == scalar::<String>(original, key)?;
                }
                if !same {
                    continue;
                }
                let first = scalar::<u64>(line, "first")?;
                let last = scalar::<u64>(line, "last")?;
                let matches = if original
                    .starts_with(novarocks_observation_markers::EXCHANGE_RECEIVER_HOLD)
                {
                    first == scalar::<u64>(original, "first")?
                        && last == scalar::<u64>(original, "last")?
                } else {
                    (first..=last).contains(&scalar::<u64>(original, "sequence")?)
                };
                if matches {
                    return Ok(Some(line.to_owned()));
                }
            }
        }
        Ok(None)
    }

    fn matches_custody(line: &str, grant: &str) -> Result<bool> {
        if !line.starts_with(novarocks_observation_markers::EXCHANGE_SNAPSHOT)
            || !line.contains(novarocks_observation_markers::EXCHANGE_CUSTODY_COMMITTED)
        {
            return Ok(false);
        }
        for key in [
            "execution_id",
            "node_id",
            "source_task_key",
            "sender_ordinal",
            "destination_task_key",
            "sequence",
            "wire_bytes",
        ] {
            if scalar::<String>(line, key)? != scalar::<String>(grant, key)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn delivery_history(context: &mut ScenarioContext) -> Result<Value> {
        let mut calls = vec![];
        let mut distinct = BTreeMap::new();
        let mut repeated = 0;
        let mut repeated_bytes = 0;
        for be in 0..context.handle().be_count() {
            let log = context.handle().be_current_log_contents(be)?;
            let events = log
                .lines()
                .filter(|line| {
                    line.starts_with(novarocks_observation_markers::EXCHANGE_SNAPSHOT)
                        || line.starts_with(novarocks_observation_markers::EXCHANGE_SEND_PRESSURE)
                        || line.starts_with(novarocks_observation_markers::EXCHANGE_RECEIVER_HOLD)
                        || line
                            .starts_with(novarocks_observation_markers::EXCHANGE_DELIVERY_ATTEMPT)
                })
                .collect::<Vec<_>>();
            retain(context, &format!("exchange-events-{be}.json"), &events)?;
            for line in events.into_iter().filter(|line| {
                line.starts_with(novarocks_observation_markers::EXCHANGE_DELIVERY_ATTEMPT)
            }) {
                calls.push(line.to_owned());
                if scalar::<String>(line, "event")? != "attempt" {
                    continue;
                }
                let mut key = vec![];
                for field in [
                    "execution_id",
                    "backend",
                    "source_task_key",
                    "destination_task_key",
                    "node_id",
                    "sender_ordinal",
                ] {
                    key.push(scalar::<String>(line, field)?);
                }
                let first = scalar::<u64>(line, "first")?;
                let last = scalar::<u64>(line, "last")?;
                let sizes = scalar::<String>(line, "wire_bytes")?;
                ensure!(
                    last >= first && last - first + 1 == sizes.split(',').count() as u64,
                    "invalid delivery range"
                );
                for (sequence, bytes) in (first..=last).zip(sizes.split(',')) {
                    let bytes = bytes.parse::<u64>()?;
                    if let Some(original) = distinct.insert((key.clone(), sequence), bytes) {
                        ensure!(original == bytes, "replay changed unit length");
                        repeated += 1;
                        repeated_bytes += bytes;
                    }
                }
            }
        }
        Ok(
            json!({"rpc_attempts_and_results":calls,"distinct_units":distinct.len(),
            "repeated_attempt_units":repeated,"repeated_attempt_bytes":repeated_bytes}),
        )
    }

    fn blocked_data(
        &self,
        context: &mut ScenarioContext,
        jobs: &mut Vec<QueryJob>,
        evidence: &mut Value,
    ) -> Result<()> {
        // Bind the pending sender before the receiver takes its blocking position.
        let waiting = self.intent.take(2)?;
        let blocker = self.intent.take(3)?;
        let pending_token = waiting.token.clone();
        let busy_token = blocker.token.clone();
        let held = (|| -> Result<_> {
            jobs.push(QueryJob::start(context, waiting, settings(true, 120))?);
            loop {
                context.remaining("bind the pending Exchange senders before occupying Data")?;
                ensure!(jobs[2].is_in_flight(), "pending sender query exited early");
                let mut ready = true;
                for index in 0..context.handle().be_count() {
                    ready &= context.handle().selected_query_lifecycle_fault_hit(
                        index,
                        REPLAY_SEND_HOLD,
                        &pending_token,
                    )?;
                }
                if ready {
                    break;
                }
                thread::park_timeout(POLL);
            }
            jobs.push(QueryJob::start(context, blocker, settings(true, 120))?);
            let backend = HELD_BACKEND;
            while !context.handle().selected_query_lifecycle_fault_hit(
                backend,
                RECEIVER_HOLD,
                &busy_token,
            )? {
                context.remaining("occupy a real Data blocking thread")?;
                ensure!(
                    jobs[3].is_in_flight(),
                    "blocking query exited before receiver hit"
                );
                thread::park_timeout(POLL);
            }
            let binding = context
                .handle()
                .selected_execution_observation_binding(
                    backend,
                    novarocks_observation_markers::ObservationAction::ExchangeSnapshot.as_str(),
                    &pending_token,
                    Some(1),
                )?
                .context("pending receiver binding missing")?;
            let execution = binding.execution()?;
            let id = format!(
                "{}:{}:{}",
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get()
            );
            ensure!(
                binding.process()? == context.handle().worker_process_id(backend)?,
                "receiver process changed"
            );
            let worker = binding.process()?.to_string();
            let held_at = Instant::now();
            let blocker_binding = context
                .handle()
                .selected_execution_observation_binding(
                    backend,
                    novarocks_observation_markers::ObservationAction::ExchangeSnapshot.as_str(),
                    &busy_token,
                    Some(1),
                )?
                .context("blocking receiver binding missing")?;
            ensure!(
                blocker_binding.process()? == binding.process()?,
                "blocking process mismatch"
            );
            let blocker_id = format!(
                "{}:{}:1",
                blocker_binding.query_id_hi, blocker_binding.query_id_lo
            );
            end_replay_holds(context, &pending_token)?;
            loop {
                context.remaining("receive an original demand and grant credit with Data held")?;
                ensure!(
                    jobs[2].is_in_flight() && jobs[3].is_in_flight(),
                    "query exited during blocking probe"
                );
                let log = context.handle().be_current_log_contents(backend)?;
                for line in log.lines().filter(|line| {
                    line.contains(novarocks_observation_markers::EXCHANGE_SNAPSHOT)
                        && line.contains(novarocks_observation_markers::EXCHANGE_DEMAND_GRANTED)
                }) {
                    if scalar::<String>(line, "execution_id")? != id {
                        continue;
                    }
                    ensure!(
                        scalar::<u64>(line, "credit_end_offset")? > 0
                            && scalar::<u64>(line, "wire_bytes")? > 0,
                        "grant without usable credit"
                    );
                    let Some(busy) =
                        Self::matching_delivery(context, &worker, line, "data_jobs_full")?
                    else {
                        continue;
                    };
                    // Include at least one complete transport budget while
                    // the upper call and the blocking owner exit separately.
                    if held_at.elapsed() <= Duration::from_millis(TRANSPORT_MILLIS) {
                        break;
                    }
                    let entered = log
                        .lines()
                        .find(|event| {
                            event.starts_with(novarocks_observation_markers::EXCHANGE_RECEIVER_HOLD)
                                && event.contains("event=entered")
                                && event.contains(&format!("execution_id={blocker_id} "))
                                && event.contains(&format!("backend={worker} "))
                        })
                        .context("missing matching delivery hold")?;
                    let Some(interrupted) =
                        Self::matching_delivery(context, &worker, entered, "unknown")?
                    else {
                        break;
                    };
                    for event in log.lines() {
                        ensure!(
                            !Self::matches_custody(event, line)?,
                            "delivery committed before the held job exited"
                        );
                    }
                    let cancelled = Self::cancel_during_delivery(context, backend)
                        .context("cancel independent Task while delivery is blocked")?;
                    let metrics = context.handle().worker_metrics_text(backend)?;
                    let occupied = metric(
                        &metrics,
                        "novarocks_rpc_data_jobs",
                        Some(("method", "exchange_unit")),
                    )?;
                    ensure!(
                        occupied == 1 && jobs[2].is_in_flight() && jobs[3].is_in_flight(),
                        "held job exited before independent Task stop"
                    );
                    let snapshots =
                        flow_snapshots(context)?.context("missing live flow observation")?;
                    ensure!(
                        context
                            .handle()
                            .armed_query_lifecycle_fault_token(backend, RECEIVER_HOLD)?
                            .as_deref()
                            == Some(busy_token.as_str()),
                        "Data thread was released before the grant"
                    );
                    phase(
                        evidence,
                        json!({"held_data_backend":backend,"demand_granted":line,"while_held":snapshots,"held":entered,"sender_exit":interrupted,"busy":busy,"cancelled":cancelled}),
                    );
                    return Ok((backend, line.to_owned(), entered.to_owned()));
                }
                thread::park_timeout(POLL);
            }
        })();
        let cleanup = combine(
            context.handle().end_selected_query_lifecycle_fault(
                HELD_BACKEND,
                RECEIVER_HOLD,
                &busy_token,
            ),
            end_replay_holds(context, &pending_token),
        );
        let (backend, grant, entered) = combine(held, cleanup)?;
        let pending = jobs[2].finish(context, Outcome::Rows)?;
        let blocker = jobs[3].finish(context, Outcome::Rows)?;
        let log = context.handle().be_current_log_contents(backend)?;
        let identity = entered
            .strip_suffix("entered")
            .context("invalid delivery hold")?;
        let mut exits = log.lines().filter_map(|line| line.strip_prefix(identity));
        ensure!(
            exits.next() == Some("entered")
                && exits.next() == Some("expired")
                && exits.next() == Some("exited"),
            "expired blocking delivery did not exit under its original deadline: {entered}"
        );
        let history = Self::delivery_history(context)?;
        retain(context, "exchange-delivery-attempts.json", &history)?;
        let mut consumed = None;
        for line in log.lines() {
            if Self::matches_custody(line, &grant)? {
                ensure!(
                    consumed.replace(line).is_none(),
                    "duplicate receiver custody for {grant}"
                );
            }
        }
        let line = consumed.with_context(|| {
            format!("granted Unit did not reach the original receiver after release: {grant}")
        })?;
        phase(
            evidence,
            json!({"after_release":line,"pending_query":pending,"blocking_query":blocker}),
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_mismatch_keeps_original_wire_error_and_transport_object() {
        let wire = r#"{"message":"source","errorCode":3,"errorName":"USER_CANCELED","errorType":"INTERNAL_ERROR","ownerExtra":{"original":true}}"#;
        let actual = StatementFailure::Trino(serde_json::from_str(wire).unwrap());
        let error = expected_failure(actual, Outcome::Cancelled).unwrap_err();
        let actual = error.downcast_ref::<StatementFailure>().unwrap();
        let StatementFailure::Trino(actual) = actual else {
            panic!("typed source replaced");
        };
        assert_eq!(serde_json::to_string(actual).unwrap(), wire);
        let error = expected_failure(
            StatementFailure::Transport("original transport".into()),
            Outcome::Deadline,
        )
        .unwrap_err();
        assert!(
            matches!(error.downcast_ref::<StatementFailure>(), Some(StatementFailure::Transport(text)) if text == "original transport")
        );
    }
    #[test]
    fn multiple_failures_keep_both_actual_error_objects_in_order() {
        let failure = combine::<()>(
            Err(StatementFailure::Transport("original wait".into()).into()),
            Err(StatementFailure::Deadline.into()),
        )
        .unwrap_err();
        let pair = failure.downcast_ref::<ExchangeFailure>().unwrap();
        assert!(
            matches!(pair.primary.downcast_ref::<StatementFailure>(), Some(StatementFailure::Transport(text)) if text == "original wait")
        );
        assert!(matches!(
            pair.cleanup.downcast_ref::<StatementFailure>(),
            Some(StatementFailure::Deadline)
        ));
    }
    fn typed_result(fields: &[(&str, &str)], rows: Vec<Vec<TrinoValue>>) -> StatementResult {
        use novarocks_test_trino_client::{Column, TypeSignature};
        StatementResult {
            terminal_stats: None,
            columns: fields
                .iter()
                .map(|(name, ty)| Column {
                    name: (*name).into(),
                    type_name: (*ty).into(),
                    type_signature: TypeSignature::simple(*ty),
                })
                .collect(),
            rows,
            query_id: "local-typed-fixture".into(),
            pages: 1,
            update_type: None,
            update_count: None,
        }
    }
    #[test]
    fn typed_file_geometry_preserves_original_values_and_rejects_null_or_overflow() {
        let names = [
            ("content", "integer"),
            ("file_path", "varchar"),
            ("file_format", "varchar"),
            ("record_count", "bigint"),
            ("file_size_in_bytes", "bigint"),
        ];
        let valid = vec![
            TrinoValue::Integer(0),
            TrinoValue::Text("original.parquet".into()),
            TrinoValue::Text("PARQUET".into()),
            TrinoValue::Integer(4096),
            TrinoValue::Integer(1024),
        ];
        let result = typed_result(&names, vec![valid.clone()]);
        assert_eq!(
            file_geometry(&result).unwrap(),
            vec![(0, "original.parquet".into(), "PARQUET".into(), 4096, 1024)]
        );
        let mut invalid = valid.clone();
        invalid[3] = TrinoValue::Null;
        assert!(file_geometry(&typed_result(&names, vec![invalid])).is_err());
        let mut invalid = valid;
        invalid[0] = TrinoValue::Integer(i64::from(i32::MAX) + 1);
        assert!(file_geometry(&typed_result(&names, vec![invalid])).is_err());
    }
    #[test]
    fn typed_explain_preserves_original_first_line_and_rejects_nontext() {
        let result = typed_result(
            &[("plan", "varchar")],
            vec![
                vec![TrinoValue::Text("PLAN FRAGMENT 0".into())],
                vec![TrinoValue::Text("  original plan".into())],
            ],
        );
        assert_eq!(
            plan_text(&result).unwrap(),
            "PLAN FRAGMENT 0\n  original plan"
        );
        assert!(
            plan_text(&typed_result(
                &[("plan", "varchar")],
                vec![vec![TrinoValue::Null]]
            ))
            .is_err()
        );
        assert!(
            plan_text(&typed_result(
                &[("plan", "bigint")],
                vec![vec![TrinoValue::Integer(1)]]
            ))
            .is_err()
        );
    }

    #[test]
    fn bounded_and_replay_can_use_the_selected_warehouse() {
        for case in [Case::Bounded, Case::Replay] {
            let declaration = ExchangeFlow::new(case).declaration();
            assert!(matches!(
                declaration.fixture,
                ScenarioFixture::PrivateWarehouseRest
            ));
            assert!(declaration.fixture.uses_selected_object_store());
            assert!(!declaration.fixture.uses_spark());
        }
        assert!(matches!(
            ExchangeFlow::new(Case::Rebuild).declaration().fixture,
            ScenarioFixture::PrivateLocalWarehouseRest
        ));
    }

    #[test]
    fn explicit_flow_overlay_preserves_the_original_connector_configuration() {
        let base = connector_launch_config();
        let configured = ExchangeFlow::new(Case::Bounded)
            .launch_config(Path::new("unused"))
            .unwrap();
        let expected = crate::scenario::override_values(
            &base.config_overlay,
            RoleTarget::AllBe,
            RoleFile::Sidecar,
        );
        let mut actual = crate::scenario::override_values(
            &configured.config_overlay,
            RoleTarget::AllBe,
            RoleFile::Sidecar,
        );
        assert_eq!(
            actual.remove("novarocks.runtime.exchange-transport-timeout-ms"),
            Some(Some("1000")),
        );
        assert_eq!(actual, expected);
        let mut properties = crate::scenario::override_values(
            &configured.config_overlay,
            RoleTarget::AllBe,
            RoleFile::Config,
        );
        assert_eq!(
            properties.remove("exchange.max-buffer-size"),
            Some(Some("16384B"))
        );
        assert_eq!(
            properties.remove("sink.max-buffer-size"),
            Some(Some("262144B"))
        );
        assert_eq!(
            properties.remove("driver.max-page-partitioning-buffer-size"),
            Some(Some("8192B"))
        );
        assert_eq!(
            properties,
            crate::scenario::override_values(
                &base.config_overlay,
                RoleTarget::AllBe,
                RoleFile::Config
            )
        );
        assert_eq!(
            configured.config_overlay.role_overrides.len(),
            base.config_overlay.role_overrides.len() + 4
        );
        assert_eq!(
            configured.rpc_root_reply_fault.unwrap().backend_indices,
            configured
                .fault_proxies
                .backend_retained_byte_limits
                .into_keys()
                .collect()
        );
    }

    #[test]
    fn physical_tree_display_ids_never_supply_frozen_receiver_identity() {
        // The physical tree is the gather shape captured by p10-native03.
        // Its global display ordinal 1 is not an original fragment node ID.
        let tree = "PLAN FRAGMENT 0\n  OUTPUT EXPRS: *\n  STAGE PLACEMENT: singleton\n  DRIVER DOMAIN: auto\n  PARTITION: UNPARTITIONED\n0:SORT BY [k ASC NULLS FIRST]\n  1:GATHER\nPLAN FRAGMENT 1\n  OUTPUT EXPRS: *\n  STAGE PLACEMENT: scan-work\n  DRIVER DOMAIN: auto\n  PARTITION: UNPARTITIONED\n  STREAM DATA SINK\n    EXCHANGE ID: 1\n    PARTITION: UNPARTITIONED\n2:PROJECT [k]\n  3:SCAN flow.rows\n";
        // CONTRACT uses the separate completed.rs renderer's original IDs,
        // original edge identity and explicit fragment/depth fields.
        let contract = "PHYSICAL PLAN version=01\nEDGE GRAPH\n  edge7 kind=relational source={fragment=f1, projection=[v1], distribution=unconstrained, multiplicity=single-copy} destination={fragment=f0, node=n0, mapping=[f1.v1->f0.v2], distribution=singleton, multiplicity=single-copy}\nSORT [fragment=0, node=1, depth=0]\n  EXCHANGE (EXCHANGE ID: 7) [fragment=0, node=0, depth=1]\n    edge=7, imports=[v1->v2]\nSCAN flow.rows [fragment=1, node=0, depth=0]\n";
        let plan = ExplainedPlan::new(tree.into(), contract.into()).unwrap();
        let selected = plan.gather_receiver().unwrap();
        assert_eq!(selected.node, 0);
        assert_eq!(
            (
                selected.destination_fragment,
                selected.edge,
                selected.source_fragment
            ),
            (0, 7, 1)
        );
        assert!(ExplainedPlan::new(tree.into(), tree.into()).is_err());
        assert!(ExplainedPlan::new(contract.into(), tree.into()).is_err());
        assert!(ExplainedPlan::new(tree.into(), "PHYSICAL PLAN version=01".into()).is_err());
        assert!(
            ExplainedPlan::new(tree.into(), contract.replace("edge7 kind=", "edge8 kind="))
                .unwrap()
                .gather_receiver()
                .is_err()
        );
        assert!(
            ExplainedPlan::new(
                tree.replace("1:GATHER", "1:BROADCAST EXCHANGE"),
                contract.into()
            )
            .unwrap()
            .gather_receiver()
            .is_err()
        );
    }

    #[test]
    fn contract_build_selection_preserves_original_side_edge_and_fragment() {
        // This is the partitioned tree captured by p10-native03. It contains
        // no frozen build-side field and cannot supply a protocol identity.
        let tree = "PLAN FRAGMENT 0\n0:GATHER\nPLAN FRAGMENT 1\n  STREAM DATA SINK\n    EXCHANGE ID: 0\n    PARTITION: UNPARTITIONED\n1:PROJECT [p.k]\n  2:HASH JOIN (PARTITIONED, INNER, eq: [p.k = b.k])\n    3:HASH EXCHANGE\n    4:HASH EXCHANGE\nPLAN FRAGMENT 2\n  STREAM DATA SINK\n    EXCHANGE ID: 3\n    PARTITION: HASH_PARTITIONED (p.k)\n5:SCAN flow.rows (alias=p)\nPLAN FRAGMENT 3\n  STREAM DATA SINK\n    EXCHANGE ID: 4\n    PARTITION: HASH_PARTITIONED (b.k)\n6:SCAN flow.rows (alias=b)\n";
        let contract = "PHYSICAL PLAN version=01\nEDGE GRAPH\n edge10 kind=relational source={fragment=f1, projection=[v1]} destination={fragment=f0, node=n0, distribution=singleton, multiplicity=single-copy}\n edge11 kind=relational source={fragment=f2, projection=[v1]} destination={fragment=f1, node=n0, distribution=hash, multiplicity=single-copy}\n edge12 kind=relational source={fragment=f3, projection=[v1]} destination={fragment=f1, node=n1, distribution=hash, multiplicity=single-copy}\nEXCHANGE (EXCHANGE ID: 10) [fragment=0, node=0, depth=0]\nPROJECT [fragment=1, node=3, depth=0]\n HASH JOIN (PARTITIONED, INNER) [fragment=1, node=2, depth=1]\n  kind=INNER, build-side=right, distribution=PARTITIONED\n  HASH EXCHANGE (EXCHANGE ID: 11) [fragment=1, node=0, depth=2]\n  HASH EXCHANGE (EXCHANGE ID: 12) [fragment=1, node=1, depth=2]\nSCAN flow.rows [fragment=2, node=0, depth=0]\nSCAN flow.rows [fragment=3, node=0, depth=0]\n";
        let plan = ExplainedPlan::new(tree.into(), contract.into()).unwrap();
        let selected = plan.build_receiver(true).unwrap();
        assert_eq!(
            (
                selected.destination_fragment,
                selected.node,
                selected.edge,
                selected.source_fragment
            ),
            (1, 1, 12, 3)
        );
        let probe = plan.exact_join_receiver(true, false).unwrap();
        assert_eq!((probe.node, probe.edge, probe.source_fragment), (0, 11, 2));
        let output = plan.joined_result_receiver(&selected).unwrap();
        assert_eq!(
            (output.node, output.edge, output.source_fragment),
            (0, 10, 1)
        );
        assert!(plan.build_receiver(false).is_err());
        assert!(build_receiver_node(tree).is_err());
        assert!(
            ExplainedPlan::new(
                tree.into(),
                contract.replace("build-side=right", "missing-side=right")
            )
            .unwrap()
            .build_receiver(true)
            .is_err()
        );
        // Node 0 exists in two receiver fragments. A local node selector is
        // insufficient here; do not guess StageId from either display view.
        assert!(
            ExplainedPlan::new(
                tree.into(),
                contract.replace("build-side=right", "build-side=left")
            )
            .unwrap()
            .build_receiver(true)
            .is_err()
        );
        let left = contract
            .replace("build-side=right", "build-side=left")
            .replace("fragment=f0, node=n0", "fragment=f0, node=n9")
            .replace(
                "[fragment=0, node=0, depth=0]",
                "[fragment=0, node=9, depth=0]",
            );
        let selected = ExplainedPlan::new(tree.into(), left)
            .unwrap()
            .build_receiver(true)
            .unwrap();
        assert_eq!(
            (
                selected.destination_fragment,
                selected.node,
                selected.edge,
                selected.source_fragment
            ),
            (1, 0, 11, 2)
        );
    }

    #[test]
    fn gather_selection_requires_the_exact_singleton_edge_and_global_sort_input() {
        let edge = "edge7 kind=relational source={fragment=f1, projection=[v1], distribution=unconstrained, multiplicity=single-copy} destination={fragment=f0, node=n42, mapping=[f1.v1->f0.v2], distribution=singleton, multiplicity=single-copy}\n";
        let tree = "SORT [fragment=0, node=9, depth=0]\n EXCHANGE (EXCHANGE ID: 7) [fragment=0, node=42, depth=1]\nSCAN flow.rows [fragment=1, node=1, depth=0]\n";
        let plan = format!("{edge}{tree}");
        assert_eq!(singleton_receiver_node(&plan).unwrap(), 42);
        // A singleton source is not authority for a broadcast destination.
        let broadcast = edge
            .replace("distribution=unconstrained", "distribution=singleton")
            .replace(
                "mapping=[f1.v1->f0.v2], distribution=singleton",
                "mapping=[f1.v1->f0.v2], distribution=broadcast",
            );
        assert!(singleton_receiver_node(&format!("{broadcast}{tree}")).is_err());
        assert!(singleton_receiver_node(&plan.replace("node=n42", "node=n43")).is_err());
        assert!(
            singleton_receiver_node(
                &plan.replace("fragment=f0, node=n42", "fragment=f2, node=n42")
            )
            .is_err()
        );
        assert!(singleton_receiver_node(&plan.replace("SORT [", "PROJECT [")).is_err());
        assert!(singleton_receiver_node(&format!("{edge}{plan}")).is_err());
        assert!(singleton_receiver_node("PROJECT [fragment=0, node=0, depth=0]\nSCAN flow.rows [fragment=0, node=1, depth=1]\n").is_err());
        let unrelated = tree.replace(
            "SORT [fragment=0, node=9, depth=0]\n",
            "PROJECT [fragment=0, node=8, depth=0]\n SORT [fragment=0, node=9, depth=1]\n PROJECT [fragment=0, node=10, depth=1]\n",
        ).replace("node=42, depth=1", "node=42, depth=2");
        assert!(singleton_receiver_node(&format!("{edge}{unrelated}")).is_err());
    }

    #[test]
    fn receiver_selection_uses_the_declared_join_side_and_never_guesses_a_remote_input() {
        let plan = "HASH JOIN (PARTITIONED, INNER) [fragment=2, node=9, depth=0]\n kind=INNER, build-side=right, distribution=PARTITIONED\n PROJECT [fragment=2, node=1, depth=1]\n HASH EXCHANGE (EXCHANGE ID: 3) [fragment=2, node=41, depth=2]\n PROJECT [fragment=2, node=2, depth=1]\n HASH EXCHANGE (EXCHANGE ID: 4) [fragment=2, node=42, depth=2]\n";
        assert_eq!(build_receiver_node(plan).unwrap(), 42);
        assert_eq!(
            build_receiver_node(&plan.replace("build-side=right", "build-side=left")).unwrap(),
            41
        );
        assert!(
            build_receiver_node(&plan.replace("build-side=right", "omitted-side=right")).is_err()
        );
        assert!(
            build_receiver_node(&format!(
                "{plan}HASH EXCHANGE (EXCHANGE ID: 5) [fragment=2, node=43, depth=2]\n"
            ))
            .is_err()
        );
    }

    #[test]
    fn observation_parser_rejects_missing_duplicate_and_non_finite_samples() {
        assert_eq!(metric("m 0\n", "m", None).unwrap(), 0);
        assert!(metric("", "m", None).is_err());
        assert!(metric("m 0\nm 1\n", "m", None).is_err());
        assert!(metric("m NaN\n", "m", None).is_err());
        assert!(metric("m -1\n", "m", None).is_err());
    }

    #[test]
    fn source_park_parser_preserves_actual_driver_generation_and_epoch() {
        let identity = "task_key=Some((11, 22))";
        let source = "source_name=\"EXCHANGE_SOURCE (id=6)\"";
        let park = &*format!(
            "{} event=driver_park task_key=Some((11, 22)) driver_id=9 reason=InputEmpty frozen_generation=7 current_generation=7 block_epoch=41 source_name=\"EXCHANGE_SOURCE (id=6)\"\n",
            novarocks_observation_markers::EXCHANGE_SNAPSHOT
        );
        let wake = &*format!(
            "{} event=driver_wake task_key=Some((11, 22)) driver_id=9 blocked_generation=7 current_generation=8 block_epoch=41\n",
            novarocks_observation_markers::EXCHANGE_SNAPSHOT
        );
        let actual = current_park(park, identity, source).unwrap().unwrap();
        assert_eq!((actual.driver, actual.epoch, actual.generation), (9, 41, 7));
        assert!(
            current_park(&format!("{wake}{park}"), identity, source)
                .unwrap()
                .is_none()
        );
        assert!(
            current_park(&format!("{park}{wake}"), identity, source)
                .unwrap()
                .is_none()
        );
        assert!(
            current_park(park, identity, "source_name=\"EXCHANGE_SOURCE (id=5)\"")
                .unwrap()
                .is_none()
        );
        assert!(
            current_park(
                &park.replace("frozen_generation=7", "frozen_generation=Some(7)"),
                identity,
                source
            )
            .is_err()
        );
        assert!(
            current_park(
                &format!(
                    "{park}{}",
                    wake.replace("blocked_generation=7", "blocked_generation=6")
                ),
                identity,
                source
            )
            .is_err()
        );
        let initial_park = park.replace("generation=7", "generation=0");
        assert_eq!(
            current_park(&initial_park, identity, source)
                .unwrap()
                .unwrap()
                .generation,
            0
        );
        let initial_wake = wake.replace("blocked_generation=7", "blocked_generation=0");
        assert!(
            current_park(&format!("{initial_wake}{initial_park}"), identity, source)
                .unwrap()
                .is_none()
        );
        assert!(
            current_park(
                &park.replace("current_generation=7", "current_generation=8"),
                identity,
                source
            )
            .unwrap()
            .is_none()
        );
    }
}

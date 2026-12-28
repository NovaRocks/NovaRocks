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

//! Best-effort maintenance after the original S publication is confirmed.
//! The command owns the call across waits. Only physical disposal releases it.

use super::{MvActionExitUnproven, MvCommandRequest};
use crate::domain::refresh::target_binding::MvTargetBinding;
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorMetadataMaintenanceResolver,
    ConnectorMetadataMaintenanceSession, ConnectorMvMaintenanceTarget, ConnectorMvStorageRole,
    ConnectorOperationControl, ConnectorRequestContext, ExternalMutationEffect,
    ExternalMutationFinalization,
};
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorMutationOperationId, ConnectorTableHandle,
    ConnectorTableIdentity, ConnectorTableObjectId,
};
use novarocks_query::api::StatementBackendHealthFailure as Health;
use novarocks_table_maintenance::metadata_maintenance::{
    KnownUncommittedMetadataMaintenance as Rejection, MetadataMaintenanceCall,
    MetadataMaintenanceIntent, MetadataMaintenanceSendState,
    ResolvedMetadataMaintenance as Outcome,
};
use std::{
    sync::Arc,
    task::{Context, Poll, ready},
    time::{Instant, SystemTime},
};

pub(super) struct Target {
    name: ConnectorTableIdentity,
    handle: ConnectorTableHandle,
    expected: ConnectorMvMaintenanceTarget,
}

impl Target {
    pub(super) fn state(binding: &MvTargetBinding, object: ConnectorTableObjectId) -> Self {
        Self::bound(binding, object, ConnectorMvStorageRole::AggregateState)
    }

    fn bound(
        binding: &MvTargetBinding,
        object: ConnectorTableObjectId,
        role: ConnectorMvStorageRole,
    ) -> Self {
        Self {
            name: binding.identity().clone(),
            handle: binding.handle().clone(),
            expected: ConnectorMvMaintenanceTarget { role, object },
        }
    }
}

pub(super) struct Targets {
    pin: ConnectorControlPlanningPin,
    storage: Target,
    state: Option<Target>,
}

impl Targets {
    pub(super) fn new(
        storage: &MvTargetBinding,
        object: ConnectorTableObjectId,
        state: Option<Target>,
    ) -> Self {
        Self {
            pin: storage.planning_pin().clone(),
            storage: Target::bound(storage, object, ConnectorMvStorageRole::Result),
            state,
        }
    }
}

pub(super) fn refresh_start(request: &MvCommandRequest, published: bool) -> Option<SystemTime> {
    match request {
        MvCommandRequest::Refresh {
            statement_started_at,
            ..
        } if published => Some(*statement_started_at),
        _ => None,
    }
}

fn cutoff(start: SystemTime, retention_ms: i64) -> Option<i64> {
    let millis = start
        .duration_since(SystemTime::UNIX_EPOCH)
        .ok()?
        .as_millis();
    i64::try_from(millis)
        .ok()?
        .checked_sub(retention_ms)
        .filter(|cutoff| *cutoff >= 0)
}

#[derive(Default)]
// Design: ADR-0421 (docs/adr/ADR-0421-expire-owned-iceberg-snapshots-after-refresh.md)
pub(super) struct RefreshExpiry {
    phase: Phase,
    // The command releases this generation only after its I/O has quiesced.
    pin: Option<ConnectorControlPlanningPin>,
}

#[derive(Default)]
enum Phase {
    Decide {
        targets: Box<Targets>,
        start: SystemTime,
    },
    Running {
        work: Box<Work>,
    },
    #[default]
    Done,
}

struct Work {
    // The running table owns the stable call. The next table can start only
    // after this call has returned and released the original execution.
    call: Option<MetadataMaintenanceCall>,
    current: Target,
    state: Option<Target>,
    session: ConnectorMetadataMaintenanceSession,
    context: ConnectorRequestContext,
    query: Arc<str>,
    cutoff_ms: i64,
    maximum: u32,
    started: Instant,
}

impl RefreshExpiry {
    pub(super) fn done(&self) -> bool {
        matches!(self.phase, Phase::Done)
    }

    pub(super) fn release_after_io(&mut self) {
        self.pin.take();
    }

    pub(super) fn missing_binding(
        query: Option<&Arc<str>>,
        error: &novarocks_query::session_error::QueryServiceError,
    ) {
        let fields = serde_json::json!({
            "client_query_id": query.map_or("", Arc::as_ref), "role": "storage",
            "catalog": "", "namespace": "", "table": "", "object_id": "", "operation_id": "",
            "cutoff_ms": "", "max_snapshots_to_expire": "", "planned_removed_snapshots": "",
            "deleted_files": "", "failed_files": "", "elapsed_ms": "",
            "conclusion": "skipped", "error_kind": "MissingBinding", "error": error.to_string(),
        });
        tracing::warn!(
            "{} {}",
            novarocks_observation_markers::MV_REFRESH_SNAPSHOT_EXPIRY,
            fields
        );
    }

    pub(super) fn decide(&mut self, start: SystemTime, targets: Targets) {
        self.phase = Phase::Decide {
            targets: Box::new(targets),
            start,
        };
    }

    pub(super) fn poll_business(
        &mut self,
        resolver: &dyn ConnectorMetadataMaintenanceResolver,
        query: Option<&Arc<str>>,
        context: &ConnectorRequestContext,
        io: &Arc<super::MetadataIoAdmission>,
        may_start: impl Fn() -> bool,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), Health>> {
        if let Phase::Decide { targets, start } = &self.phase {
            let started = Instant::now();
            let session =
                resolver.acquire_exact_metadata_maintenance(targets.pin.control_runtime_id());
            let policy = session.and_then(|session| {
                let policy = session.refresh_snapshot_expiry_policy()?;
                Ok((session, policy))
            });
            let (session, policy) = match policy {
                Ok((_, policy)) if policy.max_snapshots_to_expire == 0 => {
                    self.phase = Phase::Done;
                    return Poll::Ready(Ok(()));
                }
                Ok(pair) => pair,
                Err(error) => {
                    targets.skipped(query, started, None, error);
                    self.phase = Phase::Done;
                    return Poll::Ready(Ok(()));
                }
            };
            let maximum = policy.max_snapshots_to_expire;
            let Some(cutoff_ms) = cutoff(*start, policy.retention_ms) else {
                targets.skipped(
                    query,
                    started,
                    Some(maximum),
                    ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        "MV snapshot expiry cutoff is outside Unix milliseconds",
                    ),
                );
                self.phase = Phase::Done;
                return Poll::Ready(Ok(()));
            };
            let Phase::Decide { targets, .. } = std::mem::take(&mut self.phase) else {
                unreachable!()
            };
            self.pin = Some(targets.pin);
            self.phase = Phase::Running {
                work: Box::new(Work {
                    call: None,
                    current: targets.storage,
                    state: targets.state,
                    session,
                    context: context.clone().with_io_admission(io.clone()),
                    query: query.cloned().unwrap_or_default(),
                    cutoff_ms,
                    maximum,
                    started,
                }),
            };
        }
        self.poll(may_start, cx)
    }

    pub(super) fn poll_retirement(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Health>> {
        // A handed-off command never starts another table.
        self.poll(|| false, cx)
    }

    fn poll(
        &mut self,
        may_start: impl Fn() -> bool,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), Health>> {
        if let Phase::Running { work, .. } = &mut self.phase {
            ready!(work.poll(may_start, cx))?;
        }
        self.phase = Phase::Done;
        Poll::Ready(Ok(()))
    }
}

impl Work {
    fn poll(
        &mut self,
        may_start: impl Fn() -> bool,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), Health>> {
        loop {
            if self.call.is_none() {
                let admission = self.context.original_operation_control().check_active();
                if admission.is_err() || !may_start() {
                    let error = admission.err().unwrap_or_else(|| {
                        ConnectorError::new(
                            ConnectorErrorKind::Cancelled,
                            "MV refresh stopped before snapshot expiry",
                        )
                    });
                    let skipped = Conclusion::error("skipped", error.kind(), &error);
                    self.record(None, &skipped);
                    if let Some(next) = self.state.take() {
                        self.current = next;
                        self.started = Instant::now();
                        self.record(None, &skipped);
                    }
                    return Poll::Ready(Ok(()));
                }
                let id =
                    ConnectorMutationOperationId::from_bytes(uuid::Uuid::now_v7().into_bytes());
                let intent = MetadataMaintenanceIntent::RefreshSnapshotExpiry {
                    handle: self.current.handle.clone(),
                    target: self.current.expected.clone(),
                    older_than_ms: self.cutoff_ms,
                    max_snapshots_to_expire: self.maximum,
                };
                match MetadataMaintenanceCall::try_new_on_session(
                    self.session.clone(),
                    id,
                    self.current.name.clone(),
                    intent,
                    self.context.clone(),
                ) {
                    Ok(call) => self.call = Some(call),
                    Err(outcome) => self.record(Some(id), &Conclusion::from_outcome(&outcome)),
                }
            }
            if let Some(call) = self.call.as_mut() {
                use std::future::Future;
                let id = call.operation_id();
                let polled = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let outcome = ready!(std::pin::pin!(call.resolve()).poll(cx));
                    let exit = ready!(call.poll_refresh_exit(cx));
                    Poll::Ready((outcome, exit))
                }));
                match polled {
                    Ok(Poll::Pending) => return Poll::Pending,
                    Ok(Poll::Ready((outcome, exit))) => {
                        self.record(Some(id), &Conclusion::from_outcome(&outcome));
                        exit.map_err(|error| {
                            Health::actual_exit_unproven(
                                "MV snapshot expiry execution failed",
                                Arc::new(error),
                            )
                        })?;
                    }
                    Err(_) => {
                        let error = ConnectorError::new(
                            ConnectorErrorKind::Internal,
                            "MV snapshot expiry poll did not return normally",
                        );
                        let outcome = call.interrupted_refresh_outcome(error);
                        self.record(Some(id), &Conclusion::from_outcome(&outcome));
                        return Poll::Ready(Err(Health::actual_exit_unproven(
                            "MV snapshot expiry poll did not return normally",
                            Arc::new(MvActionExitUnproven),
                        )));
                    }
                }
                self.call = None;
            }
            let Some(next) = self.state.take() else {
                return Poll::Ready(Ok(()));
            };
            self.current = next;
            self.context = self.context.clone().after_external_effect();
            self.started = Instant::now();
        }
    }

    fn record(&self, id: Option<ConnectorMutationOperationId>, conclusion: &Conclusion) {
        conclusion.record(
            &self.current,
            &self.query,
            id,
            Some(self.cutoff_ms),
            Some(self.maximum),
            self.started,
        );
    }
}

impl Targets {
    fn skipped(
        &self,
        query: Option<&Arc<str>>,
        started: Instant,
        maximum: Option<u32>,
        error: ConnectorError,
    ) {
        let conclusion = Conclusion::error("skipped", error.kind(), &error);
        for target in std::iter::once(&self.storage).chain(self.state.iter()) {
            conclusion.record(
                target,
                query.map_or("", Arc::as_ref),
                None,
                None,
                maximum,
                started,
            );
        }
    }
}

#[derive(Default)]
struct Conclusion {
    name: &'static str,
    planned: Option<u64>,
    deleted: Option<u64>,
    failed: Option<u64>,
    error_kind: String,
    error: String,
}

impl Conclusion {
    fn error(
        name: &'static str,
        kind: impl std::fmt::Debug,
        error: impl std::fmt::Display,
    ) -> Self {
        Self {
            name,
            error_kind: format!("{kind:?}"),
            error: error.to_string(),
            ..Self::default()
        }
    }

    fn from_outcome(outcome: &Outcome) -> Self {
        match outcome {
            Outcome::KnownCommitted(done) => {
                if done.effect == ExternalMutationEffect::NoOp {
                    return Self {
                        name: "no_op",
                        ..Self::default()
                    };
                }
                let mut result = match &done.cleanup {
                    ExternalMutationFinalization::Complete => Self {
                        name: "committed",
                        ..Self::default()
                    },
                    ExternalMutationFinalization::Failed(error) => {
                        Self::error("committed_reclamation_incomplete", error.kind(), error)
                    }
                };
                let summary = done.receipt.summary();
                result.planned = Some(summary.affected_versions);
                if done.cleanup == ExternalMutationFinalization::Complete
                    || summary.cleanup_succeeded != 0
                    || summary.cleanup_failed != 0
                {
                    result.deleted = Some(summary.cleanup_succeeded);
                    result.failed = Some(summary.cleanup_failed);
                }
                result
            }
            Outcome::KnownUncommitted { failure, .. } => match failure {
                Rejection::Planning(error) => Self::error("rejected", error.kind(), error),
                Rejection::Connector(error) => Self::error("rejected", error.kind(), error),
            },
            Outcome::CommitUnknown { failure } => Self::error("unknown", failure.kind(), failure),
            Outcome::ContractFailure { error, send_state } => {
                let name = match send_state {
                    MetadataMaintenanceSendState::ConfirmedNotSent => "rejected",
                    MetadataMaintenanceSendState::PossiblySent => "unknown",
                };
                Self::error(name, error.kind(), error)
            }
        }
    }

    fn record(
        &self,
        target: &Target,
        query: &str,
        id: Option<ConnectorMutationOperationId>,
        cutoff_ms: Option<i64>,
        maximum: Option<u32>,
        started: Instant,
    ) {
        let role = match target.expected.role {
            ConnectorMvStorageRole::Result => "storage",
            ConnectorMvStorageRole::AggregateState => "state",
        };
        let fields = serde_json::json!({
            "client_query_id": query, "role": role, "catalog": target.name.catalog_name.as_str(),
            "namespace": target.name.namespace.as_ref(), "table": target.name.table.as_ref(),
            "object_id": hex::encode(target.expected.object.as_bytes()),
            "operation_id": id.map(|id| hex::encode(id.to_bytes())).unwrap_or_default(),
            "cutoff_ms": number(cutoff_ms), "max_snapshots_to_expire": number(maximum),
            "planned_removed_snapshots": number(self.planned), "deleted_files": number(self.deleted),
            "failed_files": number(self.failed), "elapsed_ms": started.elapsed().as_millis(),
            "conclusion": self.name, "error_kind": self.error_kind, "error": self.error,
        });
        tracing::info!(
            "{} {}",
            novarocks_observation_markers::MV_REFRESH_SNAPSHOT_EXPIRY,
            fields
        );
    }
}

fn number(value: Option<impl Into<serde_json::Value>>) -> serde_json::Value {
    value.map_or_else(|| "".into(), Into::into)
}

#[cfg(test)]
mod tests;

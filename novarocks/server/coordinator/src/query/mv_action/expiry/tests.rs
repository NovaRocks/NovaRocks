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

//! White-box: observe the original installed call and its exact generation
//! while the statement's I/O owner is servicing a suspended operation.

use super::*;
use crate::query_execution::maintenance::io_admission::{
    MetadataIoAdmission, fixtures::original_governor,
};
use bytes::Bytes;
use novarocks_catalog::{ConnectorControlHost, test_support};
use novarocks_connector_api::connector::{
    ConnectorControlBinding, ConnectorControlResolver, ConnectorMetadataCleanupResponsibility,
    ConnectorMetadataMaintenance, ConnectorMetadataMaintenanceExecuteRequest,
    ConnectorMetadataMaintenanceExecution, ConnectorMetadataMaintenanceExecutionSource,
    ConnectorMetadataMaintenanceFuture, ConnectorMetadataMaintenanceOperation,
    ConnectorMetadataMaintenanceOutcome, ConnectorMetadataMaintenancePlan,
    ConnectorMetadataMaintenancePlanSummary, ConnectorMetadataMaintenancePlanningRequest,
    ConnectorMetadataMaintenanceReceipt, ConnectorMetadataMaintenanceReceiptSummary,
    ConnectorMutationFailure, ConnectorMutationFailureKind, ConnectorRefreshSnapshotExpiryPolicy,
    ExternalMutationEvidence, ExternalMutationOutcome,
};
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogName, LakePublicationDisposition as Disposition,
    LocalConnectorBindingKey,
};
use novarocks_resource_api::{SharedDependency, stop::StopSource};
use std::{
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    task::Waker,
    time::Duration,
};

fn target(role: ConnectorMvStorageRole) -> Target {
    let name = match role {
        ConnectorMvStorageRole::Result => "result",
        ConnectorMvStorageRole::AggregateState => "state",
    };
    let catalog = CatalogName::parse("ice").unwrap();
    Target {
        name: ConnectorTableIdentity {
            catalog_name: catalog.clone(),
            namespace: "ns".into(),
            table: name.into(),
        },
        handle: ConnectorTableHandle::try_new(catalog, Bytes::from(name)).unwrap(),
        expected: ConnectorMvMaintenanceTarget {
            role,
            object: ConnectorTableObjectId::try_new(Bytes::from(format!("uuid-{name}"))).unwrap(),
        },
    }
}

#[test]
fn only_a_confirmed_refresh_uses_the_original_clock() {
    use crate::mv::domain::application::{
        MvRefreshRequest, MvRefreshRequestMode, MvRepartitionFields,
    };
    use novarocks_sql::planning::mv::SqlMvTarget;
    let statement = MvRefreshRequest {
        name_parts: vec!["ns".into(), "mv".into()],
        mode: MvRefreshRequestMode::IncrementalAllowed,
    };
    let target = SqlMvTarget {
        catalog: Some("ice".into()),
        database: "ns".into(),
        name: "mv".into(),
    };
    let start = SystemTime::UNIX_EPOCH + Duration::from_micros(8_999);
    let refresh = MvCommandRequest::Refresh {
        statement: statement.clone(),
        requested: target.clone(),
        session_properties: Arc::default(),
        statement_started_at: start,
    };
    assert_eq!(refresh_start(&refresh, true), Some(start));
    assert_eq!(refresh_start(&refresh, false), None);
    let repartition = MvCommandRequest::Repartition {
        statement,
        target,
        fields: MvRepartitionFields {
            owner: LocalConnectorBindingKey {
                catalog_name: CatalogName::parse("ice").unwrap(),
                incarnation: novarocks_connector_types::LocalConnectorBindingEpoch::from_bytes(
                    [8; 16],
                ),
            },
            properties: Arc::from([]),
            partitioning_index: 0,
        },
    };
    assert_eq!(refresh_start(&repartition, true), None);
    assert_eq!(cutoff(start, 0), Some(8));
    assert_eq!(cutoff(start, 8), Some(0));
    assert_eq!(cutoff(start, 9), None);
    assert_eq!(
        cutoff(SystemTime::UNIX_EPOCH - Duration::from_millis(1), 0),
        None
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Applied,
    NoOp,
    PlanningRefusal,
    ReadRefusal,
    Unknown,
    Incomplete,
    DelayedExit,
    Poisoned,
}

#[derive(Default)]
struct Events {
    plans: Mutex<Vec<(ConnectorMutationOperationId, ConnectorMvStorageRole)>>,
    begins: AtomicUsize,
    reads: AtomicUsize,
    commits: AtomicUsize,
    deletes: AtomicUsize,
    policies: AtomicUsize,
    exits: AtomicUsize,
}

struct Connector {
    descriptor: CatalogConnectorBinding,
    key: LocalConnectorBindingKey,
    mode: Mode,
    maximum: u32,
    events: Arc<Events>,
}

fn failure() -> ConnectorMutationFailure {
    ConnectorMutationFailure::new(
        ConnectorMutationFailureKind::Unavailable,
        "object store unavailable",
    )
}

impl ConnectorMetadataMaintenance for Connector {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }
    fn binding_key(&self) -> &LocalConnectorBindingKey {
        &self.key
    }
    fn refresh_snapshot_expiry_policy(
        &self,
    ) -> Result<ConnectorRefreshSnapshotExpiryPolicy, ConnectorError> {
        self.events.policies.fetch_add(1, SeqCst);
        Ok(ConnectorRefreshSnapshotExpiryPolicy {
            retention_ms: 5,
            max_snapshots_to_expire: self.maximum,
        })
    }
    fn plan_maintenance(
        &self,
        request: ConnectorMetadataMaintenancePlanningRequest,
    ) -> ConnectorMetadataMaintenanceFuture<'_, ConnectorMetadataMaintenancePlan> {
        Box::pin(async move {
            let role = request.operation().mv_target().unwrap().role;
            let original = target(role);
            assert_eq!(
                request.operation(),
                &ConnectorMetadataMaintenanceOperation::refresh_snapshot_expiry(
                    original.handle,
                    original.expected,
                    10,
                    self.maximum,
                )
                .unwrap()
            );
            assert!(request.context.fresh_catalog_observation_required());
            if self.mode == Mode::DelayedExit && role == ConnectorMvStorageRole::AggregateState {
                assert_eq!(self.events.exits.load(SeqCst), 1);
            }
            self.events
                .plans
                .lock()
                .unwrap()
                .push((request.operation_id(), role));
            tokio::task::yield_now().await;
            tokio::task::yield_now().await;
            if self.mode == Mode::PlanningRefusal {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "planning refused",
                ));
            }
            ConnectorMetadataMaintenancePlan::try_new(
                &request,
                [3; 32],
                ConnectorMetadataMaintenancePlanSummary::new(1, 2, 3, 4, 5),
                Bytes::from_static(b"plan"),
            )
        })
    }
    fn begin_execute(
        &self,
        request: ConnectorMetadataMaintenanceExecuteRequest,
    ) -> Result<ConnectorMetadataMaintenanceExecution, ConnectorError> {
        self.events.begins.fetch_add(1, SeqCst);
        let mode = self.mode;
        let descriptor = self.descriptor.clone();
        let epoch = self.key.incarnation;
        let events = self.events.clone();
        let body: ConnectorMetadataMaintenanceFuture<'static, ConnectorMetadataMaintenanceOutcome> =
            Box::pin(async move {
                let plan = &request.plan;
                let context = request.context;
                let control = context.original_operation_control();
                let io = context
                    .io_admission()
                    .unwrap()
                    .upgrade()
                    .expect("live original admission");
                let publication = context.open_publication()?;
                let rejected = || ExternalMutationOutcome::KnownUncommitted {
                    failure: failure(),
                    cleanup: ExternalMutationFinalization::Complete,
                };
                tokio::task::yield_now().await;
                if control.check_active().is_err() {
                    return Ok(rejected());
                }
                {
                    let _read = io.request(SharedDependency::LocalHost)?.admitted().await?;
                    events.reads.fetch_add(1, SeqCst);
                    if mode == Mode::ReadRefusal {
                        return Ok(rejected());
                    }
                }
                tokio::task::yield_now().await;
                if mode != Mode::NoOp {
                    if control.check_active().is_err() {
                        return Ok(rejected());
                    }
                    let _commit = io.request(SharedDependency::LocalHost)?.admitted().await?;
                    if control.check_active().is_err() || publication.authorize().is_err() {
                        return Ok(rejected());
                    }
                    events.commits.fetch_add(1, SeqCst);
                    tokio::task::yield_now().await;
                    if mode == Mode::Unknown || control.check_active().is_err() {
                        publication.observe(Some(Disposition::CommitUnknown), false, true);
                        return Ok(ExternalMutationOutcome::CommitUnknown {
                            failure: failure(),
                            evidence: ExternalMutationEvidence::try_new(
                                1,
                                descriptor,
                                epoch,
                                plan.operation_id(),
                                plan.operation_kind(),
                                Bytes::from_static(b"evidence"),
                            )?,
                        });
                    }
                }
                if mode != Mode::NoOp {
                    publication.observe(Some(Disposition::KnownCommitted), false, false);
                    let _delete = io.request(SharedDependency::LocalHost)?.admitted().await?;
                    publication.authorize()?;
                    events.deletes.fetch_add(1, SeqCst);
                    publication.observe(Some(Disposition::KnownCommitted), true, true);
                }
                Ok(ExternalMutationOutcome::KnownCommitted {
                    effect: if mode == Mode::NoOp {
                        ExternalMutationEffect::NoOp
                    } else {
                        ExternalMutationEffect::Applied
                    },
                    receipt: ConnectorMetadataMaintenanceReceipt::try_new(
                        descriptor,
                        epoch,
                        plan.operation_id(),
                        plan.operation_kind(),
                        plan.request_digest(),
                        plan.plan_digest(),
                        plan.intent_digest(),
                        ConnectorMetadataMaintenanceReceiptSummary::default(),
                        Bytes::new(),
                    )?,
                    cleanup: if mode == Mode::Incomplete {
                        ExternalMutationFinalization::Failed(failure())
                    } else {
                        ExternalMutationFinalization::Complete
                    },
                    finalization: ExternalMutationFinalization::Complete,
                })
            });
        Ok(ConnectorMetadataMaintenanceExecution::from_source(
            Arc::new(Execution {
                body: Mutex::new(Some(body)),
                result: Mutex::default(),
                poisoned: mode == Mode::Poisoned,
                exit_polls: AtomicUsize::new(if mode == Mode::DelayedExit { 2 } else { 0 }),
                events: self.events.clone(),
            }),
        ))
    }
}

struct Execution {
    body: Mutex<
        Option<ConnectorMetadataMaintenanceFuture<'static, ConnectorMetadataMaintenanceOutcome>>,
    >,
    result: Mutex<Option<Result<ConnectorMetadataMaintenanceOutcome, ConnectorError>>>,
    poisoned: bool,
    exit_polls: AtomicUsize,
    events: Arc<Events>,
}
impl ConnectorMetadataMaintenanceExecutionSource for Execution {
    fn cleanup_responsibility(&self) -> ConnectorMetadataCleanupResponsibility {
        if self.poisoned || self.exit_polls.load(SeqCst) != 0 || self.body.lock().unwrap().is_some()
        {
            ConnectorMetadataCleanupResponsibility::Retained
        } else {
            ConnectorMetadataCleanupResponsibility::Disposed
        }
    }
    fn poll_result(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ConnectorMetadataMaintenanceOutcome, ConnectorError>> {
        let mut body = self.body.lock().unwrap();
        if body.is_none() {
            match self.exit_polls.fetch_sub(1, SeqCst) {
                2 => {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                1 => {
                    self.events.exits.fetch_add(1, SeqCst);
                    return Poll::Ready(self.result.lock().unwrap().clone().unwrap());
                }
                _ => panic!("repolled a disposed or poisoned execution"),
            }
        }
        let outcome = ready!(body.as_mut().unwrap().as_mut().poll(cx));
        *self.result.lock().unwrap() = Some(outcome.clone());
        body.take();
        if self.poisoned {
            return Poll::Ready(Err(ConnectorError::new(
                ConnectorErrorKind::Internal,
                "execution destructor failed",
            )));
        }
        Poll::Ready(outcome)
    }
    fn retained_result(
        &self,
    ) -> Option<Result<ConnectorMetadataMaintenanceOutcome, ConnectorError>> {
        self.result.lock().unwrap().clone()
    }
}

fn install(mode: Mode, maximum: u32) -> (ConnectorControlHost, Targets, Arc<Events>) {
    let catalog = CatalogName::parse("ice").unwrap();
    let original = test_support::test_control_binding_for(catalog.clone(), 8);
    let events = Arc::new(Events::default());
    let connector = Arc::new(Connector {
        descriptor: original.descriptor().clone(),
        key: LocalConnectorBindingKey {
            catalog_name: catalog.clone(),
            incarnation: original.incarnation(),
        },
        events: events.clone(),
        mode,
        maximum,
    });
    let binding = ConnectorControlBinding::try_new_with_all_capabilities_and_metadata_maintenance(
        original.descriptor().clone(),
        original.incarnation(),
        original.control_runtime_id(),
        original.metadata().clone(),
        original.planning().clone(),
        original.execution_distribution().clone(),
        None,
        None,
        Some(connector),
        None,
        None,
    )
    .unwrap();
    let host = ConnectorControlHost::new();
    test_support::register_binding(&host, binding).unwrap();
    let pin = host.acquire_current(&catalog).unwrap();
    let targets = Targets {
        pin,
        storage: target(ConnectorMvStorageRole::Result),
        state: Some(target(ConnectorMvStorageRole::AggregateState)),
    };
    (host, targets, events)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stop {
    Never,
    Before,
    BeforeSend(usize),
    AfterSend(usize),
    Between,
}

#[tokio::test]
async fn resumed_calls_use_the_original_generation_until_disposal_across_repeated_failures() {
    use novarocks_query::{
        api::StatementExternalEffectDisposition as Effect,
        cancellation::deadlines::StatementService,
        identity::StatementIdentity,
        query_control::QueryApplicationControl,
        session_control::{
            GovernedStatementFinishOutcome as Finish, QueryControlService, SessionIdentity,
        },
    };
    use novarocks_query_admission::{
        AdmissionConfig, CancellationReason as Reason, StatementScheduling,
    };
    let control = StatementService::test_ready(AdmissionConfig::default());
    let service = QueryControlService::new(Arc::new(QueryApplicationControl::default()));
    let mut cases = vec![
        (Mode::ReadRefusal, 4, true, Stop::Never),
        (Mode::Unknown, 4, true, Stop::Never),
        (Mode::Incomplete, 4, true, Stop::Never),
        (Mode::Unknown, 4, true, Stop::Never),
        (Mode::Incomplete, 4, true, Stop::Never),
        (Mode::PlanningRefusal, 4, true, Stop::Never),
        (Mode::NoOp, 4, true, Stop::Never),
        (Mode::Applied, 4, false, Stop::Never),
        (Mode::DelayedExit, 4, true, Stop::Never),
        (Mode::Applied, 0, true, Stop::Never),
    ]
    .into_iter()
    .map(|case| (case, Reason::Requested))
    .collect::<Vec<_>>();
    for reason in [
        Reason::Requested,
        Reason::DeadlineExceeded,
        Reason::ClusterMemory(novarocks_failure_types::ClusterMemoryFailure::Pressure),
    ] {
        cases.extend(
            [
                (Mode::Applied, 4, true, Stop::Before),
                (Mode::Applied, 4, true, Stop::BeforeSend(1)),
                (Mode::Applied, 4, true, Stop::AfterSend(1)),
                (Mode::Applied, 4, true, Stop::Between),
                (Mode::Applied, 4, true, Stop::BeforeSend(2)),
                (Mode::Applied, 4, true, Stop::AfterSend(2)),
            ]
            .into_iter()
            .map(|case| (case, reason.clone())),
        );
    }
    for ((mode, maximum, state, stop), reason) in cases {
        let identity = StatementIdentity::declared("refresh-user").unwrap();
        let session = service
            .register_session(SessionIdentity::client_statement(
                service.mint_client_query_id(),
                identity.clone(),
            ))
            .unwrap();
        let owner = service
            .begin_queued_governed_query_statement_with_result(
                session.token(),
                &control,
                None,
                None,
                None,
                novarocks_query_results::ResultWindowClass::Local,
                StatementScheduling::for_default_group(),
            )
            .await
            .unwrap();
        let io = MetadataIoAdmission::for_original_source(owner.scope(), Vec::new()).unwrap();
        let gate = novarocks_mv::activity::MvActivityGate::default();
        let activity = gate.begin().unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        assert!(io.poll_progress(owner.scope(), &mut cx).unwrap());
        let (host, mut targets, events) = install(mode, maximum);
        let runtime = targets.pin.control_runtime_id();
        let generation = Arc::downgrade(targets.pin.binding());
        if !state {
            targets.state = None;
        }
        let mut expiry = RefreshExpiry::default();
        expiry.decide(SystemTime::UNIX_EPOCH + Duration::from_millis(15), targets);
        let deadline = Instant::now() + Duration::from_secs(10);
        let context = crate::connector::statement_request_context(
            owner.query_cancellation(),
            novarocks_connector_types::OperationIdentity::Statement(identity.effective.clone()),
        )
        .unwrap();
        let publication = context.open_publication().unwrap();
        publication.authorize().unwrap();
        publication.observe(Some(Disposition::KnownCommitted), false, true);
        let context = context.after_external_effect();
        test_support::retire_current(&host, &CatalogName::parse("ice").unwrap()).unwrap();
        let mut handed_off = false;
        loop {
            assert!(
                Instant::now() < deadline,
                "expiry stalled in {mode:?} {stop:?}"
            );
            if handed_off {
                let _ = io.poll_actual_progress_continuing(&mut cx);
            } else {
                io.poll_continuing(&mut cx).unwrap();
            }
            let stopped = match stop {
                Stop::Before => true,
                Stop::BeforeSend(n) => events.reads.load(SeqCst) == n,
                Stop::AfterSend(n) => events.commits.load(SeqCst) == n,
                Stop::Between | Stop::Never => false,
            };
            if stopped && !handed_off {
                owner.scope().cancel(reason.clone());
                handed_off = stop != Stop::Before;
            }
            let poll = if handed_off {
                expiry.poll_retirement(&mut cx)
            } else {
                expiry.poll_business(
                    &host,
                    Some(owner.decision().query_id()),
                    &context,
                    &io,
                    || {
                        if stop == Stop::Between && events.deletes.load(SeqCst) > 0 {
                            owner.scope().cancel(reason.clone());
                        }
                        owner.query_cancellation().reason().is_none()
                    },
                    &mut cx,
                )
            };
            if let Poll::Ready(result) = poll {
                result.unwrap();
                break;
            }
            assert!(gate.has_active_activity());
            assert!(generation.upgrade().is_some());
            assert!(host.acquire_exact_metadata_maintenance(runtime).is_ok());
        }
        assert!(matches!(expiry.phase, Phase::Done));
        if maximum != 0 {
            assert!(generation.upgrade().is_some());
        }
        let expected = match stop {
            Stop::Never => {
                if maximum == 0 {
                    0
                } else if state {
                    2
                } else {
                    1
                }
            }
            Stop::Before => 0,
            Stop::Between => 1,
            Stop::BeforeSend(n) | Stop::AfterSend(n) => n,
        };
        let plans = events.plans.lock().unwrap();
        assert_eq!(events.policies.load(SeqCst), 1);
        assert_eq!(plans.len(), expected, "{mode:?} {stop:?}");
        if expected > 0 {
            assert_eq!(plans[0].1, ConnectorMvStorageRole::Result);
        }
        if expected == 2 {
            assert_eq!(plans[1].1, ConnectorMvStorageRole::AggregateState);
            assert_ne!(plans[0].0, plans[1].0);
        }
        let reads = if mode == Mode::PlanningRefusal {
            0
        } else {
            expected
        };
        if mode == Mode::DelayedExit {
            assert_eq!(events.exits.load(SeqCst), 2);
        }
        assert_eq!(events.begins.load(SeqCst), reads);
        assert_eq!(events.reads.load(SeqCst), reads);
        let commits = if matches!(mode, Mode::ReadRefusal | Mode::NoOp) {
            0
        } else {
            reads - usize::from(matches!(stop, Stop::BeforeSend(_)))
        };
        assert_eq!(events.commits.load(SeqCst), commits);
        assert_eq!(
            events.deletes.load(SeqCst),
            if mode == Mode::Unknown {
                0
            } else {
                commits - usize::from(matches!(stop, Stop::AfterSend(_)))
            }
        );
        loop {
            if let Poll::Ready(exit) = io.poll_actual_quiescent_continuing(&mut cx) {
                exit.unwrap();
                break;
            }
            assert!(Instant::now() < deadline);
        }
        assert!(io.health_failure().is_none());
        drop(io);
        expiry.release_after_io();
        assert!(generation.upgrade().is_none());
        assert!(host.acquire_exact_metadata_maintenance(runtime).is_err());
        drop(activity);
        assert!(!gate.has_active_activity());
        assert_eq!(
            owner.decision().facts().disposition,
            Some(Effect::KnownCommitted)
        );
        let expected_finish = if stop == Stop::Never {
            Finish::Completed
        } else {
            assert_eq!(owner.cancellation().reason(), Some(reason.clone()));
            Finish::Cancelled(reason)
        };
        drop(publication);
        drop(context);
        assert_eq!(owner.finish(), expected_finish);
        session.release();
        control.assert_idle();
    }
    control.admission.close();
}

#[tokio::test]
async fn poisoned_execution_preserves_the_receipt_but_does_not_start_state() {
    let (control, root) = original_governor();
    let io = MetadataIoAdmission::for_original_source(&root.statement, Vec::new()).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    assert!(io.poll_progress(&root.statement, &mut cx).unwrap());
    let (host, targets, events) = install(Mode::Poisoned, 4);
    let mut expiry = RefreshExpiry::default();
    expiry.decide(SystemTime::UNIX_EPOCH + Duration::from_millis(15), targets);
    let deadline = Instant::now() + Duration::from_secs(10);
    let context = ConnectorRequestContext::try_new(
        deadline,
        StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
    .after_external_effect();
    loop {
        assert!(Instant::now() < deadline);
        io.poll_continuing(&mut cx).unwrap();
        if let Poll::Ready(result) =
            expiry.poll_business(&host, None, &context, &io, || true, &mut cx)
        {
            assert!(
                result
                    .unwrap_err()
                    .cause()
                    .to_string()
                    .contains("execution destructor failed")
            );
            break;
        }
    }
    let Phase::Running { work, .. } = &expiry.phase else {
        panic!("lost poisoned call")
    };
    let call = work.call.as_ref().unwrap();
    assert_eq!(
        call.cleanup_responsibility(),
        ConnectorMetadataCleanupResponsibility::Retained
    );
    assert!(
        call.has_applied_publication()
            || matches!(
                call.retained_outcome(),
                Some(Ok(ExternalMutationOutcome::KnownCommitted { .. }))
            )
    );
    assert_eq!(events.begins.load(SeqCst), 1);
    // No successful retirement assertion is possible after a poisoned Drop.
    root.statement.settle();
    control.admission.close();
}

#[test]
fn diagnostics_keep_ambiguous_counts_empty_and_proven_zeroes_numeric() {
    use crate::connector::metadata_maintenance::CompletedMetadataMaintenance;
    let catalog_name = CatalogName::parse("ice").unwrap();
    let original = test_support::test_control_binding_for(catalog_name, 8);
    let table = target(ConnectorMvStorageRole::Result);
    let request = ConnectorMetadataMaintenancePlanningRequest::try_new(
        ConnectorMutationOperationId::from_bytes([5; 16]),
        LocalConnectorBindingKey {
            catalog_name: table.name.catalog_name.clone(),
            incarnation: original.incarnation(),
        },
        ConnectorMetadataMaintenanceOperation::refresh_snapshot_expiry(
            table.handle,
            table.expected,
            10,
            4,
        )
        .unwrap(),
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(10),
            StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap(),
    )
    .unwrap();
    let plan = ConnectorMetadataMaintenancePlan::try_new(
        &request,
        [3; 32],
        ConnectorMetadataMaintenancePlanSummary::new(1, 2, 3, 4, 5),
        Bytes::from_static(b"plan"),
    )
    .unwrap();
    let conclusion = |effect, cleanup, summary| {
        Conclusion::from_outcome(&Outcome::KnownCommitted(Box::new(
            CompletedMetadataMaintenance {
                receipt: ConnectorMetadataMaintenanceReceipt::try_new(
                    original.descriptor().clone(),
                    original.incarnation(),
                    plan.operation_id(),
                    plan.operation_kind(),
                    plan.request_digest(),
                    plan.plan_digest(),
                    plan.intent_digest(),
                    summary,
                    Bytes::new(),
                )
                .unwrap(),
                effect,
                cleanup,
                finalization: ExternalMutationFinalization::Complete,
            },
        )))
    };
    use ExternalMutationEffect::{Applied, NoOp};
    use ExternalMutationFinalization::{Complete, Failed};
    let no_op = conclusion(NoOp, Complete, Default::default());
    assert_eq!(
        (no_op.name, no_op.planned, no_op.deleted, no_op.failed),
        ("no_op", None, None, None)
    );
    let refs = conclusion(Applied, Complete, Default::default());
    assert_eq!(
        (refs.name, refs.planned, refs.deleted, refs.failed),
        ("committed", Some(0), Some(0), Some(0))
    );
    assert_eq!(number(no_op.planned), "");
    assert_eq!(number(refs.planned), 0);
    let no_report = conclusion(Applied, Failed(failure()), Default::default());
    assert_eq!(
        (
            no_report.name,
            no_report.planned,
            no_report.deleted,
            no_report.failed
        ),
        ("committed_reclamation_incomplete", Some(0), None, None)
    );
    let partial = conclusion(
        Applied,
        Failed(failure()),
        ConnectorMetadataMaintenanceReceiptSummary {
            affected_versions: 3,
            cleanup_succeeded: 2,
            cleanup_failed: 5,
            ..Default::default()
        },
    );
    assert_eq!(
        (partial.planned, partial.deleted, partial.failed),
        (Some(3), Some(2), Some(5))
    );
    let rejected = Conclusion::from_outcome(&Outcome::KnownUncommitted {
        failure: Rejection::Connector(failure()),
        cleanup: Complete,
    });
    assert_eq!((rejected.name, rejected.planned), ("rejected", None));
    let unknown = Conclusion::from_outcome(&Outcome::CommitUnknown { failure: failure() });
    assert_eq!(
        (unknown.name, unknown.planned, unknown.failed),
        ("unknown", None, None)
    );
    assert_eq!(unknown.error_kind, "Unavailable");
}

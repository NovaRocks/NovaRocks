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

use super::*;
#[cfg(test)]
use bytes::Bytes;
use novarocks_connector_api::connector::StatisticsArtifactIdentity;
use novarocks_connector_api::connector::{ExternalMutationEffect, StatisticsSessionFuture};
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogName, ConnectorError, ConnectorName, LocalConnectorBindingEpoch,
};
#[cfg(test)]
use novarocks_failure_types::FailureProjection;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn uncommitted_statistics_keeps_original_publication_and_cleanup_causes() {
    use novarocks_connector_api::connector::{
        ConnectorMutationFailure, ConnectorMutationFailureKind,
    };
    use novarocks_failure_types::FailureProjection;
    let cause = ConnectorMutationFailure::from_connector(ConnectorError::compile_interruption(
        novarocks_scalar_types::CompileControlError::ResourceExhausted,
    ));
    let cleanup = ConnectorMutationFailure::new(
        ConnectorMutationFailureKind::Unavailable,
        "private Puffin cleanup location",
    );
    let outcome = CoordinatorStatisticsAttemptExecutor::publication_outcome(
        ExternalMutationOutcome::KnownUncommitted {
            failure: cause.clone(),
            cleanup: ExternalMutationFinalization::Failed(cleanup.clone()),
        },
    );
    let StatisticsPublicationOutcome::KnownUncommitted {
        failure,
        cleanup_failure,
    } = outcome
    else {
        panic!("exact uncommitted fact")
    };
    assert_eq!(
        failure.compile_control(),
        Some(novarocks_scalar_types::CompileControlProvenance::ResourceExhausted)
    );
    assert_eq!(failure.fact(), cause.failure_fact());
    assert_eq!(failure.local_diagnostic(), cause.to_string());
    let cleanup_failure = cleanup_failure.unwrap();
    assert_eq!(cleanup_failure.fact(), cleanup.failure_fact());
    assert_eq!(cleanup_failure.local_diagnostic(), cleanup.to_string());
    assert!(!cleanup_failure.to_string().contains("private Puffin"));
}

#[test]
fn unknown_statistics_preserves_original_cause_and_never_claims_finalization() {
    use novarocks_connector_api::connector::{
        ConnectorMutationFailure, ConnectorMutationFailureKind, ExternalMutationEvidence,
    };
    use novarocks_failure_types::FailureProjection;
    let cause = ConnectorMutationFailure::new(
        ConnectorMutationFailureKind::Unavailable,
        "private catalog response",
    );
    let outcome = CoordinatorStatisticsAttemptExecutor::publication_outcome(
        ExternalMutationOutcome::CommitUnknown {
            failure: cause.clone(),
            evidence: ExternalMutationEvidence::try_new(
                1,
                CatalogConnectorBinding {
                    connector_name: ConnectorName::parse("iceberg").unwrap(),
                    catalog_name: CatalogName::parse("ice.main").unwrap(),
                },
                LocalConnectorBindingEpoch::from_bytes([7; 16]),
                novarocks_connector_types::testkit::connector_mutation_operation_id(),
                "statistics-publish",
                Bytes::from_static(b"original evidence"),
            )
            .unwrap(),
        },
    );
    let StatisticsPublicationOutcome::CommitUnknown { failure } = outcome else {
        panic!("exact unknown fact")
    };
    assert_eq!(failure.fact(), cause.failure_fact());
    assert_eq!(failure.local_diagnostic(), cause.to_string());
    assert!(!failure.to_string().contains("private catalog"));
}

struct PublicationPhaseGates {
    prepare_calls: Arc<AtomicUsize>,
    prepare: Option<tokio::sync::oneshot::Receiver<()>>,
    finish: Option<tokio::sync::oneshot::Receiver<()>>,
}
struct PublicationCloseGate {
    release: Arc<tokio::sync::Notify>,
    result: Result<(), ConnectorError>,
}

struct EmptyCollectionSession {
    descriptor: CatalogConnectorBinding,
    finish_calls: Arc<AtomicUsize>,
    close_calls: Arc<AtomicUsize>,
    settled: bool,
    prepared: bool,
    published: bool,
    stop_on_prepare: Option<novarocks_resource_api::stop::StopSource>,
    close_gate: Option<PublicationCloseGate>,
    phase_gates: Option<PublicationPhaseGates>,
}
impl AsyncStatisticsCollectionSession for EmptyCollectionSession {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }
    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        LocalConnectorBindingEpoch::from_bytes([7; 16])
    }
    fn operation_id(&self) -> ConnectorMutationOperationId {
        ConnectorMutationOperationId::from_bytes([8; 16])
    }
    fn expectations(&self) -> &[StatisticsArtifactIdentity] {
        &[]
    }
    fn prepare_publication_async<'a>(
        &'a mut self,
        artifacts: &'a mut Option<Vec<StatisticsArtifactDraft>>,
    ) -> StatisticsSessionFuture<'a, ()> {
        Box::pin(async move {
            if let Some(gates) = self.phase_gates.as_mut() {
                gates.prepare_calls.fetch_add(1, Ordering::SeqCst);
                if let Some(gate) = gates.prepare.take() {
                    gate.await.unwrap();
                }
            }
            assert!(artifacts.as_ref().unwrap().is_empty());
            assert!(!self.prepared);
            drop(artifacts.take());
            self.prepared = true;
            if let Some(stop) = &self.stop_on_prepare {
                stop.request_stop();
            }
            Ok(())
        })
    }
    fn finish_publication_async(
        &mut self,
    ) -> StatisticsSessionFuture<'_, StatisticsPublicationReady> {
        Box::pin(async move {
            assert!(self.prepared && !self.published);
            self.finish_calls.fetch_add(1, Ordering::SeqCst);
            if let Some(gates) = self.phase_gates.as_mut()
                && let Some(gate) = gates.finish.take()
            {
                gate.await.unwrap();
            }
            self.published = true;
            Ok(if self.settled {
                StatisticsPublicationReady::Settled(ExternalMutationOutcome::KnownCommitted {
                    effect: ExternalMutationEffect::NoOp,
                    receipt: (),
                    finalization: ExternalMutationFinalization::Complete,
                    cleanup: ExternalMutationFinalization::Complete,
                })
            } else {
                StatisticsPublicationReady::Committed {
                    effect: ExternalMutationEffect::NoOp,
                    finalization: ExternalMutationFinalization::Complete,
                }
            })
        })
    }
    fn close_publication_async<'a>(
        &'a mut self,
        _context: &'a ConnectorRequestContext,
    ) -> StatisticsSessionFuture<'a, StatisticsPublicationClose> {
        Box::pin(async move {
            assert_eq!(self.close_calls.fetch_add(1, Ordering::SeqCst), 0);
            if let Some(gate) = self.close_gate.take() {
                gate.release.notified().await;
                gate.result?;
            }
            let outcome = if self.published {
                ExternalMutationOutcome::KnownCommitted {
                    effect: ExternalMutationEffect::NoOp,
                    receipt: (),
                    finalization: ExternalMutationFinalization::Complete,
                    cleanup: ExternalMutationFinalization::Complete,
                }
            } else {
                ExternalMutationOutcome::KnownUncommitted {
                    failure: novarocks_connector_api::connector::ConnectorMutationFailure::new(
                        novarocks_connector_api::connector::ConnectorMutationFailureKind::Conflict,
                        "collection cancelled",
                    ),
                    cleanup: ExternalMutationFinalization::Complete,
                }
            };
            Ok(StatisticsPublicationClose::Observed {
                outcome,
                owned_objects_disposed: true,
            })
        })
    }
}
#[cfg(test)]
fn empty_session(
    settled: bool,
    close_gate: Option<PublicationCloseGate>,
) -> (
    Arc<tokio::sync::Mutex<SessionSlot>>,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
) {
    empty_session_with_phases(settled, close_gate, None)
}
fn empty_session_with_phases(
    settled: bool,
    close_gate: Option<PublicationCloseGate>,
    phase_gates: Option<PublicationPhaseGates>,
) -> (
    Arc<tokio::sync::Mutex<SessionSlot>>,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
) {
    let finishes = Arc::new(AtomicUsize::new(0));
    let closes = Arc::new(AtomicUsize::new(0));
    let original = SessionSlot {
        session: Some(Box::new(EmptyCollectionSession {
            descriptor: CatalogConnectorBinding {
                connector_name: ConnectorName::parse("iceberg").unwrap(),
                catalog_name: CatalogName::parse("ice.main").unwrap(),
            },
            finish_calls: finishes.clone(),
            close_calls: closes.clone(),
            settled,
            prepared: false,
            published: false,
            stop_on_prepare: None,
            close_gate,
            phase_gates,
        })),
        artifacts: Some(Vec::new()),
        ..SessionSlot::default()
    };
    (
        Arc::new(tokio::sync::Mutex::new(original)),
        finishes,
        closes,
    )
}
/// Connector component futures only. The caller supplies the read-only
/// observation of its actual original Source, never a fabricated failure.
pub struct StatisticsLateSupervisionProbes(Vec<LateSupervisionProbe>);
struct LateSupervisionProbe {
    slot: Arc<tokio::sync::Mutex<SessionSlot>>,
    lock: Option<tokio::sync::OwnedMutexGuard<SessionSlot>>,
    release: Option<tokio::sync::oneshot::Sender<()>>,
    future: std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<(), CoreStatisticsAttemptError>> + Send>,
    >,
    prepares: Arc<AtomicUsize>,
    finishes: Arc<AtomicUsize>,
    closes: Arc<AtomicUsize>,
}
impl StatisticsLateSupervisionProbes {
    pub async fn arm(original: novarocks_query::api::LogicalOwnerFailureObservation) -> Self {
        use futures::FutureExt;
        assert_eq!(original.failure().unwrap(), None);
        let mut probes = Vec::new();
        for phase in 0..3 {
            let prepares = Arc::new(AtomicUsize::new(0));
            let (sender, receiver) = tokio::sync::oneshot::channel();
            let (prepare, finish, release) = match phase {
                1 => (Some(receiver), None, Some(sender)),
                2 => (None, Some(receiver), Some(sender)),
                _ => {
                    drop((sender, receiver));
                    (None, None, None)
                }
            };
            let (slot, finishes, closes) = empty_session_with_phases(
                false,
                None,
                Some(PublicationPhaseGates {
                    prepare_calls: prepares.clone(),
                    prepare,
                    finish,
                }),
            );
            let lock = if phase == 0 {
                Some(slot.clone().lock_owned().await)
            } else {
                None
            };
            let mut future: std::pin::Pin<
                Box<
                    dyn std::future::Future<Output = Result<(), CoreStatisticsAttemptError>> + Send,
                >,
            > = Box::pin(publish_session(
                slot.clone(),
                novarocks_catalog::test_support::test_request_context(),
                Some(original.clone()),
            ));
            assert!(
                future.as_mut().now_or_never().is_none(),
                "original publication phase must be held"
            );
            assert_eq!(prepares.load(Ordering::SeqCst), usize::from(phase != 0));
            assert_eq!(finishes.load(Ordering::SeqCst), usize::from(phase == 2));
            probes.push(LateSupervisionProbe {
                slot,
                lock,
                release,
                future,
                prepares,
                finishes,
                closes,
            });
        }
        Self(probes)
    }
    pub async fn release_and_check(self, original: &novarocks_query::api::QueryExecutionError) {
        assert!(original.execution_failure().is_some());
        for (phase, mut probe) in self.0.into_iter().enumerate() {
            drop(probe.lock.take());
            if let Some(release) = probe.release.take() {
                release.send(()).unwrap();
            }
            let result = probe.future.as_mut().await;
            if phase == 2 {
                result.unwrap();
            } else {
                assert_eq!(
                    result.unwrap_err().failure().error.execution_failure(),
                    original.execution_failure()
                );
            }
            assert_eq!(
                probe.prepares.load(Ordering::SeqCst),
                usize::from(phase != 0)
            );
            assert_eq!(
                probe.finishes.load(Ordering::SeqCst),
                usize::from(phase == 2)
            );
            {
                let slot = probe.slot.lock().await;
                assert_eq!(slot.publication.is_some(), phase == 2);
                assert!(
                    slot.connector_failure.is_none(),
                    "original supervision failure is not a Connector refusal"
                );
            }
            let cpu = Arc::new(CloseOnlyCpu::default());
            close_session(
                probe.slot.clone(),
                Arc::new(tokio::sync::Mutex::new(PlanSlot::default())),
                novarocks_catalog::test_support::test_request_context(),
                cpu.clone(),
            )
            .await
            .unwrap();
            assert_eq!(probe.closes.load(Ordering::SeqCst), 1);
            assert_eq!(cpu.completions.load(Ordering::SeqCst), 1);
            let slot = probe.slot.lock().await;
            let Some(StatisticsPublicationClose::Observed {
                outcome,
                owned_objects_disposed: true,
            }) = &slot.close
            else {
                panic!("same original Connector close must actually settle");
            };
            assert_eq!(
                matches!(outcome, ExternalMutationOutcome::KnownCommitted { .. }),
                phase == 2
            );
        }
    }
}

#[tokio::test]
async fn empty_collection_is_retained_until_needed_publication_without_a_query_request() {
    let (slot, finishes, closes) = empty_session(false, None);
    assert!(slot.lock().await.program.is_none());
    assert_eq!(finishes.load(Ordering::SeqCst), 0);
    publish_session(
        slot.clone(),
        novarocks_catalog::test_support::test_request_context(),
        None,
    )
    .await
    .unwrap();
    let original = slot.lock().await;
    assert!(
        original.session.is_some(),
        "NeededReady retains the original session for actual close"
    );
    assert!(matches!(
        original.publication,
        Some(StatisticsPublicationReady::Committed { .. })
    ));
    assert_eq!(finishes.load(Ordering::SeqCst), 1);
    assert_eq!(
        closes.load(Ordering::SeqCst),
        0,
        "publication does not manufacture GC exit"
    );
}
#[tokio::test]
async fn both_no_op_publication_shapes_keep_original_session_until_close() {
    for settled in [false, true] {
        let (slot, finishes, closes) = empty_session(settled, None);
        publish_session(
            slot.clone(),
            novarocks_catalog::test_support::test_request_context(),
            None,
        )
        .await
        .unwrap();
        let original = slot.lock().await;
        let outcome = CoordinatorStatisticsAttemptExecutor::publication_ready_outcome(
            original.publication.as_ref().unwrap(),
        );
        assert_eq!(outcome.fact(), StatisticsPublicationFact::NoOp);
        assert!(original.session.is_some());
        assert_eq!(finishes.load(Ordering::SeqCst), 1);
        assert_eq!(closes.load(Ordering::SeqCst), 0);
    }
}
#[derive(Default)]
struct CloseOnlyCpu {
    pending_once: bool,
    polls: AtomicUsize,
    completions: AtomicUsize,
}

impl StatisticsCpuPort for CloseOnlyCpu {
    fn submit_in(
        &self,
        _: &mut Option<novarocks_connector_api::connector::StatisticsCpuInput>,
    ) -> Result<(), ConnectorError> {
        panic!("close does not dispatch new CPU work")
    }
    fn poll_finished(&self, _: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        panic!("close does not wait for computation readiness")
    }
    fn poll_closed(&self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        let poll = self.polls.fetch_add(1, Ordering::SeqCst);
        if self.pending_once && poll == 0 {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        self.completions.fetch_add(1, Ordering::SeqCst);
        Poll::Ready(Ok(()))
    }
    fn local_failure(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
        None
    }
    fn metadata_bytes(&self) -> Result<std::num::NonZeroU64, ConnectorError> {
        Ok(std::num::NonZeroU64::new(1).unwrap())
    }
}

#[cfg(test)]
async fn publish_and_close(
    connector_result: Result<(), ConnectorError>,
) -> Arc<tokio::sync::Mutex<SessionSlot>> {
    use futures::FutureExt;

    let wait_for_cpu = connector_result.is_err();
    let cpu = Arc::new(CloseOnlyCpu {
        pending_once: wait_for_cpu,
        ..Default::default()
    });
    let release = Arc::new(tokio::sync::Notify::new());
    let gate = PublicationCloseGate {
        release: release.clone(),
        result: connector_result,
    };
    let (slot, finishes, closes) = empty_session(false, Some(gate));
    let context = novarocks_catalog::test_support::test_request_context();
    publish_session(slot.clone(), context.clone(), None)
        .await
        .unwrap();
    let published = slot.lock().await.publication.clone().unwrap();
    assert!(matches!(
        published,
        StatisticsPublicationReady::Committed {
            effect: ExternalMutationEffect::NoOp,
            finalization: ExternalMutationFinalization::Complete,
            ..
        }
    ));
    assert_eq!(finishes.load(Ordering::SeqCst), 1);

    let mut closing = Box::pin(close_session(
        slot.clone(),
        Arc::new(tokio::sync::Mutex::new(PlanSlot::default())),
        context,
        cpu.clone(),
    ));
    // The connector still holds the session lock. Observe only the counters here.
    assert!(
        closing.as_mut().now_or_never().is_none(),
        "NeededReady cannot invent actual close"
    );
    assert_eq!(closes.load(Ordering::SeqCst), 1);
    assert_eq!(cpu.polls.load(Ordering::SeqCst), 0);
    release.notify_one();
    if wait_for_cpu {
        assert!(closing.as_mut().now_or_never().is_none());
        assert_eq!(cpu.polls.load(Ordering::SeqCst), 1);
        assert_eq!(cpu.completions.load(Ordering::SeqCst), 0);
    }
    closing.await.unwrap();
    assert_eq!(finishes.load(Ordering::SeqCst), 1);
    assert_eq!(closes.load(Ordering::SeqCst), 1);
    assert_eq!(
        cpu.polls.load(Ordering::SeqCst),
        1 + usize::from(wait_for_cpu)
    );
    assert_eq!(cpu.completions.load(Ordering::SeqCst), 1);
    assert_eq!(slot.lock().await.publication.as_ref(), Some(&published));
    slot
}

#[tokio::test]
async fn publication_readiness_waits_for_real_connector_close_and_cpu_exit() {
    let slot = publish_and_close(Ok(())).await;
    let original = slot.lock().await;
    assert!(original.close_failure.is_none());
    assert!(matches!(
        original.close,
        Some(StatisticsPublicationClose::Observed {
            owned_objects_disposed: true,
            ..
        })
    ));
}

#[tokio::test]
async fn publication_survives_connector_close_failure_and_cpu_exit() {
    let error = ConnectorError::new(
        novarocks_connector_types::ConnectorErrorKind::Unavailable,
        "statistics provider close failed after publication",
    );
    let slot = publish_and_close(Err(error.clone())).await;
    let original = slot.lock().await;
    // The outer close still needs this session until disposal is observed.
    assert!(original.session.is_some());
    assert!(original.close.is_none());
    assert_eq!(original.close_failure.as_ref(), Some(&error));
}

#[test]
fn preparation_cpu_and_domain_failures_keep_the_original_selected_input() {
    use novarocks_query::execution_error::{ExecutionFailureInput, ExecutionFailureSite};
    use novarocks_query::preparation::contract::{
        DistributedQueryError, DistributedQueryErrorKind,
    };
    let input = ExecutionFailureInput::new(
        StatementError::Capacity("original statistics capacity").failure_fact(),
        novarocks_execution_types::SafeDetail::truncating("original selected statistics failure"),
        ExecutionFailureSite::Backend {
            process: novarocks_cluster_types::testkit::worker_process_id(),
        },
    );
    for original in [
        StatisticsPreparationFailure::Cpu(Box::new(input.clone())),
        StatisticsPreparationFailure::Domain(DistributedQueryError::from_execution(input.clone())),
    ] {
        let projected = preparation_failure(&original).failure().error;
        assert_eq!(projected.execution_failure(), Some(&input));
    }
    let cause = novarocks_scalar_types::CompileControlError::Source(
        novarocks_failure_types::SharedFailureCause::new(StatementError::Cancelled(
            novarocks_query_admission::CancellationReason::Requested,
        )),
    );
    let original = DistributedQueryError::from_encode(
        novarocks_plan_codec::PhysicalEncodeError::Control(cause.clone()),
    );
    let expected = original.clone().into_execution_failure_input();
    let projected = preparation_failure(&StatisticsPreparationFailure::Domain(original))
        .failure()
        .error;
    assert_eq!(projected.execution_failure(), Some(&expected));
    assert_eq!(projected.compile_control_error(), Some(cause));
    let selected = DistributedQueryError::new(
        DistributedQueryErrorKind::ContractViolation,
        "opaque owner detail",
    );
    assert_eq!(
        preparation_failure(&StatisticsPreparationFailure::Domain(selected.clone()))
            .failure()
            .error
            .execution_failure(),
        Some(&selected.into_execution_failure_input())
    );
}
#[test]
fn workload_stops_keep_the_original_cause_and_descriptor() {
    use novarocks_failure_types::FailureProjection;
    for work in [
        StatementError::Cancelled(novarocks_query_admission::CancellationReason::Requested),
        StatementError::Cancelled(novarocks_query_admission::CancellationReason::DeadlineExceeded),
        StatementError::Capacity("test resource"),
    ] {
        let failure = CoordinatorStatisticsAttemptExecutor::scope_error(work.clone());
        let original = failure.failure();
        let control = original.error.compile_control_error().unwrap();
        let novarocks_scalar_types::CompileControlError::Source(cause) = &control else {
            panic!("original scope source")
        };
        assert_eq!(cause.downcast_ref::<StatementError>(), Some(&work));
        let error = StatisticsApplicationError::from_statistics_attempt(
            novarocks_connector_types::testkit::lake_publication_id(),
            &super::super::application::StatisticsTableTarget {
                catalog: "ice".into(),
                namespace: "db".into(),
                table: "t".into(),
            },
            &Err(failure),
        )
        .unwrap()
        .to_query_service_error();
        assert_eq!(
            error.execution_failure().unwrap().fact(),
            work.failure_fact()
        );
        assert_eq!(error.compile_control_error(), Some(control));
    }
}
#[tokio::test]
async fn cancellation_before_finish_never_dispatches_publication() {
    for during_prepare in [false, true] {
        let finishes = Arc::new(AtomicUsize::new(0));
        let stop = novarocks_resource_api::stop::StopSource::new();
        let context =
            novarocks_catalog::test_support::connector_request_context(stop.view()).unwrap();
        let slot = Arc::new(tokio::sync::Mutex::new(SessionSlot {
            session: Some(Box::new(EmptyCollectionSession {
                descriptor: CatalogConnectorBinding {
                    connector_name: ConnectorName::parse("iceberg").unwrap(),
                    catalog_name: CatalogName::parse("ice").unwrap(),
                },
                finish_calls: finishes.clone(),
                close_calls: Arc::new(AtomicUsize::new(0)),
                settled: false,
                prepared: false,
                published: false,
                stop_on_prepare: during_prepare.then(|| stop.clone()),
                close_gate: None,
                phase_gates: None,
            })),
            artifacts: Some(Vec::new()),
            ..Default::default()
        }));
        if !during_prepare {
            stop.request_stop();
        }
        assert!(publish_session(slot.clone(), context, None).await.is_err());
        assert_eq!(finishes.load(Ordering::SeqCst), 0);
        let original = slot.lock().await;
        assert!(original.publication.is_none());
        let cause = original.connector_failure.as_ref().unwrap();
        assert_eq!(
            StatisticsApplicationError::from_connector_error(cause.clone())
                .to_query_service_error()
                .execution_failure()
                .unwrap()
                .fact(),
            cause.failure_fact()
        );
    }
}
#[test]
fn explicit_statistics_columns_keep_missing_duplicate_and_ambiguous_rejections() {
    use arrow::datatypes::{DataType, Field};
    let request = |names: Vec<&str>| StatisticsAttemptRequest {
        operation_id: novarocks_connector_types::LakePublicationId::try_from_uuid(
            uuid::Uuid::now_v7(),
        )
        .unwrap(),
        connector_catalog_name: "ice".into(),
        namespace: "db".into(),
        table: "t".into(),
        object_id: vec![1],
        columns: StatisticsColumnIntent::Explicit(names.into_iter().map(str::to_string).collect()),
    };
    let field = |name: &str| Arc::new(Field::new(name, DataType::Int64, true));
    let fields = [field("a"), field("b"), field("B")];
    for (names, reason) in [
        (vec![], "must not be empty"),
        (vec!["missing", "b"], "'missing' does not exist"),
        (vec!["a", "A", "missing"], "'A' is duplicated"),
        (vec!["b", "missing"], "'b' matches multiple"),
    ] {
        let error = resolve_columns(&request(names), &fields).unwrap_err();
        assert!(error.to_string().contains(reason), "{error}");
        assert_eq!(
            error
                .to_query_service_error()
                .user_error()
                .unwrap()
                .code()
                .as_str(),
            "sql.analyze.invalid_analyze_property"
        );
    }

    // An unrelated ambiguity cannot preempt the requested columns.
    let mut captured = fields.to_vec();
    let names = (0..1_025).map(|n| format!("C{n}")).collect::<Vec<_>>();
    captured.extend(names.iter().map(|name| field(&name.to_ascii_lowercase())));
    let requested = request(names.iter().rev().map(String::as_str).collect());
    let resolved = resolve_columns(&requested, &captured).unwrap();
    assert_eq!(resolved.len(), names.len());
    for (actual, expected) in resolved.iter().zip(captured[fields.len()..].iter().rev()) {
        assert!(Arc::ptr_eq(actual, expected));
    }
}

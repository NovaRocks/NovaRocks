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

//! Observe opens and retained children that external results cannot distinguish.
use super::*;
use crate::query_execution::connector_domain::TaskSplitAssignments;
use crate::query_execution::split_assignment::{
    AcceptedPlanNode, AssignmentTarget, SplitAssignmentSchedulerError, SplitAssignmentStop,
    TaskUpdateOutcome, TaskUpdateTicket, TaskUpdateTransport, TaskUpdateTransportError,
};
use crate::query_execution::split_assignment_round::{
    RoundSplitAssignmentPlan,
    executor::{OriginalSplitPublisher, SplitAssignmentExecutor, SplitAssignmentProfileRead},
};
use crate::rpc::data_runtime::CoordinatorDataRuntime;
use crate::runtime_filter::{
    feedback::{RuntimeFilterFeedbackAdmission, TaskRuntimeFilterFeedback},
    install_encoder::{
        CoordinatorRuntimeFilterFeedbackChannel, CoordinatorRuntimeFilterFeedbackDeclaration,
        CoordinatorRuntimeFilterFeedbackPublisherOwner,
        CoordinatorRuntimeFilterFeedbackPublisherSlot,
        CoordinatorRuntimeFilterFeedbackWaitEligibility,
    },
};
use crate::task_execution::error::TaskExecutionError;
use novarocks_cluster_types::UniqueId;
use novarocks_execution::runtime_filter::{
    contribution::{MembershipValues, ValueDomainDelta},
    feedback_domain::RuntimeFilterFeedbackDomain,
};
use novarocks_execution_types::task_execution::identity::TaskIdentity;
use novarocks_execution_types::{StageId, TaskId};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;

const CHANNEL: u32 = 9;
const DIGEST: [u8; 32] = [29; 32];
const DOMAIN_BYTES: usize = 1024;
const RECIPIENTS: usize = 3;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum End {
    Present,
    Empty,
    CancelBeforePresence,
    CancelDuringFirstOpen,
}

impl End {
    fn cancels(self) -> bool {
        matches!(
            self,
            Self::CancelBeforePresence | Self::CancelDuringFirstOpen
        )
    }
}

#[derive(Default)]
struct Acks {
    begins: Mutex<Vec<(AssignmentTarget, i32)>>,
    accepted: AtomicUsize,
    final_ticket: usize,
    hold_last: AtomicBool,
    last_polled: tokio::sync::Notify,
}
impl TaskUpdateTransport for Acks {
    fn progress(
        &self,
        _: &crate::query_execution::split_assignment::AssignmentTarget,
        node: i32,
    ) -> Option<crate::query_execution::split_assignment::TargetProgress> {
        crate::query_execution::split_assignment::installed_test_progress(node)
    }
    fn begin(
        &self,
        _: QueryExecutionId,
        target: &AssignmentTarget,
        request: &TaskSplitAssignments,
    ) -> Result<TaskUpdateTicket, TaskUpdateTransportError> {
        assert_eq!(request.task_key(), target.task_key);
        let [assignment] = request.assignments() else {
            panic!("one exact scan per final update");
        };
        assert!(assignment.splits().is_empty());
        assert!(assignment.no_more_splits());
        let node = assignment.plan_node_id();
        let mut begins = self.begins.lock().unwrap();
        assert!(
            begins
                .iter()
                .all(|(original, scan)| original.task_key != target.task_key || *scan != node)
        );
        begins.push((target.clone(), node));
        Ok(TaskUpdateTicket((begins.len() - 1) as u64))
    }

    fn poll(
        &self,
        ticket: TaskUpdateTicket,
        _: &SplitAssignmentStop,
    ) -> Option<Result<TaskUpdateOutcome, TaskUpdateTransportError>> {
        if ticket.0 as usize == self.final_ticket && self.hold_last.load(Ordering::SeqCst) {
            self.last_polled.notify_one();
            return None;
        }
        assert_eq!(
            self.accepted.fetch_add(1, Ordering::SeqCst),
            ticket.0 as usize
        );
        Some(Ok(TaskUpdateOutcome::Accepted(vec![AcceptedPlanNode {
            plan_node_id: self.begins.lock().unwrap()[ticket.0 as usize].1,
            accepted_through_sequence: 0,
            no_more_splits: true,
            queued_splits: 0,
        }])))
    }
}

struct Publisher;
impl OriginalSplitPublisher for Publisher {
    fn publish_original_profile(
        &self,
        _: SplitAssignmentProfileRead,
    ) -> Result<(), TaskExecutionError> {
        Ok(())
    }
    fn publish_original_failure(
        &self,
        failure: SplitAssignmentSchedulerError,
    ) -> Result<(), TaskExecutionError> {
        panic!("unexpected original split failure: {failure:?}");
    }
}

fn presence(execution: QueryExecutionId, present: bool) -> TaskRuntimeFilterFeedback {
    use novarocks_proto::filter::{RuntimeFilterEnvelope, RuntimeFilterEnvelopeKind};

    let encoded = RuntimeFilterFeedbackDomain::Exact(ValueDomainDelta::new(
        MembershipValues::boolean(present.then_some(true)),
        false,
    ))
    .encode(DOMAIN_BYTES)
    .unwrap();
    TaskRuntimeFilterFeedback::parse(&RuntimeFilterEnvelope {
        kind: RuntimeFilterEnvelopeKind::DegradedLogical as i32,
        query_id: Some(novarocks_proto::common::UniqueId {
            hi: execution.query_id().high(),
            lo: execution.query_id().low(),
        }),
        channel_id: CHANNEL,
        deployment_epoch: execution.attempt_id().get(),
        route_identity: None,
        schema_digest: DIGEST.to_vec(),
        payload: encoded,
        producer_open: None,
    })
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exact_empty_scope_never_prepares_or_opens_the_original_connector() {
    verify_opening(End::Empty, &[7]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scope_presence_opens_each_connector_once_and_seals_every_target() {
    verify_opening(End::Present, &[7]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scope_cancellation_before_presence_retires_the_unopened_original_owner() {
    verify_opening(End::CancelBeforePresence, &[7]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_empty_report_skips_both_scans_and_seals_every_target() {
    verify_opening(End::Empty, &[7, 13]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_present_report_opens_both_exact_original_scans() {
    verify_opening(End::Present, &[7, 13]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_joins_the_started_scan_without_opening_the_second_scan() {
    verify_opening(End::CancelDuringFirstOpen, &[7, 13]).await;
}

async fn verify_opening(end: End, nodes: &[i32]) {
    let (mut control, capacity) = original_source::fixture_before_ready();
    let mut creator = crate::query_execution::internal_result_cpu::InternalResultCpuOwner::try_new(
        novarocks_query::cpu::CoordinatorCpuExecutorConfig::new(
            NonZeroUsize::new(1).unwrap(),
            NonZeroUsize::new(1).unwrap(),
        ),
        &mut control,
    )
    .unwrap();
    control.mark_ready().unwrap();
    let root = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let scope = root.owner.scope();
    let io = MetadataIoAdmission::for_original_source(&root.owner, Vec::new()).unwrap();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let mut admitted = false;
    for _ in 0..256 {
        if io.poll_progress(&root.owner, &mut cx).unwrap() {
            admitted = true;
            break;
        }
    }
    assert!(admitted, "install the original positive metadata I/O root");
    let window = io.root_capacity().unwrap().try_window_alias().unwrap();
    let mut data_runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let supervisor = data_runtime.connector_blocking_io().clone();
    supervisor
        .install_connector_creator_cpu(creator.runtime())
        .unwrap();

    let execution = execution_id(1);
    let process = novarocks_cluster_types::testkit::worker_process_id();
    let stage = StageId::new(1).unwrap();
    let producer = TaskIdentity::new(execution, stage, TaskId::new(1).unwrap(), process);
    let wrong_task = TaskIdentity::new(execution, stage, TaskId::new(2).unwrap(), process);
    let producer_key = UniqueId::new(8, 9);
    let feedback =
        Arc::new(RuntimeFilterFeedbackState::new(execution, Default::default()).unwrap());
    let cancellation = scope.cancellation().unwrap();
    let connector = connector_context().with_io_admission(io.clone());
    let lifecycle =
        AttemptInitializationLifecycle::governed(connector.deadline(), cancellation.clone());
    let mut probes = BTreeMap::new();
    let mut recipes = Vec::new();
    let mut held_child = None;
    let mut rescue = None;
    for &node in nodes {
        let scan = ScanNodeKey::new(1, node);
        let hold = end == End::CancelDuringFirstOpen && node == nodes[0];
        let (release_child, child) = tokio::sync::oneshot::channel();
        let probe = Arc::new(Probe {
            frozen_table: Arc::new(()),
            access_calls: AtomicUsize::new(0),
            open_calls: AtomicUsize::new(0),
            next_calls: AtomicUsize::new(0),
            entered: AtomicBool::new(false),
            cpu_calls: AtomicUsize::new(0),
            child_drops: AtomicUsize::new(0),
            raw_received: AtomicBool::new(false),
            close_calls: AtomicUsize::new(0),
            source_drops: AtomicUsize::new(0),
            drop_entered: tokio::sync::Notify::new(),
            released: Mutex::new(!hold),
            changed: Condvar::new(),
            child: Mutex::new(Some(child)),
            actual_context: Mutex::new(None),
            close_error: None,
        });
        if hold {
            held_child = Some(release_child);
            rescue = Some(Rescue(probe.clone()));
        } else {
            release_child.send(()).unwrap();
        }
        let source = prepared_recipe(&probe, node);
        let binding = feedback.bind_required_scope(CHANNEL, scan).unwrap();
        probes.insert(scan, probe);
        recipes.push(AttemptSourceRecipe {
            identity: AttemptSourceIdentity {
                execution_id: execution,
                fragment_id: 1,
                plan_node_id: node,
                generation: source.generation().clone(),
            },
            recipe: ProductionSourceRecipe {
                admission: ConnectorBlockingIoResponsibility::request(&scope, &window).unwrap(),
                source,
                deferred_scope: Some(binding),
                #[cfg(novarocks_dev_controls)]
                split_open: None,
                session: read::ConnectorSession::try_new(
                    "q",
                    "u",
                    "UTC",
                    "en_US",
                    SystemTime::UNIX_EPOCH,
                )
                .unwrap(),
                connector_context: connector.clone(),
                metadata_preparation: Some(Arc::downgrade(&io)),
                cancellation: cancellation.clone(),
                runtime: tokio::runtime::Handle::current(),
                blocking_io: supervisor.clone(),
            },
        });
    }
    let mut initializing = InitializationProgress::new(
        supervisor.clone(),
        lifecycle,
        State {
            execution,
            recipes: recipes.into_iter(),
            sources: OpenRoundSplitSources::with_capacity(nodes.len(), supervisor.clone()),
            feedback: feedback.clone(),
        },
    );
    tokio::time::timeout(Duration::from_secs(5), initializing.initialize())
        .await
        .unwrap()
        .unwrap();
    assert!(initializing.ready.is_some());
    let (ordinary, deferred) = initializing.state.sources.take_sources();
    assert!(ordinary.is_empty());
    assert_eq!(deferred.len(), probes.len());
    let child_ids: Vec<_> = deferred
        .iter()
        .map(|(scan, source)| {
            assert_eq!(source.scan(), *scan);
            assert!(source.original.capabilities.is_some());
            assert!(source.original.preparation.is_none());
            let probe = &probes[scan];
            assert_eq!(probe.access_calls.load(Ordering::SeqCst), 1);
            assert_no_connector_work(probe);
            source
                .original
                .responsibility
                .as_ref()
                .unwrap()
                .scope()
                .unwrap()
                .id()
        })
        .collect();

    feedback
        .configure(
            CoordinatorRuntimeFilterFeedbackDeclaration::new([
                CoordinatorRuntimeFilterFeedbackChannel {
                    channel_id: CHANNEL,
                    contract_digest: DIGEST,
                    max_encoded_domain_bytes: DOMAIN_BYTES as u64,
                    publishers: vec![CoordinatorRuntimeFilterFeedbackPublisherSlot {
                        participant_id: 1,
                        worker_process_id: process,
                        owner: CoordinatorRuntimeFilterFeedbackPublisherOwner::DirectSource,
                    }],
                    scan_bindings: Vec::new(),
                    wait_eligibility: CoordinatorRuntimeFilterFeedbackWaitEligibility::Eligible,
                    content_demand: false,
                    required_scope_scans: probes.keys().copied().collect(),
                    required_scope_task_key: Some(producer_key),
                },
            ])
            .unwrap(),
            |key| (key == producer_key).then_some(producer),
        )
        .unwrap();

    let assignments = (0..RECIPIENTS)
        .map(|worker_index| AssignmentTarget {
            worker_index,
            task_key: UniqueId::new(17, worker_index as i64 + 1),
        })
        .collect::<Vec<_>>();
    let expected_acks = nodes.len() * RECIPIENTS;
    let transport = Arc::new(Acks {
        final_ticket: expected_acks - 1,
        hold_last: AtomicBool::new(true),
        ..Default::default()
    });
    let plan = RoundSplitAssignmentPlan::new(
        probes
            .keys()
            .map(|&scan| (scan, assignments.clone()))
            .collect(),
        ordinary,
        TaskUpdateRetryPolicy::default(),
        Duration::ZERO,
        supervisor.clone(),
    )
    .with_deferred_sources(deferred, feedback.clone());
    let original =
        SplitAssignmentExecutor::prepare(execution, plan, transport.clone(), data_runtime.clone())
            .unwrap();
    let mut runner = Box::pin(original.clone().run_admitted(&Publisher));

    let report = presence(execution, end != End::Empty);
    assert!(
        feedback
            .admit_task_feedback_from(&report, wrong_task)
            .is_err()
    );
    for _ in 0..2 {
        std::future::poll_fn(|cx| {
            assert!(runner.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        for (&scan, probe) in &probes {
            assert_no_connector_work(probe);
            assert_eq!(original.deferred_metadata_preparation(scan), Some(false));
        }
        assert!(transport.begins.lock().unwrap().is_empty());
    }
    assert!(child_ids.iter().all(|id| {
        control
            .snapshot()
            .scopes
            .iter()
            .any(|entry| entry.id == *id)
    }));

    if end == End::CancelBeforePresence {
        root.owner
            .cancellation_requester()
            .request(CancellationReason::ClientDisconnected)
            .unwrap();
        original.request_stop();
    }
    assert_eq!(
        feedback.admit_task_feedback_from(&report, producer),
        Ok(RuntimeFilterFeedbackAdmission::Applied),
    );
    if end == End::CancelDuringFirstOpen {
        let first = &probes[&ScanNodeKey::new(1, nodes[0])];
        let second = &probes[&ScanNodeKey::new(1, nodes[1])];
        tokio::time::timeout(
            Duration::from_secs(5),
            std::future::poll_fn(|cx| {
                io.poll_progress(&root.owner, cx).unwrap();
                assert!(runner.as_mut().poll(cx).is_pending());
                if first.entered.load(Ordering::SeqCst) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }),
        )
        .await
        .unwrap();
        assert_eq!(first.open_calls.load(Ordering::SeqCst), 1);
        assert_no_connector_work(second);
        root.owner
            .cancellation_requester()
            .request(CancellationReason::ClientDisconnected)
            .unwrap();
        original.request_stop();
        held_child.take().unwrap().send(()).unwrap();
        let dropping = first.drop_entered.notified();
        tokio::pin!(dropping);
        tokio::time::timeout(
            Duration::from_secs(5),
            std::future::poll_fn(|cx| {
                assert!(runner.as_mut().poll(cx).is_pending());
                dropping.as_mut().poll(cx)
            }),
        )
        .await
        .unwrap();
        assert_no_connector_work(second);
        assert_eq!(first.source_drops.load(Ordering::SeqCst), 0);
        assert!(child_ids.iter().all(|id| {
            control
                .snapshot()
                .scopes
                .iter()
                .any(|entry| entry.id == *id)
        }));
        first.release_drop();
    }
    if !end.cancels() {
        let last = transport.last_polled.notified();
        tokio::pin!(last);
        tokio::time::timeout(
            Duration::from_secs(5),
            std::future::poll_fn(|cx| {
                io.poll_progress(&root.owner, cx).unwrap();
                assert!(runner.as_mut().poll(cx).is_pending());
                last.as_mut().poll(cx)
            }),
        )
        .await
        .unwrap();
        assert_eq!(transport.accepted.load(Ordering::SeqCst), expected_acks - 1);
        if end == End::Present {
            for probe in probes.values() {
                assert_eq!(probe.close_calls.load(Ordering::SeqCst), 1);
            }
        }
        if end == End::Empty {
            for (&scan, probe) in &probes {
                assert_eq!(original.deferred_metadata_preparation(scan), Some(false));
                assert_no_connector_work(probe);
            }
        }
        transport.hold_last.store(false, Ordering::SeqCst);
        original.wake_handle().wake();
    }

    tokio::time::timeout(
        Duration::from_secs(5),
        std::future::poll_fn(|cx| {
            if !end.cancels() {
                io.poll_progress(&root.owner, cx).unwrap();
            }
            runner.as_mut().poll(cx)
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(original.unresolved().is_none());
    assert!(
        control
            .snapshot()
            .scopes
            .iter()
            .all(|entry| !child_ids.contains(&entry.id))
    );
    assert!(
        probes
            .values()
            .all(|probe| probe.access_calls.load(Ordering::SeqCst) == 1)
    );
    if end.cancels() {
        assert!(transport.begins.lock().unwrap().is_empty());
        assert_eq!(transport.accepted.load(Ordering::SeqCst), 0);
    } else {
        assert_eq!(transport.accepted.load(Ordering::SeqCst), expected_acks);
    }
    for (index, probe) in probes.values().enumerate() {
        if end == End::Present || (end == End::CancelDuringFirstOpen && index == 0) {
            assert_eq!(probe.open_calls.load(Ordering::SeqCst), 1);
            assert_eq!(probe.cpu_calls.load(Ordering::SeqCst), 1);
            assert_eq!(probe.child_drops.load(Ordering::SeqCst), 1);
            assert_eq!(
                probe.next_calls.load(Ordering::SeqCst),
                usize::from(end == End::Present)
            );
            assert_eq!(probe.close_calls.load(Ordering::SeqCst), 1);
            assert_eq!(probe.source_drops.load(Ordering::SeqCst), 1);
        } else {
            assert_no_connector_work(probe);
        }
    }
    feedback.close();
    drop((runner, original, initializing, rescue, probes));
    tokio::time::timeout(
        Duration::from_secs(5),
        std::future::poll_fn(|cx| io.poll_actual_quiescent_continuing(cx)),
    )
    .await
    .unwrap()
    .unwrap();
    // The actual children exited. The fixture must release its own
    // cancellation view before the fixed backing can be reclaimed.
    drop((io, window, capacity, scope, supervisor, cancellation));
    creator
        .shutdown_until(Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
    data_runtime
        .shutdown_connector_io_until(std::time::Instant::now() + std::time::Duration::from_secs(5))
        .await
        .unwrap();
    original_source::finish(control, root);
}

fn assert_no_connector_work(probe: &Probe) {
    assert_eq!(probe.cpu_calls.load(Ordering::SeqCst), 0);
    assert_eq!(probe.open_calls.load(Ordering::SeqCst), 0);
    assert_eq!(probe.next_calls.load(Ordering::SeqCst), 0);
    assert_eq!(probe.close_calls.load(Ordering::SeqCst), 0);
    assert_eq!(probe.source_drops.load(Ordering::SeqCst), 0);
    assert!(probe.child.lock().unwrap().is_some());
}

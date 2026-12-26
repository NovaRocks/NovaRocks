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

//! A deferred scan opens its connector only once its scope turned out to have
//! rows. The assignment decides that; the opening itself is the production one.
use super::*;
use crate::coordination::writer::tests::split_bench::{Bench, Layout};
use crate::fixtures::events::Capture;
use crate::fixtures::recipe::HoldGate;
use crate::fixtures::splits::{
    FILTER, ScriptedSource, Splits, Turn, admit_empty_filter, awaited_channel, owned_source,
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
use novarocks_cluster_types::UniqueId;
use novarocks_execution::runtime_filter::{
    contribution::{MembershipValues, ValueDomainDelta},
    feedback_domain::RuntimeFilterFeedbackDomain,
};
use novarocks_execution_types::{StageId, TaskId, TaskIdentity};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;

const CHANNEL: u32 = 9;
const DIGEST: [u8; 32] = [29; 32];
const DOMAIN_BYTES: usize = 1024;
const RECIPIENTS: usize = 3;
/// An ordinary scan that is read while the deferred ones open.
const ORDINARY: i32 = 3;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum End {
    Present,
    /// A filter of the scan arrives while the connector is still opening.
    FilterDuringOpen,
    Empty,
    Unavailable,
    /// The opening ends without proof that its worker exited.
    ExitUnproven,
    CancelBeforePresence,
    CancelDuringFirstOpen,
    PanicDuringOpen,
    WriterLostDuringFirstOpen,
}

impl End {
    const fn stops_first_open(self) -> bool {
        matches!(
            self,
            Self::CancelDuringFirstOpen | Self::WriterLostDuringFirstOpen
        )
    }

    /// The scans are read to their end.
    const fn reads(self) -> bool {
        matches!(self, Self::Present | Self::FilterDuringOpen)
    }
}

fn report(execution: QueryExecutionId, end: End) -> TaskRuntimeFilterFeedback {
    use novarocks_proto::filter::{RuntimeFilterEnvelope, RuntimeFilterEnvelopeKind};

    let encoded = RuntimeFilterFeedbackDomain::Exact(ValueDomainDelta::new(
        MembershipValues::boolean((end != End::Empty).then_some(true)),
        false,
    ))
    .encode(DOMAIN_BYTES)
    .unwrap();
    TaskRuntimeFilterFeedback::parse(&RuntimeFilterEnvelope {
        kind: match end {
            End::Unavailable => RuntimeFilterEnvelopeKind::Unavailable,
            _ => RuntimeFilterEnvelopeKind::DegradedLogical,
        } as i32,
        query_id: Some(novarocks_proto::common::UniqueId {
            hi: execution.query_id().high(),
            lo: execution.query_id().low(),
        }),
        channel_id: CHANNEL,
        deployment_epoch: execution.attempt_id().get(),
        route_identity: None,
        schema_digest: DIGEST.to_vec(),
        payload: match end {
            End::Unavailable => Vec::new(),
            _ => encoded,
        },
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_filter_arriving_during_the_open_is_not_waited_for_again() {
    verify_opening(End::FilterDuringOpen, &[7]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unavailable_scope_fails_the_query_without_opening_the_connector() {
    verify_opening(End::Unavailable, &[7]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_without_a_proven_exit_fails_the_query_with_its_cause() {
    verify_opening(End::ExitUnproven, &[7]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panicking_open_job_fails_the_query_and_releases_the_scan() {
    verify_opening(End::PanicDuringOpen, &[7]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_writer_still_joins_and_closes_the_opening_scan() {
    verify_opening(End::WriterLostDuringFirstOpen, &[7, 13]).await;
}

async fn verify_opening(end: End, nodes: &[i32]) {
    let events = Capture::default();
    let _events = tracing::subscriber::set_default(events.clone());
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
    let data_runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let supervisor = data_runtime.connector_blocking_io().clone();
    supervisor
        .install_connector_creator_cpu(creator.runtime())
        .unwrap();

    // Every deferred scan, and the ordinary one, is read by the same Tasks.
    let scans: Vec<i32> = [ORDINARY].iter().chain(nodes).copied().collect();
    let layout = Layout::new(&[(RECIPIENTS, &scans)]);
    let execution = layout.execution();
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
    let mut children = Vec::new();
    let mut rescue = None;
    for &node in nodes {
        let scan = ScanNodeKey::new(1, node);
        // Holds the source's destructor.
        let hold = end.stops_first_open() && node == nodes[0];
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
            first_wait: match end {
                End::FilterDuringOpen => Duration::from_secs(60),
                _ => Duration::ZERO,
            },
        });
        if hold {
            rescue = Some(Rescue(probe.clone()));
        }
        // No connector finishes opening until its child is released.
        children.push(release_child);
        let filters: &[u32] = match end {
            End::FilterDuringOpen => &[FILTER],
            _ => &[],
        };
        let source = filtered_recipe(&probe, node, filters);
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
                feedback: feedback.clone(),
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
        },
    );
    tokio::time::timeout(Duration::from_secs(5), initializing.initialize())
        .await
        .unwrap()
        .unwrap();
    assert!(initializing.ready.is_some());
    let (opened, mut deferred) = initializing.state.sources.take_sources();
    assert!(opened.is_empty());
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

    let mut channels = vec![CoordinatorRuntimeFilterFeedbackChannel {
        channel_id: CHANNEL,
        contract_digest: DIGEST,
        max_encoded_domain_bytes: DOMAIN_BYTES as u64,
        publisher: CoordinatorRuntimeFilterFeedbackPublisherSlot {
            task_key: producer_key,
            participant_id: 1,
            worker_process_id: process,
            owner: CoordinatorRuntimeFilterFeedbackPublisherOwner::DirectSource,
        },
        scan_bindings: Vec::new(),
        wait_eligibility: CoordinatorRuntimeFilterFeedbackWaitEligibility::Eligible,
        content_demand: false,
        required_scope_scans: probes.keys().copied().collect(),
    }];
    if end == End::FilterDuringOpen {
        let mut awaited = awaited_channel(layout.scan(0, nodes[0]), process);
        awaited.publisher.task_key = producer_key;
        channels.push(awaited);
    }
    let mapping = crate::runtime_filter::feedback::PreparedFeedback::new(
        &CoordinatorRuntimeFilterFeedbackDeclaration::new(channels).unwrap(),
        |key| (key == producer_key).then_some(producer),
    )
    .unwrap();
    feedback.install(mapping).unwrap();
    if end == End::ExitUnproven {
        let source = deferred.values_mut().next().unwrap();
        source.original.raw_health = Some(StatementBackendHealthFailure::actual_exit_unproven(
            "the split preparation exit is unproven",
            Arc::new(std::io::Error::other("original worker cause")),
        ));
    }

    let splits = Splits::new(8);
    // Its only read either ends before the report or spans the whole opening.
    let read = Arc::new(HoldGate::default());
    let _release = read.release_guard();
    let mut turns = vec![Turn::Last(Vec::new())];
    if end == End::Present {
        turns.insert(0, Turn::Hold(read.clone()));
    }
    let ordinary = ScriptedSource::new(turns);
    let ordinary_log = ordinary.log();
    let ordinary = owned_source(
        execution,
        layout.scan(0, ORDINARY),
        Box::new(ordinary),
        splits.encoder(),
    );
    let plan = layout
        .plan(vec![ordinary], Duration::MAX, &data_runtime)
        .with_deferred_sources(deferred);
    let mut bench = Bench::new(layout, data_runtime, plan);
    let first = ScanNodeKey::new(1, nodes[0]);
    let second = nodes.get(1).map(|node| ScanNodeKey::new(1, *node));
    if end.stops_first_open() {
        // Its open is decided, but the stop arrives before the job runs.
        bench.held_scan = second;
    }
    if end == End::PanicDuringOpen {
        bench.panic_open(first);
    }
    bench.install_all();

    let report = report(execution, end);
    assert!(
        feedback
            .admit_task_feedback_from(&report, wrong_task)
            .is_err()
    );
    // Unopened scans hold back neither the ordinary one nor its seal.
    let ordinary_is_sealed =
        |bench: &Bench| ordinary_log.counts() == (1, 1, 1) && bench.sent.len() == RECIPIENTS;
    if end == End::Present {
        bench.until(|_| read.entered()).await;
    } else {
        bench.until(ordinary_is_sealed).await;
    }
    for (&scan, probe) in &probes {
        assert_no_connector_work(probe);
        assert_eq!(bench.opens(scan), 0);
    }
    let is_live = |id: &novarocks_workload_control::WorkId| {
        let live = control.snapshot().scopes;
        live.iter().any(|entry| entry.id == *id)
    };
    assert!(child_ids.iter().all(is_live));

    let cancel = || {
        root.owner
            .cancellation_requester()
            .request(CancellationReason::ClientDisconnected)
            .unwrap()
    };
    if end == End::CancelBeforePresence {
        cancel();
        bench.cancel();
    }
    let admitted = feedback.admit_task_feedback_from(&report, producer);
    if end == End::Unavailable {
        let refused = admitted.unwrap_err().to_string();
        assert!(refused.contains("reported unavailable"), "{refused}");
        // The refusal alone fails the query. A scope that closed unresolved
        // does the same instead of leaving its scan waiting.
        feedback.close();
    } else {
        assert_eq!(admitted, Ok(RuntimeFilterFeedbackAdmission::Applied));
    }
    bench.answer(&feedback);

    let pump = |io: &MetadataIoAdmission| {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        io.poll_progress(&root.owner, &mut cx).unwrap();
    };
    if end.reads() || end.stops_first_open() {
        let opening: Vec<_> = probes
            .iter()
            .filter(|(scan, _)| end.reads() || **scan == first)
            .map(|(_, probe)| probe)
            .collect();
        // Every one of them is inside its connector at the same time.
        bench
            .until(|_| {
                pump(&io);
                let mut entered = opening
                    .iter()
                    .map(|probe| probe.entered.load(Ordering::SeqCst));
                entered.all(|entered| entered)
            })
            .await;
        for probe in &opening {
            assert_eq!(probe.open_calls.load(Ordering::SeqCst), 1);
            assert_eq!(probe.child_drops.load(Ordering::SeqCst), 0);
        }
    }
    if end == End::Present {
        // Nor do scans whose connector is still opening.
        read.release();
        bench.until(ordinary_is_sealed).await;
    }
    if end == End::FilterDuringOpen {
        // The clock stands still, so a missed answer would never expire.
        admit_empty_filter(&feedback, execution, process);
        bench.answer(&feedback);
    }
    if end.stops_first_open() {
        let (first, second) = (&probes[&first], &probes[&second.unwrap()]);
        assert_no_connector_work(second);
        let dropping = first.drop_entered.notified();
        tokio::pin!(dropping);
        cancel();
        bench.held_scan = None;
        if end == End::CancelDuringFirstOpen {
            bench.cancel();
        } else {
            bench.lose_writer();
        }
        children.remove(0).send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while futures::poll!(dropping.as_mut()).is_pending() {
                bench.step();
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        assert_no_connector_work(second);
        assert_eq!(first.source_drops.load(Ordering::SeqCst), 0);
        assert!(is_live(&child_ids[0]));
        first.release_drop();
    }
    if end.reads() {
        for child in children.drain(..) {
            child.send(()).unwrap();
        }
    }
    if end == End::WriterLostDuringFirstOpen {
        bench.until(Bench::rests).await;
    } else {
        bench
            .until(|bench| {
                if end.reads() {
                    pump(&io);
                }
                bench.rests() && bench.is_published()
            })
            .await;
    }

    assert!(!child_ids.iter().any(is_live));
    assert!(
        probes
            .values()
            .all(|probe| probe.access_calls.load(Ordering::SeqCst) == 1)
    );
    // The ordinary scan's seals, and one more for every scan that was decided.
    let sealed = match end {
        End::Empty | End::Present | End::FilterDuringOpen => 1 + nodes.len(),
        _ => 1,
    };
    assert_eq!(bench.sent.len(), sealed * RECIPIENTS);
    let targets: BTreeSet<_> = bench
        .sent
        .iter()
        .map(|(task, sent)| {
            assert!(sent.sealed && sent.sequences.is_empty());
            (*task, sent.node)
        })
        .collect();
    assert_eq!(targets.len(), bench.sent.len());
    let failure = match end {
        End::Unavailable => Some("required aggregate group scope closed before split opening"),
        End::ExitUnproven => Some("original worker cause"),
        _ => None,
    };
    let fails = failure.is_some() || end == End::PanicDuringOpen;
    assert_eq!(bench.causes.len(), usize::from(fails));
    assert!(!fails || bench.failure().is_some());
    if let Some(expected) = failure {
        // The statement keeps a fact. Its cause is in the log.
        let events = events.0.lock().unwrap();
        let mut errors = events.iter().filter_map(|event| event.fields.get("error"));
        assert!(errors.any(|error| error.contains(expected)));
    }
    for (&scan, probe) in &probes {
        if end.reads() || (end.stops_first_open() && scan == first) {
            assert_eq!(bench.opens(scan), 1);
            assert_eq!(probe.open_calls.load(Ordering::SeqCst), 1);
            assert_eq!(probe.cpu_calls.load(Ordering::SeqCst), 1);
            assert_eq!(probe.child_drops.load(Ordering::SeqCst), 1);
            assert_eq!(
                probe.next_calls.load(Ordering::SeqCst),
                usize::from(end.reads())
            );
            assert_eq!(probe.close_calls.load(Ordering::SeqCst), 1);
            assert_eq!(probe.source_drops.load(Ordering::SeqCst), 1);
        } else {
            assert_no_connector_work(probe);
        }
    }
    feedback.close();
    drop((initializing, rescue, probes, children));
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
    bench.shutdown().await;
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

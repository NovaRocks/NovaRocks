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

use std::sync::atomic::{AtomicUsize, Ordering};

use novarocks_connector_api::connector::read_stack::{
    ConnectorReadDynamicFilterSnapshot, ConnectorReadSplit, ConnectorSplitBatch,
    ConnectorSplitSource,
};
use novarocks_connector_types::ConnectorError;
use novarocks_execution_types::{AttemptId, QueryId};

use crate::fixtures::splits::{Batches, Port, STANDARD, Splits, round_source};
use crate::query_execution::connector_domain::SplitUpdateSource;
use crate::query_execution::split_assignment::{
    TaskUpdateOutcome, TaskUpdateTicket, TaskUpdateTransportError,
};

use super::*;

struct NeverSend;

impl TaskUpdateTransport for NeverSend {
    fn progress(
        &self,
        _: &crate::query_execution::split_assignment::AssignmentTarget,
        node: i32,
    ) -> Option<crate::query_execution::split_assignment::TargetProgress> {
        crate::query_execution::split_assignment::installed_test_progress(node)
    }
    fn begin(
        &self,
        _execution_id: QueryExecutionId,
        _target: &AssignmentTarget,
        _request: &Arc<SplitUpdateSource>,
    ) -> Result<TaskUpdateTicket, TaskUpdateTransportError> {
        panic!("closing a round must not send a task update")
    }

    fn poll(
        &self,
        _ticket: TaskUpdateTicket,
        _stop: &SplitAssignmentStop,
    ) -> Option<Result<TaskUpdateOutcome, TaskUpdateTransportError>> {
        panic!("closing a round must not poll a task update")
    }
}

struct CloseCountingSource {
    close_calls: Arc<AtomicUsize>,
}

impl ConnectorSplitSource for CloseCountingSource {
    fn next_batch(
        &mut self,
        _max_size: usize,
        _dynamic_filter: &ConnectorReadDynamicFilterSnapshot,
    ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
        panic!("close lifecycle tests must not enumerate splits")
    }

    fn is_finished(&self) -> bool {
        false
    }

    fn close(&mut self) -> Result<(), ConnectorError> {
        self.close_calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

struct InertCodec;

impl ConnectorReadWireEncoder for InertCodec {
    fn owner(&self) -> &str {
        "round-close-test"
    }

    fn encode_relation_payload(
        &self,
        _relation: &novarocks_connector_api::connector::read_stack::ConnectorReadRelation,
    ) -> Result<
        novarocks_connector_types::ConnectorReadRelationPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("close lifecycle tests must not encode relations")
    }

    fn encode_column_payload(
        &self,
        _column: &novarocks_connector_api::connector::read_stack::ConnectorReadColumnHandle,
    ) -> Result<
        novarocks_connector_types::ConnectorEncodedPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("close lifecycle tests must not encode columns")
    }

    fn encode_transaction_payload(
        &self,
        _transaction: &novarocks_connector_api::connector::read_stack::ConnectorReadTransactionHandle,
    ) -> Result<
        novarocks_connector_types::ConnectorEncodedPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("close lifecycle tests must not encode transactions")
    }

    fn encode_split_payload(
        &self,
        _split: &ConnectorReadSplit,
    ) -> Result<
        novarocks_connector_types::ConnectorReadSplitPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("close lifecycle tests must not encode splits")
    }
}

fn fixture_execution() -> QueryExecutionId {
    QueryExecutionId::new(
        QueryId::new(9, 9),
        AttemptId::new(1).expect("attempt id must be valid"),
    )
    .expect("execution id must be valid")
}

fn assignment(close_calls: Arc<AtomicUsize>) -> RoundSplitAssignment {
    assignment_with_source(
        Box::new(CloseCountingSource { close_calls }),
        DEFAULT_INITIAL_DYNAMIC_FILTER_WAIT_CAP,
    )
}

fn assignment_with_source(
    source: Box<dyn ConnectorSplitSource>,
    initial_wait: Duration,
) -> RoundSplitAssignment {
    let execution_id = fixture_execution();
    RoundSplitAssignment::new(
        execution_id,
        Arc::new(NeverSend),
        BTreeMap::new(),
        vec![RoundSplitSource {
            scan: crate::query_execution::split_assignment::ScanNodeKey::new(1u32, 7),
            source: super::super::SupervisedSplitSource::fixture(source),
            encoder: Arc::new(InertCodec),
            feedback: Arc::new(
                RuntimeFilterFeedbackState::new(execution_id, Default::default())
                    .expect("empty feedback declaration"),
            ),
            feedback_bindings: Vec::new(),
            initial_wait_initialized: false,
            initial_wait_deadline: None,
            _backing: None,
        }],
        initial_wait,
    )
}

#[test]
fn runtime_filter_content_demand_delays_the_original_target_split_source() {
    use crate::runtime_filter::{
        feedback::TaskRuntimeFilterFeedback,
        install_encoder::{
            CoordinatorRuntimeFilterFeedbackChannel, CoordinatorRuntimeFilterFeedbackDeclaration,
            CoordinatorRuntimeFilterFeedbackPublisherOwner,
            CoordinatorRuntimeFilterFeedbackPublisherSlot,
            CoordinatorRuntimeFilterFeedbackScanBinding,
            CoordinatorRuntimeFilterFeedbackWaitEligibility,
        },
    };
    use novarocks_execution::runtime_filter::{
        contribution::{MembershipValues, ValueDomainDelta},
        feedback_domain::RuntimeFilterFeedbackDomain,
    };
    use novarocks_proto::filter;

    struct TargetSource(Arc<AtomicUsize>);
    impl ConnectorSplitSource for TargetSource {
        fn initial_dynamic_filter_wait_request(&self) -> Duration {
            Duration::from_secs(60)
        }
        fn next_batch(
            &mut self,
            _size: usize,
            filter: &ConnectorReadDynamicFilterSnapshot,
        ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            assert!(filter.is_empty_content_demand());
            Ok(ConnectorSplitBatch::finished())
        }
        fn is_finished(&self) -> bool {
            false
        }
        fn close(&mut self) -> Result<(), ConnectorError> {
            Ok(())
        }
    }

    let next_calls = Arc::new(AtomicUsize::new(0));
    let mut round = assignment_with_source(
        Box::new(TargetSource(next_calls.clone())),
        Duration::from_secs(60),
    );
    let source = round.sources[0].as_mut().unwrap();
    let execution = fixture_execution();
    let process = novarocks_cluster_types::testkit::worker_process_id();
    let feedback = Arc::new(
        RuntimeFilterFeedbackState::new(
            execution,
            CoordinatorRuntimeFilterFeedbackDeclaration::new([
                CoordinatorRuntimeFilterFeedbackChannel {
                    channel_id: 13,
                    contract_digest: [9; 32],
                    max_encoded_domain_bytes: 1024,
                    publishers: vec![CoordinatorRuntimeFilterFeedbackPublisherSlot {
                        participant_id: 1,
                        worker_process_id: process,
                        owner: CoordinatorRuntimeFilterFeedbackPublisherOwner::Aggregator,
                    }],
                    scan_bindings: vec![CoordinatorRuntimeFilterFeedbackScanBinding {
                        fragment_id: 1,
                        plan_node_id: 7,
                        binding_id: 17,
                        data_type: arrow::datatypes::DataType::Int64,
                    }],
                    wait_eligibility: CoordinatorRuntimeFilterFeedbackWaitEligibility::Eligible,
                    content_demand: true,
                    required_scope_scans: std::collections::BTreeSet::new(),
                    required_scope_task_key: None,
                },
            ])
            .unwrap(),
        )
        .unwrap(),
    );
    source.feedback = feedback.clone();
    source.feedback_bindings = vec![(
        17,
        crate::query_execution::package_reads::runtime_filter_test_column(),
    )];

    let RoundSplitEnumeration::Ready(request) = round.enumerate_once().unwrap() else {
        panic!("target source must register its initial wait");
    };
    assert!(
        round
            .adopt_enumeration(RoundSplitAssignment::enumerate_source(*request))
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        round.enumerate_once().unwrap(),
        RoundSplitEnumeration::Idle(_)
    ));
    assert_eq!(next_calls.load(Ordering::SeqCst), 0);

    let payload = RuntimeFilterFeedbackDomain::Exact(ValueDomainDelta::new(
        MembershipValues::int64([]),
        false,
    ))
    .encode(1024)
    .unwrap();
    let envelope = filter::RuntimeFilterEnvelope {
        kind: filter::RuntimeFilterEnvelopeKind::DegradedLogical as i32,
        query_id: Some(novarocks_proto::common::UniqueId {
            hi: execution.query_id().high(),
            lo: execution.query_id().low(),
        }),
        channel_id: 13,
        deployment_epoch: execution.attempt_id().get(),
        schema_digest: vec![9; 32],
        payload,
        ..Default::default()
    };
    feedback
        .admit_task_feedback(
            &TaskRuntimeFilterFeedback::parse(&envelope).unwrap(),
            process,
        )
        .unwrap();
    let RoundSplitEnumeration::Ready(request) = round.enumerate_once().unwrap() else {
        panic!("complete demand releases the target scan");
    };
    let (_, batch) = round
        .adopt_enumeration(RoundSplitAssignment::enumerate_source(*request))
        .unwrap()
        .unwrap();
    assert!(batch.is_empty());
    assert!(batch.no_more_splits());
    assert_eq!(next_calls.load(Ordering::SeqCst), 1);
    round.close();
}

#[test]
fn a_split_that_cannot_be_measured_withholds_its_whole_batch() {
    let splits = Splits::new(8);
    splits.accept_only(1);
    let closes = Arc::new(AtomicUsize::new(0));
    let source = Batches {
        batches: [vec![splits.split(STANDARD, 1), splits.split(STANDARD, 2)]].into(),
        fetches: Arc::default(),
        closes: closes.clone(),
    };
    let execution = fixture_execution();
    let scan = crate::query_execution::split_assignment::ScanNodeKey::new(1u32, 7);
    let mut round = RoundSplitAssignment::new(
        execution,
        Arc::new(NeverSend),
        BTreeMap::new(),
        vec![round_source(
            execution,
            scan,
            Box::new(source),
            splits.encoder(),
        )],
        Duration::ZERO,
    );
    let RoundSplitEnumeration::Ready(request) = round.enumerate_once().unwrap() else {
        panic!("the source is ready");
    };
    let result = RoundSplitAssignment::enumerate_source(*request);
    // The failure comes before the terminal batch would close its source.
    assert_eq!(closes.load(Ordering::SeqCst), 0);
    let error = round.adopt_enumeration(result).unwrap_err();
    assert!(matches!(&error, SplitAssignmentSchedulerError::Codec(_)));
    assert!(error.execution_failure().is_some());
    round.close();
    assert_eq!(closes.load(Ordering::SeqCst), 1);
}

#[test]
fn stop_handle_is_visible_to_the_pump() {
    let stop = RoundSplitAssignmentStop::default();
    assert!(!stop.is_stopped());
    stop.stop();
    assert!(stop.is_stopped());
}

#[test]
fn close_releases_sources_after_an_external_stop() {
    let close_calls = Arc::new(AtomicUsize::new(0));
    let mut assignment = assignment(Arc::clone(&close_calls));

    assignment.stop_handle().stop();
    assignment.close();

    assert_eq!(close_calls.load(Ordering::SeqCst), 1);
}

#[test]
fn close_releases_each_source_only_once() {
    let close_calls = Arc::new(AtomicUsize::new(0));
    let mut assignment = assignment(Arc::clone(&close_calls));

    assignment.close();
    assignment.close();

    assert_eq!(close_calls.load(Ordering::SeqCst), 1);
}

#[test]
fn terminal_poll_and_sync_batch_both_close_before_adoption_and_snapshot_once() {
    struct Source(Arc<AtomicUsize>);
    impl ConnectorSplitSource for Source {
        fn next_batch(
            &mut self,
            _: usize,
            _: &ConnectorReadDynamicFilterSnapshot,
        ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
            assert_eq!(self.0.fetch_add(1, Ordering::SeqCst), 0);
            Ok(ConnectorSplitBatch::finished())
        }
        fn profile_snapshot(&self) -> SplitSourceProfile {
            assert_eq!(self.0.fetch_add(1, Ordering::SeqCst), 1);
            SplitSourceProfile {
                files_considered: 7,
                files_pruned: 7,
                ..Default::default()
            }
        }
        fn is_finished(&self) -> bool {
            self.0.load(Ordering::SeqCst) != 0
        }
        fn close(&mut self) -> Result<(), ConnectorError> {
            assert_eq!(self.0.fetch_add(1, Ordering::SeqCst), 2);
            Ok(())
        }
    }
    for wake in [None, Some(Waker::noop())] {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut round = assignment_with_source(Box::new(Source(calls.clone())), Duration::ZERO);
        for ready in [false, true] {
            let RoundSplitEnumeration::Ready(request) = round.enumerate_with_wake(wake).unwrap()
            else {
                panic!("an ungated source is ready")
            };
            let result = RoundSplitAssignment::enumerate_source(*request);
            assert_eq!(calls.load(Ordering::SeqCst), if ready { 3 } else { 0 });
            let batch = round.adopt_enumeration(result).unwrap();
            assert_eq!(batch.is_some(), ready);
            if let Some((_, batch)) = batch {
                assert!(batch.is_empty() && batch.no_more_splits());
            }
        }
        let profile = round.close_with_profile().unwrap();
        assert_eq!((profile.files_considered, profile.files_pruned), (7, 7));
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }
}

/// One scan over three controlled targets, fed by scripted batches.
struct FetchBench {
    round: RoundSplitAssignment,
    port: Arc<Port>,
    fetches: Arc<AtomicUsize>,
}

/// One split of this weight fills a window on its own.
const FULL: u64 = 256 * STANDARD;

impl FetchBench {
    /// Splits are written as `(weight, bytes)`; the bytes double as their name.
    fn new(batches: &[&[(u64, u64)]]) -> Self {
        let splits = Splits::new(8);
        let port = Port::installed(3, &[7], 64 << 20);
        let fetches = Arc::new(AtomicUsize::new(0));
        let scan = crate::query_execution::split_assignment::ScanNodeKey::new(1u32, 7);
        let source = Batches {
            batches: batches
                .iter()
                .map(|batch| {
                    batch
                        .iter()
                        .map(|&(weight, bytes)| splits.split(weight, bytes))
                        .collect()
                })
                .collect(),
            fetches: fetches.clone(),
            closes: Arc::default(),
        };
        let source = round_source(
            fixture_execution(),
            scan,
            Box::new(source),
            splits.encoder(),
        );
        let targets = (0..3)
            .map(|worker_index| AssignmentTarget {
                worker_index,
                task_key: novarocks_cluster_types::UniqueId::new(9, worker_index as i64),
            })
            .collect();
        Self {
            round: RoundSplitAssignment::new(
                fixture_execution(),
                port.clone(),
                BTreeMap::from([(scan, targets)]),
                vec![source],
                Duration::ZERO,
            ),
            port,
            fetches,
        }
    }

    /// Fetches while the round allows it, delivering in between.
    fn run(&mut self) -> usize {
        loop {
            while self.round.drive_delivery().unwrap() {}
            let RoundSplitEnumeration::Ready(request) = self.round.enumerate_once().unwrap() else {
                return self.fetches.load(Ordering::SeqCst);
            };
            let result = RoundSplitAssignment::enumerate_source(*request);
            let (scan, batch) = self.round.adopt_enumeration(result).unwrap().unwrap();
            self.round.deliver(scan, batch).unwrap();
        }
    }

    fn waits(&mut self) -> bool {
        matches!(
            self.round.enumerate_once().unwrap(),
            RoundSplitEnumeration::WaitingForSource
        )
    }
}

#[test]
fn a_withheld_receipt_does_not_stop_the_next_batch() {
    let mut bench = FetchBench::new(&[
        &[1, 2, 3].map(|id| (STANDARD, id)),
        &[4, 5, 6].map(|id| (STANDARD, id)),
    ]);
    bench.port.hold(0);
    assert_eq!(bench.run(), 2);
    assert_eq!(bench.port.sent(0).len(), 1);
    for target in [1, 2] {
        let sent = bench.port.sent(target);
        assert_eq!(
            sent.iter().map(|sent| sent.sealed).collect::<Vec<_>>(),
            [false, true]
        );
        assert_eq!(bench.port.received(target, 7).len(), 2);
    }
    // The source is done, and the slow target still owes its receipt.
    assert!(bench.waits());
    bench.port.release(0);
    assert_eq!(bench.run(), 2);
    assert!(bench.port.sent(0)[1].sealed);
    let mut all: Vec<_> = (0..3).flat_map(|t| bench.port.received(t, 7)).collect();
    all.sort_unstable();
    assert_eq!(all, [1, 2, 3, 4, 5, 6]);
    assert!(matches!(
        bench.round.enumerate_once().unwrap(),
        RoundSplitEnumeration::Finished
    ));
}

#[test]
fn full_windows_take_one_more_batch_and_then_wait_for_dequeues() {
    let mut bench = FetchBench::new(&[
        &[1, 2, 3].map(|id| (FULL, id)),
        &[4, 5].map(|id| (FULL, id)),
        &[(STANDARD, 6)],
    ]);
    // The first batch left no suffix, so a second one is fetched and held.
    assert_eq!(bench.run(), 2);
    assert!(bench.waits());
    let received = |bench: &FetchBench| {
        (0..3)
            .map(|t| bench.port.received(t, 7).len())
            .sum::<usize>()
    };
    assert_eq!(received(&bench), 3);
    bench.port.dequeue(0, 7, 1);
    assert_eq!(bench.run(), 2);
    assert_eq!(received(&bench), 4);
    // Only the last held split lets the source move again.
    bench.port.dequeue(1, 7, 1);
    assert_eq!(bench.run(), 3);
    assert_eq!(received(&bench), 5);
}

#[test]
fn a_target_that_is_not_installed_does_not_stop_the_source() {
    let mut bench = FetchBench::new(&[
        &[1, 2, 3].map(|id| (STANDARD, id)),
        &[4, 5, 6].map(|id| (STANDARD, id)),
    ]);
    let late = bench.port.uninstall(0);
    assert_eq!(bench.run(), 2);
    assert!(bench.port.sent(0).is_empty());
    assert!(bench.port.sent(1).last().unwrap().sealed);
    assert!(bench.waits());
    bench.port.install(0, late);
    bench.run();
    let sent = bench.port.sent(0);
    assert_eq!(
        (sent.len(), sent[0].sizes.len(), sent[0].sealed),
        (1, 2, true)
    );
}

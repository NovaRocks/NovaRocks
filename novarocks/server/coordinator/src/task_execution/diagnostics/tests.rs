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

//! Validate the original short reads independently from profile deadlines.

pub(in crate::task_execution) mod fixtures;
mod profile;
use super::*;
use crate::task_execution::{clock::ManualClock, tests::start};
use fixtures::{TaskTransport, action, request};
use novarocks_execution_types::OperationOutcome;
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

#[tokio::test]
async fn foreign_status_keeps_the_requested_reference_and_exact_once_discard() {
    let start = start();
    let task = start.plan.graph.root;
    let foreign = TaskIdentity::new(
        task.query_execution_id(),
        task.stage_id(),
        novarocks_execution_types::TaskId::new(u32::MAX).unwrap(),
        task.worker_process_id(),
    );
    let reads = DiagnosticReads::new(
        &start,
        None,
        Arc::new(TaskTransport(Some(foreign))),
        Arc::new(ManualClock::new()),
        &mut NonZeroU64::new(3).unwrap(),
    );
    let reader = reads.clone();
    let fact = tokio::spawn(async move {
        reader
            .read_task(action(1), request(1), task, TaskStopVersion::FIRST, None)
            .await
    })
    .await
    .unwrap();
    let ExecutorFact::DiagnosticsFinished {
        result: DiagnosticRead::Available(projection),
        ..
    } = fact
    else {
        panic!("expected original information")
    };
    assert_eq!(
        projection.reference,
        FinalTaskInfoRef::new(request(1), task)
    );
    assert_eq!(projection.key.identity(), foreign);
    for wrong in [
        FinalTaskInfoRef::new(request(1), foreign),
        FinalTaskInfoRef::new(request(2), task),
    ] {
        assert!(
            matches!(reads.information(wrong,false),Err(PublicationError::MissingInformation(reference)) if reference == wrong)
        );
        assert!(reads.discard_information(wrong).is_none());
    }
    let original = reads.information(projection.reference, true).unwrap();
    let discarded = reads.discard_information(projection.reference).unwrap();
    assert!(Arc::ptr_eq(&original, &discarded));
    assert_eq!(discarded.key().identity(), foreign);
    assert!(reads.discard_information(projection.reference).is_none());
}

#[tokio::test]
async fn three_node_executions_start_short_reads_before_any_original_reply() {
    struct Concurrent(Arc<tokio::sync::Barrier>);
    impl TaskResultTransport for Concurrent {
        fn final_node_execution_info(
            &self,
            _: NodeExecutionRef,
            _: tokio::time::Instant,
        ) -> futures::future::BoxFuture<'_, Result<FinalNodeExecutionInfoRead, String>> {
            Box::pin(async move {
                self.0.wait().await;
                Ok(FinalNodeExecutionInfoRead::Unavailable(
                    OperationOutcome::Gone,
                ))
            })
        }
        fn final_task_info(
            &self,
            _: FinalTaskInfoKey,
        ) -> futures::future::BoxFuture<'_, Result<FinalTaskInfoRead, String>> {
            panic!("an RF request is never a Task read")
        }
    }

    let mut start = start();
    start.observe_lifecycle_diagnostics = true;
    let (part, mut header) = start.plan.headers.pop_first().unwrap();
    header.has_runtime_filter = true;
    for i in 1..=3u64 {
        let node = NodeExecutionRef::new(
            part.query_execution_id(),
            part.coordinator_process_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        header.material = PayloadRef(NonZeroU64::new(i + 1).unwrap());
        start.plan.headers.insert(node, header);
    }
    let gate = Arc::new(tokio::sync::Barrier::new(4));
    let mut next = NonZeroU64::new(5).unwrap();
    let reads = DiagnosticReads::new(
        &start,
        None,
        Arc::new(Concurrent(gate.clone())),
        Arc::new(ManualClock::new()),
        &mut next,
    );
    assert_eq!(next.get(), 8);
    let deadline = MonotonicInstant::from_origin(Duration::from_secs(10));
    let mut jobs = Vec::new();
    for (i, &node) in (1..).zip(start.plan.headers.keys()) {
        let reader = reads.clone();
        jobs.push((
            i,
            node,
            tokio::spawn(async move {
                reader
                    .read_node(action(i), request(i), node, deadline)
                    .await
            }),
        ));
    }
    tokio::time::timeout(Duration::from_secs(2), gate.wait())
        .await
        .expect("all node reads must start together");
    for (i, node, job) in jobs {
        assert!(
            matches!(job.await.unwrap(), ExecutorFact::NodeExecutionInfoFinished {
        request: r, node_execution, result: Err(DiagnosticReadFailure::Unavailable(OperationOutcome::Gone))
    } if r == request(i) && node_execution == node)
        );
    }
}
struct NodeExecutionTransport {
    original: NodeExecutionRef,
    read: Mutex<Option<FinalNodeExecutionInfoRead>>,
    requested: AtomicUsize,
}
impl TaskResultTransport for NodeExecutionTransport {
    fn final_node_execution_info(
        &self,
        original: NodeExecutionRef,
        _: tokio::time::Instant,
    ) -> futures::future::BoxFuture<'_, Result<FinalNodeExecutionInfoRead, String>> {
        assert_eq!(original, self.original);
        self.requested
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let reply = self.read.lock().unwrap().take();
        Box::pin(async move {
            match reply {
                Some(reply) => Ok(reply),
                None => std::future::pending().await,
            }
        })
    }
    fn final_task_info(
        &self,
        _: FinalTaskInfoKey,
    ) -> futures::future::BoxFuture<'_, Result<FinalTaskInfoRead, String>> {
        panic!("a node execution read must not use a Task address")
    }
}

#[tokio::test]
async fn node_execution_short_read_observes_its_own_deadline_failure_and_unavailable_outcome() {
    let mut start = start();
    start.activation.policy.retain_diagnostics = true;
    let (&part, header) = start.plan.headers.iter_mut().next().unwrap();
    header.has_runtime_filter = true;
    let transport = Arc::new(NodeExecutionTransport {
        original: part,
        read: Mutex::new(Some(FinalNodeExecutionInfoRead::Unavailable(
            OperationOutcome::Gone,
        ))),
        requested: Default::default(),
    });
    let reads = DiagnosticReads::new(
        &start,
        None,
        transport.clone(),
        Arc::new(ManualClock::new()),
        &mut NonZeroU64::new(3).unwrap(),
    );
    let expired = reads
        .read_node(action(37), request(1), part, MonotonicInstant::ORIGIN)
        .await;
    assert!(
        matches!(expired,ExecutorFact::NodeExecutionInfoFinished { result:Err(DiagnosticReadFailure::Failed(reference)), ..} if reference.0.get()==37)
    );
    assert_eq!(transport.requested.load(Ordering::SeqCst), 0);
    let deadline = MonotonicInstant::from_origin(Duration::from_millis(50));
    let unavailable = reads
        .read_node(action(38), request(2), part, deadline)
        .await;
    assert!(matches!(
        unavailable,
        ExecutorFact::NodeExecutionInfoFinished {
            result: Err(DiagnosticReadFailure::Unavailable(OperationOutcome::Gone)),
            ..
        }
    ));
    let pending = reads
        .read_node(action(39), request(3), part, deadline)
        .await;
    assert!(
        matches!(pending,ExecutorFact::NodeExecutionInfoFinished { result:Err(DiagnosticReadFailure::Failed(reference)), ..} if reference.0.get()==39)
    );
    assert_eq!(transport.requested.load(Ordering::SeqCst), 2);
    assert_eq!(reads.failures.lock().unwrap().len(), 2);
}
#[test]
fn runtime_filter_missing_or_duplicate_contributions_cannot_supply_a_complete_rollup() {
    use crate::query_execution::lifecycle_diagnostics::{
        RuntimeFilterTerminalRollupSnapshot, RuntimeFilterTerminalRollupUnavailable,
    };
    use novarocks_attempt::publication::RuntimeFilterDiagnostic;
    let mut start = start();
    start.observe_lifecycle_diagnostics = true;
    let node = *start.plan.headers.first_key_value().unwrap().0;
    let reference = PayloadRef(NonZeroU64::new(19).unwrap());
    let entry = (node.worker_process_id(), reference.0);
    for (recorded, complete, contributions) in [
        (false, true, vec![entry]),
        (true, true, vec![entry, entry]),
        (true, false, vec![]),
    ] {
        let source = AttemptDiagnosticSources::new(&start, None);
        if recorded {
            let telemetry = crate::fixtures::facts::fixture_runtime_filter_contribution();
            assert!(
                source
                    .node_execution_report(node, reference)
                    .unwrap()
                    .record(&telemetry)
            );
        }
        let selection = RuntimeFilterDiagnostic {
            complete,
            contributions,
        };
        assert_eq!(
            source.take_lifecycle_rollup(Some(&selection)),
            Some(RuntimeFilterTerminalRollupSnapshot::Unavailable(
                RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete
            ))
        );
        assert!(source.take_lifecycle_rollup(Some(&selection)).is_none());
    }
}
#[tokio::test]
async fn original_node_execution_read_shares_only_the_exact_diagnostic_alias_after_stream_exit() {
    use crate::query_execution::lifecycle_diagnostics::RuntimeFilterTerminalRollupSnapshot;
    use novarocks_attempt::{effect::PumpKind, publication::RuntimeFilterDiagnostic};
    use novarocks_connector_api::connector::read_stack::SplitSourceProfile;
    use novarocks_proto::novarocks::QueryTerminalProfileContributionTelemetry as RawTelemetry;
    use novarocks_rpc_codec::lifecycle::terminal::CanonicalTerminalTelemetry;
    use std::sync::OnceLock;

    #[derive(Debug)]
    struct OriginalTelemetry(RawTelemetry);
    impl CanonicalTerminalTelemetry for OriginalTelemetry {
        fn terminal_telemetry(&self, ordinal: usize) -> &RawTelemetry {
            assert_eq!(ordinal, 0);
            &self.0
        }

        fn release_alias(self: Arc<Self>) {
            drop(self);
        }
    }

    let mut start = start();
    start.activation.policy.retain_diagnostics = true;
    start.observe_lifecycle_diagnostics = true;
    let split_ref = PayloadRef(NonZeroU64::new(11).unwrap());
    start.plan.pumps = Box::new([(split_ref, PumpKind::SplitAssignment)]);
    let part = *start.plan.headers.first_key_value().unwrap().0;
    let profile = Arc::new(OnceLock::new());
    let sources = AttemptDiagnosticSources::new(&start, Some((split_ref, profile.clone())));
    start.activation.policy.retain_diagnostics = false;
    let lifecycle = AttemptDiagnosticSources::new(&start, Some((split_ref, profile.clone())));
    let binding = sources.binding();
    assert_eq!(binding.activation, start.activation.identity);
    assert_eq!(binding.root, start.plan.graph.root);
    assert_eq!(binding.node_executions, &[part]);
    assert_eq!(
        binding.fragments,
        &[(
            binding.root,
            start.plan.graph.tasks[&binding.root.task_id()].fragment_id
        )]
    );
    assert!(
        sources
            .payload(DiagnosticPayloadAddress::SplitProfile(split_ref))
            .is_none()
    );
    let original_profile = SplitSourceProfile {
        files_considered: 23,
        ..SplitSourceProfile::default()
    };
    profile.set(original_profile).unwrap();
    assert!(matches!(
        sources.payload(DiagnosticPayloadAddress::SplitProfile(split_ref)),
        Some(OriginalDiagnosticPayload::SplitProfile { activation, root, profile })
            if activation == binding.activation && root == binding.root && profile == original_profile
    ));

    let earlier_ref = PayloadRef(NonZeroU64::new(17).unwrap());
    let later_ref = PayloadRef(NonZeroU64::new(19).unwrap());
    let mut telemetry = crate::fixtures::facts::fixture_runtime_filter_contribution();
    let original = Arc::new(OriginalTelemetry(telemetry.as_proto().clone()));
    let backing: Arc<dyn CanonicalTerminalTelemetry> = original.clone();
    telemetry.bind_canonical_owner(Arc::downgrade(&backing), 0);
    drop(backing);

    let lookup = |reference| DiagnosticPayloadAddress::RuntimeFilter {
        backend: part.worker_process_id(),
        reference,
    };
    assert!(sources.payload(lookup(earlier_ref)).is_none());
    assert!(
        lifecycle
            .node_execution_report(part, later_ref)
            .unwrap()
            .record(&telemetry)
    );
    assert!(lifecycle.payload(lookup(later_ref)).is_none());
    assert!(lifecycle.take_node_execution_records().is_none());
    let transport = Arc::new(NodeExecutionTransport {
        original: part,
        read: Mutex::new(Some(FinalNodeExecutionInfoRead::Available(telemetry))),
        requested: Default::default(),
    });
    start.activation.policy.retain_diagnostics = true;
    start
        .plan
        .headers
        .get_mut(&part)
        .unwrap()
        .has_runtime_filter = true;
    let mut next = later_ref.0;
    let records = DiagnosticReads::new(
        &start,
        Some((split_ref, profile.clone())),
        transport.clone(),
        Arc::new(ManualClock::new()),
        &mut next,
    );
    let sources = records.sources.clone();
    let fact = records
        .read_node(
            action(17),
            request(17),
            part,
            MonotonicInstant::from_origin(Duration::from_secs(1)),
        )
        .await;
    assert!(
        matches!(fact,ExecutorFact::NodeExecutionInfoFinished{node_execution,request:r,result:Ok(value)} if node_execution==part&&r==request(17)&&value==later_ref)
    );
    assert_eq!(
        transport
            .requested
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    let Some(OriginalDiagnosticPayload::RuntimeFilter {
        telemetry: retained,
        ..
    }) = sources.payload(lookup(later_ref))
    else {
        panic!("expected selected diagnostic alias")
    };
    assert!(std::ptr::eq(retained.as_proto(), &original.0));
    assert!(sources.payload(lookup(earlier_ref)).is_none());
    assert!(
        !sources
            .node_execution_report(part, earlier_ref)
            .unwrap()
            .record(&retained)
    );
    assert_eq!(Arc::strong_count(&original), 3);
    sources.publication_complete();
    assert!(sources.payload(lookup(later_ref)).is_none());
    assert_eq!(Arc::strong_count(&original), 2);
    drop(retained);
    assert_eq!(Arc::strong_count(&original), 1);
    let selection = RuntimeFilterDiagnostic {
        complete: true,
        contributions: vec![(part.worker_process_id(), later_ref.0)],
    };
    let Some(RuntimeFilterTerminalRollupSnapshot::Available(rollup)) =
        sources.take_lifecycle_rollup(Some(&selection))
    else {
        panic!("the opt-in lifecycle projection no longer needs the canonical reply");
    };
    assert_eq!(rollup.participants.len(), 1);
    assert_eq!(
        rollup.participants[0].participant.process_id,
        part.worker_process_id()
    );
    assert_eq!(
        lifecycle.take_lifecycle_rollup(Some(&selection)),
        Some(RuntimeFilterTerminalRollupSnapshot::Available(rollup))
    );
    assert!(sources.take_lifecycle_rollup(Some(&selection)).is_none());
}

#[test]
fn lifecycle_rollup_is_detached_once_after_the_last_job() {
    let mut start = start();
    start.observe_lifecycle_diagnostics = true;
    let observation = OriginalAttemptObservation::new(start.activation.identity, false, true);
    let reads = DiagnosticReads::new(
        &start,
        None,
        Arc::new(TaskTransport(None)),
        Arc::new(ManualClock::new()),
        &mut NonZeroU64::new(3).unwrap(),
    );
    let selection = Arc::new(novarocks_coordination_types::RuntimeFilterDiagnostic {
        complete: true,
        contributions: Vec::new(),
    });
    observation.convergence_committed(
        start.activation.identity,
        true,
        true,
        Some(selection.clone()),
    );
    reads.detach_lifecycle(&observation);
    assert!(
        reads
            .sources
            .take_lifecycle_rollup(Some(&selection))
            .is_none()
    );
}

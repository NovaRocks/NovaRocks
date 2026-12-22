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

//! Immediate publication is idempotent and preserves the original typed failure.

use super::*;
use crate::task_execution::{
    diagnostics::tests::fixtures::{Graph, TaskTransport, action, request},
    profile_diagnostics::ProfileTaskDiagnostic,
    protocol_facts::AttemptProtocolFactsReceiver,
    statement::tests::fixtures::with_statement,
};
use novarocks_attempt::{
    effect::TaskSummaryPublication,
    input::DiagnosticRead,
    publication::{
        DiagnosticClosure, DiagnosticMissing, DiagnosticSources, DiagnosticTaskObservation,
        ProtocolPublication, ProtocolTaskChange, RuntimeFilterDiagnostic,
        SplitDiagnosticObservation,
    },
};
use novarocks_coordination_types::CounterObservation;
use novarocks_execution_types::{
    TaskExecutionCounters, TaskFinalCounters, TaskIdentity, TaskOutputFacts, TaskState, TaskStatus,
    TaskStatusVersion, TaskStopVersion,
};
use novarocks_query::api::PlanSeal;

fn fixture() -> (
    Publications,
    AttemptProtocolFactsReceiver,
    TaskIdentity,
    PlanSeal,
) {
    let Graph {
        publications,
        receiver,
        cut,
        plan,
        ..
    } = Graph::new(Arc::new(TaskTransport(None)), false);
    (publications, receiver, cut.root, plan)
}
fn batch(revision: u64, changes: Vec<ProtocolTaskChange>) -> Publication {
    Publication::ProtocolBatch(ProtocolPublication {
        owner_revision: revision,
        initial_membership: (revision == 0).then(|| std::sync::Arc::new(Default::default())),
        changes,
        selected_failure: None,
        root_success_sealed: false,
    })
}

#[test]
fn protocol_publication_preserves_actual_publish_and_noop_receipts() {
    let (mut record, mut receiver, root, plan) = fixture();
    let activation = record.activation;
    assert_eq!(
        record.apply(&batch(0, Vec::new())).unwrap(),
        PublicationApplied::ProtocolBatch { published: true }
    );
    let initial = receiver
        .take_changes(activation, root, plan)
        .unwrap()
        .unwrap();
    assert!(initial.is_initial());
    let initial_revision = initial.revision();
    assert_eq!(
        record.apply(&batch(0, Vec::new())).unwrap(),
        PublicationApplied::ProtocolBatch { published: false }
    );
    assert!(
        receiver
            .take_changes(activation, root, plan)
            .unwrap()
            .is_none()
    );

    let status = TaskStatus::try_new(
        root,
        TaskStatusVersion::new(1).unwrap(),
        TaskState::Running,
        None,
        TaskOutputFacts::default(),
    )
    .unwrap();
    assert_eq!(
        record
            .apply(&batch(
                1,
                vec![ProtocolTaskChange {
                    counters: None,
                    identity: root,
                    create_ownership_proven: false,
                    create_rejected: false,
                    status: Some(status.clone()),
                    first_writer_witness: None,
                }]
            ))
            .unwrap(),
        PublicationApplied::ProtocolBatch { published: true }
    );
    let delta = receiver
        .take_changes(activation, root, plan)
        .unwrap()
        .unwrap();
    assert!(!delta.is_initial());
    assert_eq!(delta.revision(), initial_revision + 1);
    assert_eq!(delta.tasks().len(), 1);
    assert_eq!(delta.tasks()[0].identity(), root);
    assert_eq!(delta.tasks()[0].status(), Some(&status));
    assert_eq!(
        record.apply(&batch(1, Vec::new())).unwrap(),
        PublicationApplied::ProtocolBatch { published: false }
    );
    assert!(
        receiver
            .take_changes(activation, root, plan)
            .unwrap()
            .is_none()
    );
}

#[test]
fn protocol_publication_preserves_typed_error_without_readmodel_mutation() {
    let (mut record, mut receiver, root, plan) = fixture();
    let activation = record.activation;
    record.apply(&batch(0, Vec::new())).unwrap();
    receiver
        .take_changes(activation, root, plan)
        .unwrap()
        .unwrap();
    // An unknown Task must be rejected by the original frozen slot author.
    let foreign = TaskIdentity::new(
        root.query_execution_id(),
        root.stage_id(),
        novarocks_execution_types::TaskId::new(u32::MAX).unwrap(),
        root.worker_process_id(),
    );
    let result = record.apply(&batch(
        1,
        vec![ProtocolTaskChange {
            counters: None,
            identity: foreign,
            create_ownership_proven: false,
            create_rejected: false,
            status: None,
            first_writer_witness: None,
        }],
    ));
    assert!(matches!(
        result,
        Err(PublicationError::Protocol(original)) if matches!(*original, TaskExecutionError::Schedule(_))
    ));
    assert!(
        receiver
            .take_changes(activation, root, plan)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        record.apply(&batch(1, Vec::new())).unwrap(),
        PublicationApplied::ProtocolBatch { published: true }
    );
    assert!(
        receiver
            .take_changes(activation, root, plan)
            .unwrap()
            .is_some()
    );
}

#[test]
fn final_info_publication_checks_original_profile_before_resolving_a_reference() {
    let (mut record, _, root, _) = fixture();
    let reference = novarocks_attempt::input::FinalTaskInfoRef::new(
        novarocks_coordination_types::AttemptRequestToken::new(std::num::NonZeroU64::MIN),
        root,
    );
    assert!(matches!(
        record.apply(&Publication::FinalTaskInfo(reference)),
        Err(PublicationError::MissingProfileObserver)
    ));
}

#[test]
fn writer_returns_the_exact_publication_action_and_rich_failure() {
    let (mut record, _, root, _) = fixture();
    let result = record.publish(action(34), &batch(0, Vec::new()));
    assert!(result.cause.is_none());
    assert!(matches!(result.fact,ExecutorFact::PublicationApplied {
        effect,result:Ok(PublicationApplied::ProtocolBatch{published:true})
    } if effect == action(34)));
    let reference = FinalTaskInfoRef::new(request(3), root);
    let result = record.publish(action(35), &Publication::FinalTaskInfo(reference));
    let Some((id, PublicationError::MissingProfileObserver)) = result.cause else {
        panic!("expected the original typed failure")
    };
    assert_eq!(id.0.get(), 35);
    assert!(matches!(result.fact,ExecutorFact::PublicationApplied {
        effect,result:Err(AttemptFailure::Host(HostProjectedFailure{original,kind:HostFailureKind::Execution,site:AttemptFailureSite::Attempt,..}))
    } if effect==action(35) && original==id));
}

fn selected(graph: &Graph, reference: FinalTaskInfoRef) -> DiagnosticPublication {
    DiagnosticPublication {
        ready: graph.cut,
        closure: DiagnosticClosure::FrontierSettled,
        sources: DiagnosticSources {
            selected_at: graph.cut.cut,
            split: SplitDiagnosticObservation::Absent,
            runtime_filters: RuntimeFilterDiagnostic {
                complete: true,
                contributions: Vec::new(),
            },
        },
        tasks: graph
            .start
            .plan
            .graph
            .tasks
            .values()
            .map(|task| {
                let row = if task.identity == reference.task() {
                    DiagnosticTaskObservation::Available(reference)
                } else {
                    DiagnosticTaskObservation::Missing(DiagnosticMissing::TaskNotTerminal)
                };
                (task.identity, row)
            })
            .collect(),
    }
}

#[tokio::test]
async fn stopped_counters_precede_task_summary_and_the_same_original_profile_row() {
    let graph = Graph::new(Arc::new(TaskTransport(None)), true);
    let root = graph.cut.root;
    let ready = ComputationReadyToken::from_runtime_cut(graph.cut);
    let read = graph
        .reads
        .read_task(action(1), request(2), root, TaskStopVersion::FIRST, None)
        .await;
    let ExecutorFact::DiagnosticsFinished {
        result: DiagnosticRead::Available(row),
        ..
    } = read
    else {
        panic!("expected the requested Task details")
    };
    let retained = graph.reads.information(row.reference, true).unwrap();
    let profile = selected(&graph, row.reference);
    let summary = Publication::TaskSummary(TaskSummaryPublication::Available {
        reference: row.reference,
        retain_for_profile: true,
    });
    let receipt = TaskFinalCounters::actual_stopped(
        root,
        TaskStopVersion::FIRST,
        TaskExecutionCounters::no_work(),
    );
    let mut record = graph.publications;
    let snapshot = with_statement(root, |writer| {
        record.protocol.bind_statement_execution(writer.clone());
        assert!(record.writer().is_some());
        assert_eq!(record.observation().activation(), ready.activation());
        assert!(
            matches!(record.apply(&summary),Err(PublicationError::Statement(StatementExecutionError::ConflictingFinalTaskInfo(task))) if task==root)
        );
        assert_eq!(
            record
                .apply(&Publication::Counter(CounterObservation::Stopped(receipt)))
                .unwrap(),
            PublicationApplied::Counter
        );
        assert_eq!(
            record.apply(&summary).unwrap(),
            PublicationApplied::TaskSummary
        );
        assert_eq!(
            record.apply(&summary).unwrap(),
            PublicationApplied::TaskSummary
        );
        record.register_computation_cut(ready).unwrap();
        record.register_computation_cut(ready).unwrap();
        let foreign = ComputationReadyToken::from_runtime_cut(
            novarocks_coordination_types::AttemptComputationCut {
                diagnostic_deadline: graph.cut.convergence_deadline,
                ..graph.cut
            },
        );
        assert!(matches!(
            record.register_computation_cut(foreign),
            Err(PublicationError::ForeignOriginalComputationCut)
        ));
        let job = record.prepare_profile(action(3), profile);
        let result = job.run();
        assert!(result.cause.is_none(), "{:?}", result.cause);
        assert!(
            matches!(result.fact,ExecutorFact::PublicationApplied {effect,result:Ok(PublicationApplied::Diagnostics)} if effect==action(3))
        );
    });
    assert_eq!(snapshot.counters.physical_written_bytes, Some(0));
    let published = graph.observer.unwrap().current(ready).unwrap().unwrap();
    assert!(published.tasks.iter().any(|(task, row)| *task == root
        && matches!(row,ProfileTaskDiagnostic::Available(info) if Arc::ptr_eq(info,&retained))));
    assert!(graph.reads.discard_information(row.reference).is_none());
}

#[test]
fn assembly_without_the_registered_cut_fails_before_resolving_a_task() {
    let graph = Graph::new(Arc::new(TaskTransport(None)), true);
    let profile = selected(&graph, FinalTaskInfoRef::new(request(1), graph.cut.root));
    let mut record = graph.publications;
    let result = record.prepare_profile(action(2), profile).run();
    assert!(matches!(
        result.cause,
        Some((_, PublicationError::MissingOriginalComputationCut))
    ));
    assert!(
        matches!(result.fact,ExecutorFact::PublicationApplied {effect,result: Err(AttemptFailure::Host(_))} if effect==action(2))
    );
    assert!(
        graph
            .observer
            .unwrap()
            .current(ComputationReadyToken::from_runtime_cut(graph.cut))
            .unwrap()
            .is_none()
    );
}

#[test]
fn unobserved_attempt_is_recorded_only_when_started() {
    let (mut record, _, root, _) = fixture();
    let snapshot = with_statement(root, |writer| {
        super::super::statement::close_unstarted(root.query_execution_id(), writer);
        record.unobserved = Some((writer.clone(), true));
        record.note_unobserved_attempt();
        record.note_unobserved_attempt();
        assert!(record.unobserved.is_none());
    });
    assert_eq!(snapshot.nodes, None);
}

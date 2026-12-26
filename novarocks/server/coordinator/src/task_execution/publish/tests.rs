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
    send::tests::action,
    statement::tests::fixtures::with_statement,
    tests::{start, unstarted_chain_graph},
};
use novarocks_attempt::publication::{ProtocolPublication, ProtocolTaskChange};
use novarocks_coordination::PlanSeal;
use novarocks_coordination_types::{AttemptComputationCut, CounterObservation, MonotonicInstant};
use novarocks_execution_types::{
    TaskExecutionCounters, TaskFinalCounters, TaskIdentity, TaskOutputFacts, TaskState, TaskStatus,
    TaskStatusVersion, TaskStopVersion, root_result::RootResultEnd,
};
use novarocks_physical_plan::PlanVersionId;

fn fixture() -> (
    Publications,
    AttemptProtocolFactsReceiver,
    TaskIdentity,
    PlanSeal,
) {
    let graph = unstarted_chain_graph();
    let root = graph.root_identity();
    let plan = PlanSeal::Version(PlanVersionId::try_new([192; 16]).unwrap());
    let (protocol, receiver) = AttemptProtocolFactsPublisher::for_graph(
        plan,
        &graph,
        &Default::default(),
        &Default::default(),
    )
    .unwrap();
    let activation = start().activation.identity;
    assert_eq!(activation.execution(), root.query_execution_id());
    let publications = Publications::new(
        OriginalAttemptObservation::new(activation),
        ManifestPublications {
            protocol,
            protocol_facts: None,
            unobserved_statement: None,
        },
        #[cfg(novarocks_dev_controls)]
        None,
        #[cfg(novarocks_dev_controls)]
        None,
    );
    (publications, receiver, root, plan)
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

/// The original frozen slot author must reject a Task it does not know.
fn unknown_task(root: TaskIdentity) -> Publication {
    let foreign = TaskIdentity::new(
        root.query_execution_id(),
        root.stage_id(),
        novarocks_execution_types::TaskId::new(u32::MAX).unwrap(),
        root.worker_process_id(),
    );
    batch(
        1,
        vec![ProtocolTaskChange {
            counters: None,
            identity: foreign,
            create_ownership_proven: false,
            create_rejected: false,
            status: None,
            first_writer_witness: None,
        }],
    )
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
    let result = record.apply(&unknown_task(root));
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
fn writer_returns_the_exact_publication_action_and_rich_failure() {
    let (mut record, _, root, _) = fixture();
    let result = record.publish(action(34), &batch(0, Vec::new()));
    assert!(result.cause.is_none());
    assert!(matches!(result.fact,ExecutorFact::PublicationApplied {
        effect,result:Ok(PublicationApplied::ProtocolBatch{published:true})
    } if effect == action(34)));
    let result = record.publish(action(35), &unknown_task(root));
    let Some((id, PublicationError::Protocol(original))) = result.cause else {
        panic!("expected the original typed failure")
    };
    assert!(matches!(*original, TaskExecutionError::Schedule(_)));
    assert_eq!(id.0.get(), 35);
    assert!(matches!(result.fact,ExecutorFact::PublicationApplied {
        effect,result:Err(AttemptFailure::Host(HostProjectedFailure{original,kind:HostFailureKind::Execution,site:AttemptFailureSite::Attempt,..}))
    } if effect==action(35) && original==id));
}

#[test]
fn stopped_counters_reach_the_statement_and_only_the_original_cut_registers() {
    let (mut record, _, root, _) = fixture();
    let cut = AttemptComputationCut {
        activation: record.activation,
        root,
        cut: MonotonicInstant::ORIGIN,
        convergence_deadline: MonotonicInstant::ORIGIN
            .saturating_add(std::time::Duration::from_secs(60)),
        end: RootResultEnd {
            sequence: NonZeroU64::MIN,
            output_rows: 0,
        },
    };
    let ready = ComputationReadyToken::from_runtime_cut(cut);
    let receipt = TaskFinalCounters::actual_stopped(
        root,
        TaskStopVersion::FIRST,
        TaskExecutionCounters::no_work(),
    );
    let snapshot = with_statement(root, |writer| {
        record.protocol.bind_statement_execution(writer.clone());
        assert!(record.writer().is_some());
        for _ in 0..2 {
            assert_eq!(
                record
                    .apply(&Publication::Counter(CounterObservation::Stopped(receipt)))
                    .unwrap(),
                PublicationApplied::Counter
            );
        }
        record.register_computation_cut(ready).unwrap();
        record.register_computation_cut(ready).unwrap();
        let foreign = ComputationReadyToken::from_runtime_cut(AttemptComputationCut {
            end: RootResultEnd {
                output_rows: 1,
                ..cut.end
            },
            ..cut
        });
        assert!(matches!(
            record.register_computation_cut(foreign),
            Err(PublicationError::ForeignOriginalComputationCut)
        ));
    });
    assert_eq!(snapshot.counters.physical_written_bytes, Some(0));
}

#[test]
fn unobserved_attempt_is_recorded_only_when_started() {
    let (mut record, _, root, _) = fixture();
    let snapshot = with_statement(root, |writer| {
        novarocks_coordination::runtime::statement::close_unstarted(
            root.query_execution_id(),
            writer,
        );
        record.unobserved = Some((writer.clone(), true));
        record.note_unobserved_attempt();
        record.note_unobserved_attempt();
        assert!(record.unobserved.is_none());
    });
    assert_eq!(snapshot.nodes, None);
}

use novarocks_coordination::protocol_facts::AttemptProtocolFactsReceiver;

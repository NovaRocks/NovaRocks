// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! A publication cut owns the accepted revision until the original apply returns.

use super::*;
use crate::failure::AttemptFailure;
use crate::publication::protocol_cursor::{
    ProtocolPublicationCursor, PublicationApplyDisposition, PublicationProgress,
};
use novarocks_coordination_types::AttemptActionId;
use novarocks_execution_types::{
    AbortCause, CancelReason, TaskOutputFacts, TaskStatusVersion, TaskWriterFacts,
};
use std::num::NonZeroU64;

fn fixture() -> (QueryTaskExecution, ProtocolPublicationCursor) {
    let execution = crate::test_support::execution_with_strict_input();
    let cursor = ProtocolPublicationCursor::new(execution.graph(), Default::default()).unwrap();
    (execution, cursor)
}
fn effect(n: u64) -> AttemptActionId {
    AttemptActionId::new(NonZeroU64::new(n).unwrap())
}
fn status(execution: &QueryTaskExecution, id: u32, version: u64) -> TaskStatus {
    TaskStatus::try_new_with_installed(
        execution
            .graph()
            .task(TaskId::new(id).unwrap())
            .unwrap()
            .identity(),
        TaskStatusVersion::new(version).unwrap(),
        TaskState::Running,
        None,
        TaskOutputFacts::new(false),
        true,
    )
    .unwrap()
}
fn accept(execution: &mut QueryTaskExecution, status: &TaskStatus) {
    execution
        .apply_published(status, &mut StatusReport::default())
        .unwrap();
}
fn finish(cursor: &mut ProtocolPublicationCursor, execution: &QueryTaskExecution, id: u64) {
    assert_eq!(
        cursor.advance(execution).unwrap(),
        PublicationProgress::Ready
    );
    assert!(cursor.take_ready(effect(id)).is_some());
    assert_eq!(
        cursor.applied(effect(id), Ok(true)),
        PublicationApplyDisposition::Applied { published: true }
    );
}
#[test]
fn initial_empty_binding_publishes_once_and_seal_only_change_still_publishes() {
    use crate::publication::ProtocolMembership;
    use novarocks_result_types::PerKind;

    let (mut execution, _) = fixture();
    let writer = status(&execution, 2, 1).identity();
    let delete_source = status(&execution, 3, 1).identity();
    let membership = ProtocolMembership {
        writers: [writer].into(),
        summary_sources: PerKind {
            write_counts: Some([writer].into()),
            delete_verification: Some([delete_source].into()),
        },
    };
    let mut cursor = ProtocolPublicationCursor::new(execution.graph(), membership).unwrap();
    assert!(cursor.select(&mut execution, false).unwrap());
    assert!(!cursor.permits_protocol_turn());
    assert_eq!(
        cursor.advance(&execution).unwrap(),
        PublicationProgress::Ready
    );
    let batch = cursor.take_ready(effect(1)).unwrap();
    assert!(batch.changes.is_empty());
    assert_eq!(batch.owner_revision, 0);
    let membership = batch.initial_membership.unwrap();
    assert_eq!(membership.writers, [writer].into());
    assert_eq!(
        membership.summary_sources.write_counts,
        Some([writer].into())
    );
    assert_eq!(
        membership.summary_sources.delete_verification,
        Some([delete_source].into())
    );
    assert!(!cursor.permits_protocol_turn());
    assert_eq!(
        cursor.applied(effect(1), Ok(false)),
        PublicationApplyDisposition::Applied { published: false }
    );
    assert!(cursor.permits_protocol_turn());
    assert!(!cursor.select(&mut execution, false).unwrap());
    assert!(cursor.select(&mut execution, true).unwrap());
    assert!(cursor.ready().unwrap().root_success_sealed);
    assert!(cursor.ready().unwrap().initial_membership.is_none());
    finish(&mut cursor, &execution, 2);
    assert!(!cursor.select(&mut execution, true).unwrap());
}
#[test]
fn dirty_root_is_transferred_and_each_original_task_is_charged_in_task_id_order() {
    let (mut execution, mut cursor) = fixture();
    for id in [3, 1, 2] {
        let observed = status(&execution, id, 2);
        accept(&mut execution, &observed);
    }
    let revision = execution.accepted_protocol_revision();
    assert!(cursor.select(&mut execution, false).unwrap());
    assert!(execution.accepted_protocol_task_changes().is_empty());
    assert_eq!(
        cursor.advance(&execution).unwrap(),
        PublicationProgress::Ready
    );
    assert!(!cursor.permits_protocol_turn());
    let batch = cursor.ready().unwrap();

    assert_eq!(batch.owner_revision, revision);
    assert_eq!(
        batch
            .changes
            .iter()
            .map(|row| row.identity.task_id().get())
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    let pointer = batch.changes.as_ptr();
    let capacity = batch.changes.capacity();
    // Repeated Source-credit Full is represented by leaving the value owned.
    // It never clears the cut, emits a copy or schedules another primary turn.
    for _ in 0..100 {
        assert_eq!(
            cursor.advance(&execution).unwrap(),
            PublicationProgress::Ready
        );
        assert_eq!(cursor.ready().unwrap().changes.as_ptr(), pointer);
        assert_eq!(cursor.ready().unwrap().changes.capacity(), capacity);
    }
    let batch = cursor.take_ready(effect(10)).unwrap();

    assert_eq!(batch.changes.as_ptr(), pointer);
    assert_eq!(batch.changes.capacity(), capacity);
    assert!(cursor.take_ready(effect(11)).is_none());
    assert_eq!(
        cursor.advance(&execution).unwrap(),
        PublicationProgress::AwaitingApply
    );
    assert_eq!(
        cursor.applied(effect(11), Ok(true)),
        PublicationApplyDisposition::Stale
    );
    assert!(!cursor.permits_protocol_turn());
    assert_eq!(
        cursor.applied(effect(10), Ok(true)),
        PublicationApplyDisposition::Applied { published: true }
    );
    assert!(cursor.permits_protocol_turn());
}
#[test]
fn later_primary_change_is_rejected_without_destroying_or_replacing_the_old_cut() {
    let (mut execution, mut cursor) = fixture();
    let first = status(&execution, 1, 2);
    accept(&mut execution, &first);
    let second = status(&execution, 2, 2);
    accept(&mut execution, &second);
    cursor.select(&mut execution, false).unwrap();
    // This intentionally violates the future Core's primary selection gate.
    // The component detects the mixed revision rather than publishing it.
    let later = status(&execution, 2, 3);
    accept(&mut execution, &later);
    assert!(cursor.advance(&execution).is_err());
    assert!(cursor.ready().is_none());
    assert!(!cursor.permits_protocol_turn());
    assert_eq!(execution.accepted_protocol_task_changes().len(), 1);
    assert!(cursor.select(&mut execution, false).is_err());
}
#[test]
fn accepted_first_writer_survives_later_status_without_writer_in_the_same_batch() {
    let (mut execution, mut cursor) = fixture();
    let first = status(&execution, 2, 2)
        .with_writer(TaskWriterFacts::empty().with_prepared_write_entries(7));
    accept(&mut execution, &first);
    let current = status(&execution, 2, 3);
    accept(&mut execution, &current);
    cursor.select(&mut execution, false).unwrap();
    cursor.advance(&execution).unwrap();
    let row = &cursor.ready().unwrap().changes[0];
    assert_eq!(row.status.as_ref(), Some(&current));
    assert_eq!(row.first_writer_witness.as_ref(), Some(&first));
}
#[test]
fn failure_only_refinement_and_seal_are_selected_before_later_cleanup_changes() {
    let (mut execution, mut cursor) = fixture();
    finish_initial(&mut execution, &mut cursor);
    let identity = execution.graph().root_identity();
    execution
        .latch_accepted_task_failure(
            identity,
            TerminationDetail::Aborted(AbortCause::PeerTaskFailed),
        )
        .unwrap();
    assert!(execution.accepted_protocol_task_changes().is_empty());
    assert!(cursor.select(&mut execution, true).unwrap());
    let selected = cursor.ready().unwrap().selected_failure.clone().unwrap();
    assert_eq!(selected.identity(), identity);
    assert!(cursor.ready().unwrap().root_success_sealed);
    let batch = cursor.take_ready(effect(2)).unwrap();
    assert_eq!(
        cursor.applied(effect(2), Ok(true)),
        PublicationApplyDisposition::Applied { published: true }
    );
    // After actual apply resumes the original turn, a later cleanup cause
    // cannot rewrite the earlier immutable payload or its accepted seal.
    execution
        .latch_accepted_task_failure(
            identity,
            TerminationDetail::Canceled(CancelReason::UpstreamNoLongerNeeded),
        )
        .unwrap();
    assert_eq!(batch.selected_failure.as_ref(), Some(&selected));
    assert!(batch.root_success_sealed);
    assert!(cursor.select(&mut execution, true).unwrap());
    assert!(cursor.ready().unwrap().changes.is_empty());
    assert_ne!(
        cursor.ready().unwrap().selected_failure.as_ref(),
        Some(&selected)
    );
}
fn finish_initial(execution: &mut QueryTaskExecution, cursor: &mut ProtocolPublicationCursor) {
    cursor.select(execution, false).unwrap();
    finish(cursor, execution, 1);
}
#[test]
fn actual_apply_failure_blocks_the_old_round_tail_and_cannot_be_overwritten_by_late_success() {
    let (mut execution, mut cursor) = fixture();
    cursor.select(&mut execution, false).unwrap();
    cursor.take_ready(effect(1)).unwrap();
    let failure = AttemptFailure::TaskProtocol(Box::new(TaskExecutionError::UnknownOperation));
    assert_eq!(
        cursor.applied(effect(1), Err(failure.clone())),
        PublicationApplyDisposition::Failed(failure)
    );
    assert!(cursor.failed());
    assert!(!cursor.permits_protocol_turn());
    assert_eq!(
        cursor.advance(&execution).unwrap(),
        PublicationProgress::Failed
    );
    assert_eq!(
        cursor.applied(effect(1), Ok(true)),
        PublicationApplyDisposition::Stale
    );
    assert!(!cursor.permits_protocol_turn());
    assert!(cursor.select(&mut execution, false).is_err());
}

#[test]
fn task_status_replay_cannot_move_the_applied_status_backwards() {
    let (mut execution, mut publication) = fixture();
    finish_initial(&mut execution, &mut publication);
    let current = status(&execution, 1, 2);
    accept(&mut execution, &current);
    publication.select(&mut execution, false).unwrap();
    finish(&mut publication, &execution, 2);
    let identity = current.identity();
    let held = execution
        .task_by_identity_ref(identity)
        .unwrap()
        .status()
        .cloned();
    assert_eq!(
        held.as_ref().map(TaskStatus::version),
        Some(TaskStatusVersion::new(2).unwrap())
    );
    for observed in [status(&execution, 1, 1), current] {
        let mut report = StatusReport::default();
        execution.apply_published(&observed, &mut report).unwrap();
        assert_eq!(report.accepted, 0);
        assert_eq!(report.ignored, 1);
        assert_eq!(
            execution.task_by_identity_ref(identity).unwrap().status(),
            held.as_ref()
        );
        assert!(execution.accepted_protocol_task_changes().is_empty());
        assert!(
            !publication.select(&mut execution, false).unwrap(),
            "an old or identical observation cannot republish a Task fact"
        );
    }
}

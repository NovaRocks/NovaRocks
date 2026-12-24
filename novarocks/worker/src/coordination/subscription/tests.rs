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

use super::*;
use crate::coordination::{message::Inbox, reply::ReplySlot};
use novarocks_execution_types::{
    AttemptId, OperationOutcome, QueryExecutionId, QueryId, StageId, TaskExecutionCounters,
    TaskFinalCounters, TaskId, TaskIdentity, TaskStatus, TaskStopVersion,
};
use novarocks_worker_decisions::{
    node_execution::RequestResult, observation::CoveredObservationFrame,
};

fn fixture() -> (Inbox, Subscriptions, TaskIdentity) {
    let node = NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(44, 55), AttemptId::new(1).unwrap()).unwrap(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let task = TaskIdentity::new(
        node.query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        node.worker_process_id(),
    );
    let inbox = Inbox::default();
    let subscriptions = Subscriptions::new(
        node,
        ObservationProjection {
            max_frame_bytes: NonZeroUsize::new(64).unwrap(),
            fact_bytes: |_| Ok(32),
        },
        inbox.sender.clone(),
    );
    (inbox, subscriptions, task)
}

fn counters(task: TaskIdentity) -> CoveredObservationFact {
    CoveredObservationFact::FinalCounters(TaskFinalCounters::actual_stopped(
        task,
        TaskStopVersion::new(1).unwrap(),
        TaskExecutionCounters::no_work(),
    ))
}

fn accept(frame: WorkerObservationFrameDelivery) -> CoveredObservationBookmark {
    frame
        .delivered()
        .unwrap_or_else(|(error, _)| panic!("unexpected delivery error: {error}"))
}

#[tokio::test]
async fn reconnect_only_resends_keys_after_the_applied_prefix_and_an_old_end_cannot_remove_it() {
    let (mut inbox, mut subscriptions, task) = fixture();
    let status = CoveredObservationFact::Status(TaskStatus::created(task));
    assert_eq!(subscriptions.publish(status.clone()).unwrap(), 1);
    let mut old = subscriptions.open(1, 0).unwrap();
    let first = old.next().await.unwrap();
    assert_eq!(
        first.selected().frame,
        CoveredObservationFrame::CatchUp(status)
    );
    assert_eq!(accept(first).covered_prefix, 0);
    let boundary = old.next().await.unwrap();
    assert_eq!(
        boundary.selected().frame,
        CoveredObservationFrame::CatchUpComplete { initial_cut: 1 }
    );
    assert_eq!(accept(boundary).covered_prefix, 1);
    assert_eq!(subscriptions.publish(counters(task)).unwrap(), 2);
    let held = old.next().await.unwrap();
    assert_eq!(
        held.selected().frame,
        CoveredObservationFrame::Live {
            revision: 2,
            fact: counters(task)
        }
    );
    assert!(matches!(
        old.next().await,
        Err(WorkerObservationError::FrameOutstanding)
    ));
    let bookmark = old.bookmark().unwrap();
    assert_eq!((bookmark.covered_prefix, bookmark.source_cut), (1, 2));

    let old_id = old.id();
    let mut active = subscriptions.open(2, bookmark.covered_prefix).unwrap();
    std::thread::spawn(move || old.end()).join().unwrap();
    inbox.mark_batch();
    let Some(NodeMessage::Subscription(StreamEvent::End(id))) = inbox.next_in_batch() else {
        panic!("missing stream end")
    };
    assert_eq!(id, old_id);
    assert!(!subscriptions.end(id));
    assert!(inbox.next_in_batch().is_none());
    assert!(matches!(
        held.delivered(),
        Err((
            WorkerObservationError::SourceRejected(CoveredSubscriptionError::WrongDelivery),
            _
        ))
    ));
    let missing = active.next().await.unwrap();
    assert_eq!(
        missing.selected().frame,
        CoveredObservationFrame::CatchUp(counters(task))
    );
    assert_eq!(accept(missing).covered_prefix, 1);
    let boundary = active.next().await.unwrap();
    assert_eq!(
        boundary.selected().frame,
        CoveredObservationFrame::CatchUpComplete { initial_cut: 2 }
    );
    assert_eq!(accept(boundary).covered_prefix, 2);
    assert_eq!(active.bookmark().unwrap().generation, 2);
}

#[tokio::test]
async fn a_dropped_frame_remains_selected_and_bad_resume_cannot_replace_the_active_stream() {
    let (_inbox, mut subscriptions, task) = fixture();
    let mut stream = subscriptions.open(7, 0).unwrap();
    let selected = stream.next().await.unwrap().selected().clone();
    let same = stream.next().await.unwrap();
    assert_eq!(same.selected(), &selected);
    accept(same);
    for (generation, resume, expected) in [
        (7, 0, CoveredSubscriptionError::InvalidGeneration),
        (8, 1, CoveredSubscriptionError::FutureResumeRevision),
    ] {
        let Err(error) = subscriptions.open(generation, resume) else {
            panic!("invalid subscription installed")
        };
        assert_eq!(error.kind(), WorkerObservationErrorKind::SourceRejected);
        assert_eq!(error.source_refusal(), Some(&expected));
    }
    assert_eq!(stream.bookmark().unwrap().generation, 7);
    assert!(subscriptions.publish(counters(task)).is_ok());
    assert_eq!(accept(stream.next().await.unwrap()).covered_prefix, 1);
    assert!(subscriptions.end(stream.id()));
    assert!(matches!(
        stream.next().await,
        Err(WorkerObservationError::NodeExecutionRemoved)
    ));
}

#[tokio::test]
async fn initial_poll_waits_for_intake_then_live_publication_and_failure_wake_the_reader() {
    let (_inbox, mut subscriptions, task) = fixture();
    let (reply, wait) = ReplySlot::pair();
    let mut stream = WorkerObservationStream::pending(wait);
    assert!(futures::poll!(std::pin::pin!(stream.next())).is_pending());
    assert!(reply.commit(subscriptions.open(1, 0)).is_ok());
    assert_eq!(accept(stream.next().await.unwrap()).covered_prefix, 0);

    let receiver = tokio::spawn(async move {
        let next = stream.next().await.unwrap();
        (stream, accept(next))
    });
    tokio::task::yield_now().await;
    assert!(!receiver.is_finished());
    subscriptions.publish(counters(task)).unwrap();
    let (mut stream, bookmark) = receiver.await.unwrap();
    assert_eq!(bookmark.covered_prefix, 1);
    let waiting = tokio::spawn(async move { stream.next().await });
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished());
    subscriptions.owner_failed();
    assert!(matches!(
        waiting.await.unwrap(),
        Err(WorkerObservationError::OwnerFailed)
    ));
}

#[tokio::test]
async fn intake_rejection_preserves_the_original_reply_classification() {
    let (reply, wait) = ReplySlot::pair();
    let mut stream = WorkerObservationStream::pending(wait);
    let refused = Arc::new(WorkerNodeExecutionReplyBody::Verdict(
        RequestResult::Outcome(OperationOutcome::OperationTimedOut),
    ));
    assert!(
        reply
            .commit(Err(WorkerObservationError::IntakeRejected(refused.clone())))
            .is_ok()
    );
    let Err(error) = stream.next().await else {
        panic!("rejected stream yielded a frame")
    };
    assert_eq!(error.intake_reply(), Some(refused.as_ref()));
    assert_eq!(error.kind(), WorkerObservationErrorKind::IntakeRejected);
    assert!(error.source_refusal().is_none());
}

#[test]
fn source_identity_and_frame_budget_are_verified_before_the_revision_advances() {
    let (_inbox, mut subscriptions, original) = fixture();
    let (_, _, other) = fixture();
    assert!(matches!(
        subscriptions.publish(counters(other)),
        Err(PublicationError::Source(
            CoveredSubscriptionError::MismatchedNodeExecution
        ))
    ));
    subscriptions.projection.fact_bytes = |_| Ok(65);
    assert!(matches!(
        subscriptions.publish(counters(original)),
        Err(PublicationError::Source(
            CoveredSubscriptionError::FrameTooLarge {
                bytes: 65,
                limit: 64
            }
        ))
    ));
    subscriptions.projection.fact_bytes = |_| Err(ObservationProjectionError::InvalidFact);
    assert!(matches!(
        subscriptions.publish(counters(original)),
        Err(PublicationError::Projection(
            ObservationProjectionError::InvalidFact
        ))
    ));
    subscriptions.projection.fact_bytes = |_| Ok(64);
    assert_eq!(subscriptions.publish(counters(original)).unwrap(), 1);
    assert_eq!(subscriptions.publish(counters(original)).unwrap(), 1);
}

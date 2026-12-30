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

use super::fixtures::*;
use novarocks_worker_decisions::observation::{
    CoveredObservationFact, CoveredSubscriptionError, ObservationSource, SubscriptionId,
};
#[test]
fn replacing_a_stream_moves_only_the_current_bookmark() {
    let mut source = ObservationSource::new(node_execution(), 1024);
    let (a, b) = (SubscriptionId(1), SubscriptionId(2));
    source.begin_covered_subscription(a, 1, 0).unwrap();
    let old = source.select_next(a).unwrap().unwrap();
    source.begin_covered_subscription(b, 2, 0).unwrap();
    assert_eq!(
        source.begin_covered_subscription(a, 1, 0),
        Err(CoveredSubscriptionError::InvalidGeneration)
    );
    assert!(!source.unsubscribe(a));
    assert!(source.note_delivered(a, old.delivery_id).is_err());
    assert!(source.bookmark(a).is_none());
    for n in [1, 2] {
        source
            .publish(CoveredObservationFact::Status(status(n)), 100)
            .unwrap();
    }
    let current = source.bookmark(b).unwrap();
    assert_eq!(current.source_cut, 2);
    assert_eq!(current.covered_prefix, 0);
    assert!(source.unsubscribe(b));
}
#[test]
fn a_skipped_version_and_a_full_reconnect_both_deliver_the_latest_diagnostics() {
    use novarocks_execution_types::{TaskDiagnostics, UnixMillis};
    use novarocks_worker_decisions::observation::CoveredObservationFrame;
    let observed = |version, start| {
        CoveredObservationFact::Status(status(version).with_diagnostics(TaskDiagnostics {
            first_start_at: Some(UnixMillis(start)),
            ..Default::default()
        }))
    };
    let mut source = ObservationSource::new(node_execution(), 1024);
    source.publish(observed(1, 10), 100).unwrap();
    source.publish(observed(2, 20), 100).unwrap();
    for generation in [1, 2] {
        let id = SubscriptionId(generation);
        source
            .begin_covered_subscription(id, generation, 0)
            .unwrap();
        let first = source.select_next(id).unwrap().unwrap();
        assert_eq!(
            first.frame,
            CoveredObservationFrame::CatchUp(observed(2, 20))
        );
    }
}
#[test]
fn counters_are_immutable_across_redelivery_and_have_their_own_revision() {
    use novarocks_execution_types::{TaskExecutionCounters, TaskFinalCounters, TaskStopVersion};
    let mut source = ObservationSource::new(node_execution(), 1024);
    let stop = |version| {
        CoveredObservationFact::FinalCounters(TaskFinalCounters::actual_stopped(
            task(1),
            TaskStopVersion::new(version).unwrap(),
            TaskExecutionCounters::default(),
        ))
    };
    assert_eq!(source.publish(stop(1), 100).unwrap(), 1);
    assert_eq!(source.publish(stop(1), 100).unwrap(), 1);
    assert_eq!(
        source.publish(stop(2), 100),
        Err(CoveredSubscriptionError::SourceRegression)
    );
    assert_eq!(
        source
            .publish(CoveredObservationFact::Status(status(1)), 100)
            .unwrap(),
        2
    );
    assert_eq!(source.status_tasks(), 1);
}

mod sequences {
    use crate::fixtures::*;

    use novarocks_execution_types::{TaskOutputFacts, TaskState, TaskStatus, TaskStatusVersion};
    use novarocks_worker_decisions::observation::{
        CoveredObservationFact, CoveredObservationFrame, CoveredSubscriptionError,
        ObservationSource, SubscriptionId,
    };

    #[test]
    fn covered_selection_is_not_delivery_and_a_newer_selected_key_remains_owed() {
        let mut source = ObservationSource::new(node_execution(), 1024);
        let id = SubscriptionId(1);
        source
            .publish(CoveredObservationFact::Status(status(1)), 100)
            .unwrap();
        source.begin_covered_subscription(id, 9, 0).unwrap();
        let initial = source.select_next(id).unwrap().unwrap();
        assert_eq!(source.bookmark(id).unwrap().covered_prefix, 0);
        assert_eq!(source.select_next(id).unwrap().unwrap(), initial);
        source.note_delivered(id, initial.delivery_id).unwrap();
        let complete = source.select_next(id).unwrap().unwrap();
        assert!(matches!(
            complete.frame,
            CoveredObservationFrame::CatchUpComplete { initial_cut: 1 }
        ));
        assert_eq!(
            source
                .note_delivered(id, complete.delivery_id)
                .unwrap()
                .covered_prefix,
            1
        );
        source
            .publish(CoveredObservationFact::Status(status(2)), 100)
            .unwrap();
        let selected = source.select_next(id).unwrap().unwrap();
        source
            .publish(CoveredObservationFact::Status(status(3)), 100)
            .unwrap();
        assert_eq!(source.bookmark(id).unwrap().covered_prefix, 1);
        assert_eq!(
            source
                .note_delivered(id, selected.delivery_id)
                .unwrap()
                .covered_prefix,
            2
        );
        let next = source.select_next(id).unwrap().unwrap();
        assert!(matches!(
            next.frame,
            CoveredObservationFrame::Live { revision: 3, .. }
        ));
        assert_eq!(
            source
                .note_delivered(id, next.delivery_id)
                .unwrap()
                .covered_prefix,
            3
        );
        assert_eq!(
            source.publish(CoveredObservationFact::Status(status(2)), 100),
            Err(CoveredSubscriptionError::SourceRegression)
        );
    }
    #[test]
    fn catchup_preserves_the_moving_initial_key_before_fanout_visits_it() {
        let mut source = ObservationSource::new(node_execution(), 1024);
        source
            .publish(CoveredObservationFact::Status(status(1)), 100)
            .unwrap();
        let id = SubscriptionId(7);
        assert_eq!(source.begin_covered_subscription(id, 1, 0).unwrap(), 1);

        source
            .publish(CoveredObservationFact::Status(status(2)), 100)
            .unwrap();
        assert_eq!(source.bookmark(id).unwrap().source_cut, 2);
        let first = source.select_next(id).unwrap().unwrap();
        assert_eq!(
            first.frame,
            CoveredObservationFrame::CatchUp(CoveredObservationFact::Status(status(2)))
        );
        assert_eq!(
            source
                .note_delivered(id, first.delivery_id)
                .unwrap()
                .covered_prefix,
            0
        );
        let complete = source.select_next(id).unwrap().unwrap();
        assert_eq!(
            complete.frame,
            CoveredObservationFrame::CatchUpComplete { initial_cut: 1 }
        );
        assert_eq!(
            source
                .note_delivered(id, complete.delivery_id)
                .unwrap()
                .covered_prefix,
            2
        );
        assert!(source.select_next(id).unwrap().is_none());
    }
    #[test]
    fn reconnect_recovers_selected_fact_and_later_keys_wait_for_live_delivery() {
        let mut source = ObservationSource::new(node_execution(), 1024);
        let first = SubscriptionId(1);
        source.begin_covered_subscription(first, 1, 0).unwrap();
        let complete = source.select_next(first).unwrap().unwrap();
        source.note_delivered(first, complete.delivery_id).unwrap();
        source
            .publish(CoveredObservationFact::Status(status(1)), 100)
            .unwrap();
        let selected = source.select_next(first).unwrap().unwrap();
        assert!(matches!(
            selected.frame,
            CoveredObservationFrame::Live { revision: 1, .. }
        ));
        let resume = source.bookmark(first).unwrap().covered_prefix;
        assert_eq!(resume, 0);
        assert!(source.unsubscribe(first));

        let second = SubscriptionId(2);
        assert_eq!(
            source
                .begin_covered_subscription(second, 2, resume)
                .unwrap(),
            1
        );
        for n in 2..=4 {
            let fact = TaskStatus::try_new(
                task(n),
                TaskStatusVersion::new(1).unwrap(),
                TaskState::Planned,
                None,
                TaskOutputFacts::new(false),
            )
            .unwrap();
            source
                .publish(CoveredObservationFact::Status(fact), 100)
                .unwrap();
        }
        let retry = source.select_next(second).unwrap().unwrap();
        assert_eq!(
            retry.frame,
            CoveredObservationFrame::CatchUp(CoveredObservationFact::Status(status(1)))
        );
        source.note_delivered(second, retry.delivery_id).unwrap();
        let boundary = source.select_next(second).unwrap().unwrap();
        assert_eq!(
            boundary.frame,
            CoveredObservationFrame::CatchUpComplete { initial_cut: 1 }
        );
        let bookmark = source.note_delivered(second, boundary.delivery_id).unwrap();
        assert_eq!(
            (
                bookmark.generation,
                bookmark.covered_prefix,
                bookmark.source_cut
            ),
            (2, 1, 4)
        );
        assert!(matches!(
            source.select_next(second).unwrap().unwrap().frame,
            CoveredObservationFrame::Live { revision: 2, .. }
        ));
    }
    #[test]
    fn covered_reconnect_replays_only_keys_changed_after_the_applied_prefix() {
        use novarocks_execution_types::{TaskFinalCounters, TaskStopVersion};
        let mut source = ObservationSource::new(node_execution(), 1024);
        let convergence = TaskFinalCounters::actual_stopped(
            task(1),
            TaskStopVersion::FIRST,
            novarocks_execution_types::TaskExecutionCounters::default(),
        );
        for fact in [
            CoveredObservationFact::Status(status(1)),
            CoveredObservationFact::FinalCounters(convergence),
            CoveredObservationFact::FinalCounters(TaskFinalCounters::actual_stopped(
                task(2),
                TaskStopVersion::FIRST,
                novarocks_execution_types::TaskExecutionCounters::default(),
            )),
            CoveredObservationFact::Status(status(2)),
            CoveredObservationFact::Status(status(3)),
        ] {
            source.publish(fact, 100).unwrap();
        }
        let id = SubscriptionId(1);
        assert_eq!(source.begin_covered_subscription(id, 2, 3).unwrap(), 5);
        assert_eq!(source.bookmark(id).unwrap().covered_prefix, 3);
        let next = source.select_next(id).unwrap().unwrap();
        assert_eq!(
            next.frame,
            CoveredObservationFrame::CatchUp(CoveredObservationFact::Status(status(3)))
        );
        assert_eq!(
            source
                .note_delivered(id, next.delivery_id)
                .unwrap()
                .covered_prefix,
            3
        );
        let complete = source.select_next(id).unwrap().unwrap();
        assert_eq!(
            complete.frame,
            CoveredObservationFrame::CatchUpComplete { initial_cut: 5 }
        );
        assert_eq!(
            source
                .note_delivered(id, complete.delivery_id)
                .unwrap()
                .covered_prefix,
            5
        );
        assert!(source.select_next(id).unwrap().is_none());

        let future = SubscriptionId(2);
        assert_eq!(
            source.begin_covered_subscription(future, 3, 6),
            Err(CoveredSubscriptionError::FutureResumeRevision)
        );
        assert!(
            source.bookmark(future).is_none(),
            "future resume must not add a subscriber"
        );
    }
}

#[test]
fn reconnect_catches_up_the_latest_complete_queue_set_after_skipping_versions() {
    use novarocks_execution_types::{
        PlanNodeId, SplitProgress, TaskOutputFacts, TaskState, TaskStatus, TaskStatusVersion,
    };
    use novarocks_worker_decisions::observation::CoveredObservationFrame;
    let mut source = ObservationSource::new(node_execution(), 1024);
    let mut latest = None;
    for version in 2..=4 {
        let snapshot = TaskStatus::try_new(
            status(1).identity(),
            TaskStatusVersion::new(version).unwrap(),
            TaskState::Running,
            None,
            TaskOutputFacts::new(false),
        )
        .unwrap()
        .with_split_progress(
            vec![SplitProgress {
                plan_node_id: PlanNodeId::new(1).unwrap(),
                received_through: Some(2),
                dequeued_through: Some(version - 2),
                queued_items: 4 - version,
                queued_bytes: 8 * (4 - version),
                window_bytes: 64,
                closed: version == 4,
            }]
            .into(),
        );
        latest = Some(CoveredObservationFact::Status(snapshot));
        source.publish(latest.clone().unwrap(), 200).unwrap();
    }
    let id = SubscriptionId(2);
    source.begin_covered_subscription(id, 2, 1).unwrap();
    let delivery = source.select_next(id).unwrap().unwrap();
    assert_eq!(
        delivery.frame,
        CoveredObservationFrame::CatchUp(latest.unwrap())
    );
    source.note_delivered(id, delivery.delivery_id).unwrap();
}

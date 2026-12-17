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

use super::fixtures::{participation, status};
use novarocks_worker_decisions::observation::{
    CoveredObservationFact, CoveredSubscriptionError, ObservationSource, SubscriptionId,
};

#[test]
fn publication_does_not_advance_a_subscriber_cut_before_bounded_fanout_visits_it() {
    let mut source = ObservationSource::new(participation(), 1024);
    let a = SubscriptionId(1);
    let b = SubscriptionId(2);
    for id in [a, b] {
        source.begin_covered_subscription(id, 1, 0).unwrap();
        while !source.continue_subscribe(id, 1).unwrap().complete {}
        let complete = source.select_next(id).unwrap().unwrap();
        source.note_delivered(id, complete.delivery_id).unwrap();
    }
    source
        .publish(CoveredObservationFact::Status(status(1)), 100)
        .unwrap();
    assert_eq!(
        source.publish(CoveredObservationFact::Status(status(2)), 100),
        Err(CoveredSubscriptionError::PublicationPending)
    );
    assert_eq!(
        source.continue_publication(1),
        novarocks_worker_decisions::observation::ObservationProgress {
            work: 1,
            complete: false
        }
    );
    assert_eq!(source.bookmark(a).unwrap().source_cut, 1);
    assert_eq!(source.bookmark(b).unwrap().source_cut, 0);
    assert!(source.continue_publication(1).complete);
    assert_eq!(source.bookmark(b).unwrap().source_cut, 1);
}

#[test]
fn retiring_subscriber_keeps_its_identity_until_incremental_cleanup_exits() {
    let mut source = ObservationSource::new(participation(), 1024);
    source
        .publish(CoveredObservationFact::Status(status(1)), 100)
        .unwrap();
    assert!(source.continue_publication(1).complete);
    let id = SubscriptionId(1);
    source.begin_covered_subscription(id, 1, 0).unwrap();
    assert!(source.continue_subscribe(id, 1).unwrap().complete);
    assert!(source.unsubscribe(id));
    assert!(source.bookmark(id).is_none());
    assert_eq!(
        source.begin_covered_subscription(id, 2, 0),
        Err(CoveredSubscriptionError::DuplicateSubscription)
    );
    let other = SubscriptionId(2);
    assert_eq!(source.begin_covered_subscription(other, 2, 0), Ok(1));
    assert!(source.continue_subscribe(other, 1).unwrap().complete);
    let original = source.select_next(other).unwrap().unwrap();
    loop {
        let progress = source.continue_unsubscribe(id, 1).unwrap();
        assert_eq!(progress.work, 1);
        if progress.complete {
            break;
        }
    }
    assert_eq!(source.begin_covered_subscription(id, 3, 1), Ok(1));
    assert_eq!(
        source.begin_covered_subscription(other, 3, 1),
        Err(CoveredSubscriptionError::DuplicateSubscription)
    );
    source.note_delivered(other, original.delivery_id).unwrap();
    assert_eq!(source.bookmark(other).unwrap().source_cut, 1);
}

#[test]
fn reconnect_catches_up_the_latest_complete_queue_set_after_skipping_versions() {
    use novarocks_execution_types::{
        PlanNodeId, SplitProgress, TaskOutputFacts, TaskState, TaskStatus, TaskStatusVersion,
    };
    use novarocks_worker_decisions::observation::CoveredObservationFrame;
    let mut source = ObservationSource::new(participation(), 1024);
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
        assert!(source.continue_publication(1).complete);
    }
    let id = SubscriptionId(2);
    source.begin_covered_subscription(id, 2, 1).unwrap();
    while !source.continue_subscribe(id, 1).unwrap().complete {}
    let delivery = source.select_next(id).unwrap().unwrap();
    assert_eq!(
        delivery.frame,
        CoveredObservationFrame::CatchUp(latest.unwrap())
    );
    source.note_delivered(id, delivery.delivery_id).unwrap();
}

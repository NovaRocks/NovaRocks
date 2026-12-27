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

use novarocks_coordination::protocol_facts::testing::*;
use novarocks_coordination_types::SelectedTaskTermination;
use novarocks_execution_types::{
    AbortCause, TaskOutputFacts, TaskState, TaskStatus, TaskStatusVersion, TerminationDetail,
};
#[test]
fn statistics_observer_keeps_complete_frontier_and_original_success_rules() {
    use crate::query_execution::statistics::completion::StatisticsProtocolTracker;
    use novarocks_execution_types::CancelReason;
    let (mut publisher, mut receiver) = pair(&[]);
    publisher.bind_for_test(activation(1)).unwrap();
    publisher
        .publish_updates(1, vec![update(1, status(1, 2))], None, false)
        .unwrap();
    let initial = take(&mut receiver);
    let mut tracker = StatisticsProtocolTracker::from_initial(&initial).unwrap();
    assert!(!tracker.all_terminal());
    assert!(!tracker.all_success_compatible());
    let canceling = TaskStatus::try_new(
        identity(2),
        TaskStatusVersion::new(2).unwrap(),
        TaskState::Canceling,
        Some(TerminationDetail::Canceled(
            CancelReason::UpstreamNoLongerNeeded,
        )),
        TaskOutputFacts::default(),
    )
    .unwrap();
    publisher
        .publish_updates(
            2,
            vec![update(2, canceling), update(3, status(3, 2))],
            None,
            false,
        )
        .unwrap();
    tracker.observe(&take(&mut receiver)).unwrap();
    assert!(!tracker.all_terminal());
    let cancelled = TaskStatus::try_new(
        identity(2),
        TaskStatusVersion::new(3).unwrap(),
        TaskState::Canceled,
        Some(TerminationDetail::Canceled(
            CancelReason::UpstreamNoLongerNeeded,
        )),
        TaskOutputFacts::default(),
    )
    .unwrap();
    publisher
        .publish_updates(3, vec![update(2, cancelled)], None, false)
        .unwrap();
    let compatible = take(&mut receiver);
    tracker.observe(&compatible).unwrap();
    tracker.observe(&compatible).unwrap();
    assert!(tracker.all_terminal());
    assert!(tracker.all_success_compatible());
    assert!(tracker.observe(&initial).is_err());
    let failure = SelectedTaskTermination::new(
        identity(3),
        TerminationDetail::Aborted(AbortCause::QueryFailed),
    );
    publisher
        .publish_updates(4, vec![], Some(&failure), false)
        .unwrap();
    tracker.observe(&take(&mut receiver)).unwrap();
    assert!(tracker.all_terminal());
    assert!(!tracker.all_success_compatible());
    assert_eq!(tracker.selected_failure(), Some(&failure));
    let (mut foreign, mut foreign_receiver) = pair(&[]);
    foreign.bind_for_test(activation(1)).unwrap();
    foreign.publish_updates(0, vec![], None, false).unwrap();
    assert!(tracker.observe(&take(&mut foreign_receiver)).is_err());
}

#[test]
fn statistics_incompatible_terminal_tasks_refuse_without_a_selected_failure() {
    use crate::query_execution::statistics::completion::StatisticsProtocolTracker;
    use novarocks_execution_types::{SafeDetail, TaskFailure};

    for termination in [
        TerminationDetail::Aborted(AbortCause::QueryFailed),
        TerminationDetail::Failed(TaskFailure::new(
            novarocks_execution_types::failure::FailureFact::new(
                novarocks_execution_types::failure::FailureClass::Resource,
                novarocks_execution_types::failure::FailureReason::new(
                    std::num::NonZeroU16::new(u16::MAX).unwrap(),
                    std::num::NonZeroU16::new(5).unwrap(),
                ),
            ),
            SafeDetail::new("memory pool exhausted").unwrap(),
        )),
    ] {
        let (mut publisher, mut receiver) = pair(&[]);
        publisher.bind_for_test(activation(1)).unwrap();
        publisher
            .publish_updates(
                1,
                vec![
                    update(1, status(1, 2)),
                    update(2, running(2, 2)),
                    update(3, status(3, 2)),
                ],
                None,
                false,
            )
            .unwrap();
        let mut tracker = StatisticsProtocolTracker::from_initial(&take(&mut receiver)).unwrap();
        assert!(!tracker.all_terminal());
        assert!(!tracker.all_success_compatible());

        let state = match &termination {
            TerminationDetail::Aborted(_) => TaskState::Aborted,
            TerminationDetail::Failed(_) => TaskState::Failed,
            _ => unreachable!("only incompatible terminal cases"),
        };
        let terminal = TaskStatus::try_new(
            identity(2),
            TaskStatusVersion::new(3).unwrap(),
            state,
            Some(termination.clone()),
            TaskOutputFacts::default(),
        )
        .unwrap();
        publisher
            .publish_updates(2, vec![update(2, terminal)], None, false)
            .unwrap();
        let terminal = take(&mut receiver);
        assert_eq!(terminal.tasks().len(), 1);
        assert_eq!(terminal.tasks()[0].identity(), identity(2));
        assert_eq!(
            terminal.tasks()[0].status().unwrap().termination(),
            Some(&termination),
        );
        tracker.observe(&terminal).unwrap();
        assert!(tracker.all_terminal());
        assert_eq!(tracker.selected_failure(), None);
        assert!(!tracker.all_success_compatible());
    }
}

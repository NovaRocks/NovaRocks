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

//! Original RF cursor and error distinctions at the pure attempt owner.
//! Feedback-admission replies below are passive external facts, not FA I/O proof.

use super::*;
use crate::error::TaskExecutionError;
use crate::graph::TaskGraph;
use novarocks_execution_types::TaskId;

fn same_backend_tasks() -> (QueryTaskExecution, TaskIdentity, TaskIdentity) {
    let (mut frozen, _) = crate::test_support::frozen_graph_with_strict_input(false);
    let first = frozen.tasks[&TaskId::new(1).unwrap()].identity;
    let original = frozen.tasks[&TaskId::new(2).unwrap()].identity;
    let second = TaskIdentity::new(
        original.query_execution_id(),
        original.stage_id(),
        original.task_id(),
        first.worker_process_id(),
    );
    let node_execution = frozen.tasks[&first.task_id()].node_execution;
    let node = frozen.tasks.get_mut(&second.task_id()).unwrap();
    node.identity = second;
    node.node_execution = node_execution;
    for tasks in frozen.stages.values_mut() {
        for task in tasks.iter_mut() {
            if *task == original {
                *task = second;
            }
        }
    }
    for edge in frozen.edges.values_mut() {
        for task in edge
            .producers
            .iter_mut()
            .chain(edge.destinations.iter_mut())
        {
            if *task == original {
                *task = second;
            }
        }
    }
    let execution =
        crate::test_support::execution_with_graph(TaskGraph::from_frozen(frozen).unwrap());
    (execution, first, second)
}

#[test]
fn original_two_tasks_on_one_backend_keep_independent_feedback_cursors() {
    let (mut execution, first, second) = same_backend_tasks();
    assert_eq!(first.worker_process_id(), second.worker_process_id());
    assert_ne!(first, second);
    let source = PayloadRef(key(11));
    execution.bind_dynamic_feedback(Some(source), TaskUpdateRetryPolicy::default());
    assert!(matches!(advance(&mut execution, true, 1),
        Some(EffectBody::StartPump { pump, kind: PumpKind::DynamicFilters }) if pump == source));
    assert!(
        advance(&mut execution, true, 2).is_none(),
        "no advertisement means no fetch"
    );
    let mut reads = Vec::new();
    for (task, read_id, admit_id, idle_id, payload) in [
        (first, 3, 4, 5, PayloadRef(key(41))),
        (second, 7, 8, 9, PayloadRef(key(42))),
    ] {
        advertise(&mut execution, task, 2, 1);
        let Some(EffectBody::ReadDynamicFilters {
            task: actual,
            request,
            advertised,
            acknowledged,
            ..
        }) = advance(&mut execution, true, read_id)
        else {
            panic!("each original Task at the same version owes its own read");
        };
        assert_eq!(
            (actual, request, advertised, acknowledged),
            (task, token(read_id), version(1), None)
        );
        reads.push((actual, acknowledged));
        assert!(
            execution
                .observe_dynamic_read(
                    request,
                    task,
                    DynamicFilterRead::Available {
                        version: version(1),
                        feedback: payload,
                    }
                )
                .is_none()
        );
        assert!(matches!(advance(&mut execution, true, admit_id),
            Some(EffectBody::AdmitDynamicFilterFeedback { request: r, task: t, version: v, feedback })
                if r == request && t == task && v == version(1) && feedback == payload));
        assert!(
            execution
                .observe_dynamic_admission(request, task, Ok(()))
                .is_none()
        );
        assert!(advance(&mut execution, true, idle_id).is_none());
        advertise(&mut execution, task, 3, 1);
        assert!(
            advance(&mut execution, true, idle_id + 1).is_none(),
            "the same Task advertisement is not read twice"
        );
    }
    assert_eq!(reads, [(first, None), (second, None)]);
    assert_eq!(
        execution.dynamic_feedback.cursors[&first].settled,
        Some(version(1))
    );
    assert_eq!(
        execution.dynamic_feedback.cursors[&second].settled,
        Some(version(1))
    );
}

#[test]
fn empty_read_with_an_outstanding_advertisement_is_a_protocol_failure() {
    let mut execution = execution_with_strict_input();
    let task = execution.graph().root_identity();
    execution.bind_dynamic_feedback(Some(PayloadRef(key(1))), TaskUpdateRetryPolicy::default());
    advertise(&mut execution, task, 2, 4);
    assert!(matches!(
        advance(&mut execution, true, 1),
        Some(EffectBody::StartPump { .. })
    ));
    assert!(matches!(advance(&mut execution, true, 2),
        Some(EffectBody::ReadDynamicFilters { task: actual, request, advertised, acknowledged: None, .. })
            if actual == task && request == token(2) && advertised == version(4)));
    assert!(matches!(
        execution.observe_dynamic_read(token(2), task, DynamicFilterRead::Empty),
        Some(AttemptFailure::TaskProtocol(_))
    ));
    assert_eq!(execution.dynamic_feedback.cursors[&task].settled, None);
    assert!(execution.dynamic_feedback_deadline().is_none());
}

#[test]
fn unavailable_read_retries_on_time_and_preserves_exact_refusal() {
    let mut execution = execution_with_strict_input();
    let task = execution.graph().root_identity();
    execution.bind_dynamic_feedback(Some(PayloadRef(key(1))), TaskUpdateRetryPolicy::default());
    advertise(&mut execution, task, 2, 1);
    assert!(matches!(
        advance(&mut execution, true, 1),
        Some(EffectBody::StartPump { .. })
    ));
    let Some(EffectBody::ReadDynamicFilters {
        operation: first,
        request,
        task: actual,
        acknowledged,
        ..
    }) = advance(&mut execution, true, 2)
    else {
        panic!("the advertised original Task must be fetched");
    };
    assert_eq!((actual, request, acknowledged), (task, token(2), None));
    assert!(
        execution
            .observe_dynamic_read(
                request,
                task,
                DynamicFilterRead::Unavailable(HostFailureRef(key(91)))
            )
            .is_none()
    );
    assert!(
        advance(&mut execution, true, 3).is_none(),
        "the retry must honor its backoff"
    );
    let due = execution.dynamic_feedback_deadline().unwrap();
    execution.set_now(due).unwrap();
    let Some(EffectBody::ReadDynamicFilters {
        operation: retry,
        request,
        task: actual,
        advertised,
        acknowledged,
    }) = advance(&mut execution, true, 4)
    else {
        panic!("the original lost read must retry at its deadline");
    };
    assert_ne!(retry, first);
    assert_eq!(
        (actual, request, advertised, acknowledged),
        (task, token(4), version(1), None)
    );
    let original = AttemptFailure::TaskProtocol(Box::new(TaskExecutionError::Schedule(format!(
        "dynamic filter read for task {task} was refused: not observable"
    ))));
    assert_eq!(
        execution.observe_dynamic_read(request, task, DynamicFilterRead::Refused(original.clone())),
        Some(original)
    );
    assert_eq!(execution.dynamic_feedback.cursors[&task].settled, None);
}

#[test]
fn original_undeclared_feedback_source_emits_no_owner_or_read() {
    let mut execution = execution_with_strict_input();
    let task = execution.graph().root_identity();
    assert!(execution.dynamic_feedback.source.is_none());
    advertise(&mut execution, task, 2, 1);
    for n in 1..=3 {
        assert!(advance(&mut execution, true, n).is_none());
        assert!(!execution.has_dynamic_feedback_work(true));
    }
}

#[test]
fn newer_advertisements_do_not_bypass_backoff_and_success_resets_it() {
    use std::time::Duration;
    let (mut execution, task, _) = same_backend_tasks();
    let policy = TaskUpdateRetryPolicy::try_new(
        Duration::from_secs(1),
        Duration::from_millis(2),
        Duration::from_millis(3),
    )
    .unwrap();
    execution.bind_dynamic_feedback(Some(PayloadRef(key(11))), policy);
    advertise(&mut execution, task, 2, 1);
    advance(&mut execution, true, 1).unwrap();
    for (i, delay) in [(2, 2), (3, 3), (4, 3)] {
        let Some(EffectBody::ReadDynamicFilters {
            request,
            advertised,
            ..
        }) = advance(&mut execution, true, i)
        else {
            panic!("missing due read")
        };
        assert_eq!(advertised, version(i - 1));
        assert!(
            execution
                .observe_dynamic_read(
                    request,
                    task,
                    DynamicFilterRead::Unavailable(HostFailureRef(key(i)))
                )
                .is_none()
        );
        let due = execution.now.saturating_add(Duration::from_millis(delay));
        advertise(&mut execution, task, i + 1, i);
        assert_eq!(execution.dynamic_feedback_deadline(), Some(due));
        assert!(advance(&mut execution, true, 77).is_none());
        execution.set_now(due).unwrap();
    }
    let Some(EffectBody::ReadDynamicFilters { request, .. }) = advance(&mut execution, true, 5)
    else {
        panic!("missing read")
    };
    assert!(
        execution
            .observe_dynamic_read(
                request,
                task,
                DynamicFilterRead::Available {
                    version: version(4),
                    feedback: PayloadRef(key(51))
                }
            )
            .is_none()
    );
    assert!(matches!(
        advance(&mut execution, true, 6),
        Some(EffectBody::AdmitDynamicFilterFeedback { .. })
    ));
    assert!(
        execution
            .observe_dynamic_admission(request, task, Ok(()))
            .is_none()
    );
    advertise(&mut execution, task, 6, 5);
    assert!(
        matches!(advance(&mut execution,true,7),Some(EffectBody::ReadDynamicFilters{acknowledged:Some(v),..}) if v==version(4))
    );
    assert!(
        execution
            .observe_dynamic_read(
                token(7),
                task,
                DynamicFilterRead::Unavailable(HostFailureRef(key(7)))
            )
            .is_none()
    );
    assert_eq!(
        execution.dynamic_feedback_deadline(),
        Some(execution.now.saturating_add(policy.initial_backoff()))
    );
    assert!(matches!(
        advance(&mut execution, false, 8),
        Some(EffectBody::StopPump { .. })
    ));
    assert!(execution.dynamic_feedback_deadline().is_none());
}

#[test]
fn both_admissions_must_finish_before_shutdown_and_only_the_successful_one_advances() {
    let (mut execution, first, second) = same_backend_tasks();
    execution.bind_dynamic_feedback(Some(PayloadRef(key(11))), TaskUpdateRetryPolicy::default());
    assert!(matches!(
        advance(&mut execution, true, 1),
        Some(EffectBody::StartPump { .. })
    ));
    for (task, n) in [(first, 2), (second, 3)] {
        advertise(&mut execution, task, 2, 1);
        assert!(
            matches!(advance(&mut execution,true,n),Some(EffectBody::ReadDynamicFilters{task:actual,..}) if actual==task)
        );
    }
    for (task, n) in [(second, 3), (first, 2)] {
        let payload = PayloadRef(key(n + 10));
        assert!(
            execution
                .observe_dynamic_read(
                    token(n),
                    task,
                    DynamicFilterRead::Available {
                        version: version(1),
                        feedback: payload
                    }
                )
                .is_none()
        );
        assert!(
            matches!(advance(&mut execution,true,n+10),Some(EffectBody::AdmitDynamicFilterFeedback{task:actual,request,feedback,..}) if actual==task&&request==token(n)&&feedback==payload)
        );
    }
    assert!(advance(&mut execution, false, 20).is_none());
    assert!(
        execution
            .observe_dynamic_admission(token(2), first, Ok(()))
            .is_none()
    );
    assert!(advance(&mut execution, false, 21).is_none());
    let error = AttemptFailure::TaskProtocol(Box::new(TaskExecutionError::Schedule(
        "second domain refused".into(),
    )));
    assert_eq!(
        execution.observe_dynamic_admission(token(3), second, Err(error.clone())),
        Some(error)
    );
    assert_eq!(
        execution.dynamic_feedback.cursors[&first].settled,
        Some(version(1))
    );
    assert_eq!(execution.dynamic_feedback.cursors[&second].settled, None);
    assert!(matches!(
        advance(&mut execution, false, 22),
        Some(EffectBody::StopPump { .. })
    ));
}

#[test]
fn closing_drains_admission_and_discards_queued_retry_ready_and_late_reads() {
    let (mut execution, first, second) = same_backend_tasks();
    let sibling = |n| {
        TaskIdentity::new(
            first.query_execution_id(),
            first.stage_id(),
            TaskId::new(n).unwrap(),
            first.worker_process_id(),
        )
    };
    let third = sibling(3);
    let fourth = sibling(4);
    let policy = TaskUpdateRetryPolicy::default();
    execution.bind_dynamic_feedback(Some(PayloadRef(key(11))), policy);
    assert!(matches!(
        advance(&mut execution, true, 1),
        Some(EffectBody::StartPump { .. })
    ));
    for (task, id) in [(first, 2), (second, 3), (third, 4), (fourth, 5)] {
        execution.note_dynamic_advertisement(task, Some(version(1)));
        assert!(matches!(advance(&mut execution, true, id),
            Some(EffectBody::ReadDynamicFilters { task: actual, .. }) if actual == task));
    }
    let available = |id| DynamicFilterRead::Available {
        version: version(1),
        feedback: PayloadRef(key(id)),
    };
    assert!(
        execution
            .observe_dynamic_read(token(2), first, available(12))
            .is_none()
    );
    assert!(matches!(advance(&mut execution, true, 6),
        Some(EffectBody::AdmitDynamicFilterFeedback { task, .. }) if task == first));
    assert!(
        execution
            .observe_dynamic_read(token(3), second, available(13))
            .is_none()
    );
    assert!(
        execution
            .observe_dynamic_read(
                token(4),
                third,
                DynamicFilterRead::Unavailable(HostFailureRef(key(14)))
            )
            .is_none()
    );
    execution.now = execution.dynamic_feedback_deadline().unwrap();
    assert!(advance(&mut execution, false, 7).is_none());
    assert!(
        execution
            .observe_dynamic_admission(token(2), first, Ok(()))
            .is_none()
    );
    assert!(matches!(
        advance(&mut execution, false, 8),
        Some(EffectBody::StopPump { .. })
    ));
    assert!(
        execution
            .observe_dynamic_read(token(5), fourth, available(15))
            .is_none()
    );
    execution.note_dynamic_advertisement(third, Some(version(2)));
    assert!(execution.dynamic_feedback_deadline().is_none());
    assert!(advance(&mut execution, false, 9).is_none());
    assert!(execution.dynamic_feedback.cursors.is_empty());
}

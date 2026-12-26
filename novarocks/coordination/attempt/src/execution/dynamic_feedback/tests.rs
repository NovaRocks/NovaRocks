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

use super::*;
mod original_feedback;
use crate::{
    execution::StatusReport, failure::HostFailureRef, test_support::execution_with_strict_input,
};
use novarocks_execution_types::{
    DynamicFilterAdvertisement, TaskOutputFacts, TaskState, TaskStatus, TaskStatusVersion,
};
use std::num::NonZeroU64;

fn key(n: u64) -> NonZeroU64 {
    NonZeroU64::new(n).unwrap()
}
fn token(n: u64) -> AttemptRequestToken {
    AttemptRequestToken::new(key(n))
}
fn advance(execution: &mut QueryTaskExecution, running: bool, n: u64) -> Option<EffectBody> {
    execution
        .advance_dynamic_feedback(running, AttemptActionId::new(key(n)), token(n))
        .map(|effect| effect.body)
}
fn version(n: u64) -> DomainVersion {
    DomainVersion::new(n).unwrap()
}

fn advertise(
    execution: &mut QueryTaskExecution,
    task: TaskIdentity,
    status_version: u64,
    domain: u64,
) {
    let status = TaskStatus::try_new(
        task,
        TaskStatusVersion::new(status_version).unwrap(),
        TaskState::Running,
        None,
        TaskOutputFacts::default(),
    )
    .unwrap()
    .with_dynamic_filters(DynamicFilterAdvertisement::new(version(domain), 1));
    execution
        .apply_published(&status, &mut StatusReport::default())
        .unwrap();
}

#[test]
fn refused_filter_version_does_not_retry() {
    let mut execution = execution_with_strict_input();
    execution.bind_dynamic_feedback(Some(PayloadRef(key(1))), TaskUpdateRetryPolicy::default());
    let task = execution.graph().tasks().next().unwrap().identity();
    advertise(&mut execution, task, 2, 1);
    assert!(matches!(
        advance(&mut execution, true, 1),
        Some(EffectBody::StartPump { .. })
    ));
    let Some(EffectBody::ReadDynamicFilters { request, .. }) = advance(&mut execution, true, 2)
    else {
        panic!("original read")
    };
    let refusal = AttemptFailure::TaskProtocol(Box::new(TaskExecutionError::Schedule(
        "wire refusal".into(),
    )));
    assert!(
        execution
            .observe_dynamic_read(request, task, DynamicFilterRead::Refused(refusal))
            .is_some()
    );
    assert!(execution.dynamic_feedback_deadline().is_none());
    assert!(advance(&mut execution, true, 3).is_none());
}

#[test]
fn a_stalled_read_does_not_block_another_task_and_only_admission_advances_the_cursor() {
    let mut execution = execution_with_strict_input();
    let source = PayloadRef(key(1));
    execution.bind_dynamic_feedback(Some(source), TaskUpdateRetryPolicy::default());
    let (first, second) = {
        let mut tasks = execution.graph().tasks().map(|task| task.identity());
        (tasks.next().unwrap(), tasks.next().unwrap())
    };
    advertise(&mut execution, first, 2, 1);
    advertise(&mut execution, second, 2, 1);
    assert!(matches!(advance(&mut execution, true, 1),
        Some(EffectBody::StartPump { pump, kind: PumpKind::DynamicFilters }) if pump == source));
    let Some(EffectBody::ReadDynamicFilters {
        operation: first_operation,
        request,
        task,
        advertised,
        acknowledged,
    }) = advance(&mut execution, true, 2)
    else {
        panic!("original advertised read")
    };
    assert_eq!(
        (request, task, advertised, acknowledged),
        (token(2), first, version(1), None)
    );
    assert!(
        execution
            .observe_dynamic_read(token(100), first, DynamicFilterRead::Empty)
            .is_none()
    );
    assert!(matches!(advance(&mut execution, true, 3),
        Some(EffectBody::ReadDynamicFilters { task, request, .. }) if task == second && request == token(3)));
    assert!(
        execution
            .observe_dynamic_read(
                token(3),
                second,
                DynamicFilterRead::Available {
                    version: version(1),
                    feedback: PayloadRef(key(44))
                }
            )
            .is_none()
    );
    assert!(
        matches!(advance(&mut execution,true,4),Some(EffectBody::AdmitDynamicFilterFeedback{task,request,..}) if task==second && request==token(3))
    );
    assert!(
        execution
            .observe_dynamic_admission(token(3), second, Ok(()))
            .is_none()
    );
    assert_eq!(
        execution.dynamic_feedback.cursors[&second].settled,
        Some(version(1))
    );
    assert_eq!(execution.dynamic_feedback.cursors[&first].settled, None);
    assert!(
        execution
            .observe_dynamic_read(
                token(2),
                first,
                DynamicFilterRead::Unavailable(HostFailureRef(key(4)))
            )
            .is_none()
    );
    assert!(advance(&mut execution, true, 5).is_none());
    execution
        .set_now(execution.dynamic_feedback_deadline().unwrap())
        .unwrap();
    assert!(matches!(advance(&mut execution, true, 6),
        Some(EffectBody::ReadDynamicFilters { operation, task, request, advertised, acknowledged: None })
            if operation != first_operation && task == first && request == token(6) && advertised == version(1)));

    let payload = PayloadRef(key(42));
    assert!(
        execution
            .observe_dynamic_read(
                token(6),
                first,
                DynamicFilterRead::Available {
                    version: version(2),
                    feedback: payload
                }
            )
            .is_none()
    );
    advertise(&mut execution, first, 3, 3);
    assert!(matches!(advance(&mut execution, true, 7),
        Some(EffectBody::AdmitDynamicFilterFeedback { task, request, version: actual, feedback })
            if task == first && request == token(6) && actual == version(2) && feedback == payload));
    assert!(
        execution
            .observe_dynamic_admission(token(6), second, Ok(()))
            .is_none()
    );
    assert!(advance(&mut execution, true, 8).is_none());
    assert!(
        execution
            .observe_dynamic_admission(token(6), first, Ok(()))
            .is_none()
    );
    assert!(matches!(advance(&mut execution, true, 9),
        Some(EffectBody::ReadDynamicFilters { task, advertised, acknowledged: Some(acked), .. })
            if task == first && advertised == version(3) && acked == version(2)));
    assert!(matches!(execution.observe_dynamic_read(token(9), first,
        DynamicFilterRead::Available { version: version(2), feedback: payload }),
        Some(AttemptFailure::TaskProtocol(error)) if matches!(*error, TaskExecutionError::Schedule(ref detail) if detail.contains("below the advertised version"))));
}

#[test]
fn close_stops_new_feedback_but_waits_for_an_emitted_admission_result() {
    for emitted in [false, true] {
        let mut execution = execution_with_strict_input();
        let task = execution.graph().root_identity();
        let source = PayloadRef(key(1));
        execution.bind_dynamic_feedback(Some(source), TaskUpdateRetryPolicy::default());
        advertise(&mut execution, task, 2, 1);
        for n in [1, 2] {
            let effect = execution
                .advance_dynamic_feedback(true, AttemptActionId::new(key(n)), token(n))
                .unwrap();
            assert_eq!(effect.class, EffectClass::Settlement);
        }
        let available = DynamicFilterRead::Available {
            version: version(1),
            feedback: PayloadRef(key(3)),
        };
        if emitted {
            execution.observe_dynamic_read(token(2), task, available.clone());
            assert!(matches!(
                execution.advance_dynamic_feedback(true, AttemptActionId::new(key(3)), token(3)),
                Some(AttemptEffect {
                    body: EffectBody::AdmitDynamicFilterFeedback { .. },
                    class: EffectClass::Settlement,
                    ..
                })
            ));
            assert!(advance(&mut execution, false, 4).is_none());
            execution.observe_dynamic_admission(token(2), task, Ok(()));
        }
        assert!(matches!(advance(&mut execution, false, 5),
            Some(EffectBody::StopPump { pump }) if pump == source));
        assert!(
            execution
                .observe_dynamic_read(token(2), task, available)
                .is_none()
        );
        assert!(advance(&mut execution, false, 6).is_none());
        assert!(advance(&mut execution, true, 7).is_none());
    }
}

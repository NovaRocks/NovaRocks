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

//! Loss is provisional. A definite receipt error and a selected task failure retain different priorities.

use super::fixtures::*;
use novarocks_attempt::{
    failure::{
        AttemptFailure, AttemptFailureSite, HostFailureKind, HostFailureRef, HostProjectedFailure,
    },
    input::{ObservationEvent, ObservationFailure, ObservationFailureKind},
};
use novarocks_coordination_types::ExecutionFailureInput;
use novarocks_execution_types::{TaskId, TaskIdentity};

#[test]
fn task_failure_wins_against_exhausted_transport_in_either_order() {
    for loss_first in [true, false] {
        let mut script = Script::single();
        let failure = script.failed(script.root);
        let mut loss = failure.clone();
        loss.event = ObservationEvent::Failed(ObservationFailure {
            kind: ObservationFailureKind::ForeignProcess,
            cause: HostProjectedFailure {
                original: HostFailureRef(loss.generation),
                site: AttemptFailureSite::NodeExecution(loss.node_execution),
                kind: HostFailureKind::RpcTransport,
                class: novarocks_coordination_types::AttemptFailureClass::ExecutionFailure,
            },
        });
        let mut frames = [failure, loss];
        if loss_first {
            frames.reverse();
        }
        for frame in frames {
            script.frame(frame);
        }
        script.drive();
        let Some(Terminal::Failed(AttemptFailure::SelectedTask(selected))) = script.terminal()
        else {
            panic!("the accepted task failure must win: {:?}", script.ports);
        };
        assert_eq!(
            ExecutionFailureInput::from_selected_task(selected)
                .unwrap()
                .detail()
                .as_str(),
            "original task failure"
        );
    }
}

#[test]
fn foreign_task_in_the_same_batch_does_not_erase_the_accepted_failure() {
    for cancel in [false, true] {
        let mut script = Script::single();
        let root = script.root;
        let foreign = TaskIdentity::new(
            root.query_execution_id(),
            root.stage_id(),
            TaskId::new(u32::MAX).unwrap(),
            root.worker_process_id(),
        );
        script.frame(script.failed(root));
        script.frame(script.failed(foreign));
        if cancel {
            script.cancel();
        }
        script.drive();
        assert!(script.core.selected_task_failure_for_test().is_some());
        let Some(Terminal::Failed(AttemptFailure::TaskProtocol(error))) = script.terminal() else {
            panic!("invalid identity must remain decisive: {:?}", script.ports);
        };
        assert!(matches!(
            error.as_ref(),
            novarocks_attempt::error::TaskExecutionError::UnknownOperation
        ));
    }
}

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

//! Exercise the actual request classes and the single Task application
//! slot without a downstream consumer or a timer driving host progress.
use super::super::domain::task_input;
use crate::control_runtime::{
    actors::{
        WorkerAction,
        tests::{Fixture, operation, task},
    },
    process_control::rejected_ingress::task_update_class,
};
use novarocks_control_runtime_core::{identity::Tick, mailbox::InputClass};
use novarocks_execution_types::{
    CancelReason, ExchangeEdgeId, TaskDomainApplication, TaskDomainUpdate,
};
use novarocks_worker_decisions::{
    creation::{CreationCost, PayloadId},
    node_execution::{
        NodeExecutionCommand as Command, NodeExecutionEffect as Effect,
        NodeExecutionInput as Input, TaskShape,
    },
};

fn turn(f: &mut Fixture, command: Input, request: Option<u8>, class: InputClass) -> Vec<Effect> {
    let id = f.send(command, request.map(operation), class, 2);
    f.runtime.poll_one(Tick(1)).unwrap();
    f.drain(id)
        .into_iter()
        .filter_map(|action| match action {
            WorkerAction::NodeExecution(effect) => Some(effect),
            _ => None,
        })
        .collect()
}
#[test]
fn admitted_withdrawal_waits_for_the_original_application_while_stop_remains_reachable() {
    for stop in [false, true] {
        let mut f = Fixture::new();
        let producer = task(f.identity, 1);
        let edge = ExchangeEdgeId::new(1).unwrap();
        let member = (edge, task(f.identity, 2));
        turn(
            &mut f,
            Input::Request(Command::Create {
                task: producer,
                payload: PayloadId(1),
            }),
            Some(1),
            InputClass::Ordinary,
        );
        for input in [
            Input::BindTaskShape {
                task: producer,
                shape: TaskShape {
                    edges: [edge].into(),
                    destinations: [member].into(),
                },
            },
            Input::Loaded {
                task: producer,
                result: Ok(CreationCost {
                    input_retained_bytes: 1,
                    ingress_retained_bytes: 1,
                    structural_bytes: 1,
                }),
            },
            Input::InstalledTask {
                task: producer,
                split_progress: Default::default(),
                withdrawable_edges: [edge].into(),
            },
        ] {
            turn(&mut f, input, None, InputClass::Lifecycle);
        }
        let send = |f: &mut Fixture, number: u8, domain: TaskDomainUpdate| {
            turn(
                f,
                Input::Request(Command::UpdateTask {
                    task: producer,
                    payload: PayloadId(number.into()),
                    update: task_input(&domain),
                }),
                Some(number),
                task_update_class(&domain),
            )
        };
        let open = TaskDomainUpdate::OpenExchangeEdges { edges: vec![edge] };
        let close = TaskDomainUpdate::CloseExchangeDestination {
            destinations: vec![member],
        };
        let first = send(&mut f, 2, open.clone());
        let active = first
            .iter()
            .find_map(|effect| match effect {
                Effect::ApplyTaskDomain {
                    request, change, ..
                } if **change == task_input(&open) => Some(*request),
                _ => None,
            })
            .expect("the original host has one Apply");
        let waiting = send(&mut f, 3, close.clone());
        assert!(
            !waiting
                .iter()
                .any(|e| matches!(e, Effect::ApplyTaskDomain { .. }))
        );
        let next = waiting
            .iter()
            .find_map(|effect| match effect {
                Effect::WaitTaskDomain { request, .. } => Some(*request),
                _ => None,
            })
            .expect("admitted Control waits in the same FIFO");
        if stop {
            let effects = turn(
                &mut f,
                Input::Request(Command::Cancel {
                    task: producer,
                    reason: CancelReason::UpstreamNoLongerNeeded,
                }),
                Some(4),
                InputClass::Control,
            );
            assert!(
                effects
                    .iter()
                    .any(|e| matches!(e,Effect::StopTask{task,..} if *task==producer))
            );
        }
        let applied = |f: &mut Fixture, request| {
            turn(
                f,
                Input::TaskUpdateApplied {
                    task: producer,
                    request,
                    result: Ok(TaskDomainApplication::Applied),
                },
                None,
                InputClass::Lifecycle,
            )
        };
        let done = applied(&mut f, active);
        assert!(
            done.iter().any(
                |e| matches!(e,Effect::DomainRequestCompleted{request,..} if *request==active)
            )
        );
        if !stop {
            assert!(done.iter().any(|e|matches!(e,Effect::ApplyTaskDomain{request,change,..} if *request==next && **change==task_input(&close))));
            let retired = applied(&mut f, next);
            assert!(
                retired.iter().any(
                    |e| matches!(e,Effect::DomainRequestCompleted{request,..} if *request==next)
                )
            );
        }
        f.finish();
    }
}

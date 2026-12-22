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

//! Release preserves original Task update inspection while ordinary NodeExecution
//! domain admission refuses execution. Both retain actual raw disposal.

use super::*;
use novarocks_execution_types::{NodeExecutionState, ReleaseNodeExecution};

pub(super) fn release_original_context(
    scene: &Scenario<TaskResources>,
    node_execution: NodeExecutionRef,
    resources: &TaskResources,
) -> Result<crate::WorkerTaskControl, Failure> {
    let control = scene.task_control(node_execution);
    let deadline = MonotonicInstant::from_origin(Duration::from_secs(100));
    let release_operation = operation_number(58);
    let release = resources._async_runtime.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(5),
            control.release(
                ReleaseNodeExecution::new(release_operation, node_execution),
                deadline,
            ),
        )
        .await
    });
    let release = match release {
        Ok(Ok(crate::WorkerCloseDelivery::Hosted(delivery))) => delivery,
        original => {
            return Err(Box::new(("the original Release did not answer", original)));
        }
    };
    if release.operation() != release_operation
        || !matches!(release.body(),NodeExecutionReplyBody::NodeExecution(ack) if matches!(ack.outcome,novarocks_execution_types::OperationOutcome::Accepted) && ack.receipt.state()==NodeExecutionState::Releasing && ack.receipt.node_execution()==node_execution && ack.receipt.termination_cause().is_none())
    {
        return Err(Box::new((
            "original release did not close the participant",
            release,
        )));
    }
    drop(release);

    let replay = resources._async_runtime.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(5),
            control.release(
                ReleaseNodeExecution::new(operation_number(158), node_execution),
                deadline,
            ),
        )
        .await
    });
    let replay = match replay {
        Ok(Ok(crate::WorkerCloseDelivery::Hosted(delivery))) => delivery,
        original => return Err(Box::new(("the Release replay did not answer", original))),
    };
    if !matches!(replay.body(),NodeExecutionReplyBody::NodeExecution(ack) if matches!(ack.outcome,novarocks_execution_types::OperationOutcome::NodeExecutionTerminalReceipt) && ack.receipt.node_execution()==node_execution && ack.receipt.termination_cause().is_none())
    {
        return Err(Box::new((
            "release replay changed the original close",
            replay,
        )));
    }
    drop(replay);
    if !wait_until(|| {
        scene
            .node
            .ordinary_node_execution_admission_closed_for_test(node_execution)
            && scene.node.registered_requests_for_test() == 0
    }) {
        return Err(Box::new(
            "the real Release did not close ordinary admission with R0",
        ));
    }
    eprintln!(
        "actual closed NodeExecution update fixture: original Release Accepted, Releasing, ordinary_closed=true, requests=0"
    );
    Ok(control)
}

#[test]
fn real_node_released_context_update_keeps_original_terminal_reply_and_physical_disposal() {
    let mismatches = Arc::new(Mutex::new(Vec::<String>::new()));
    let recorded = mismatches.clone();
    let disposed = Arc::new(DisposalObservation::default());
    let observed = disposed.clone();
    let gate = Arc::new(PreparationGate::default());
    let held_drop = gate.clone();
    run_node_lifecycle_with_task(
        1,
        NodeClose::AlreadyReleased,
        compiled_task_geometry(),
        start_tasks,
        move |scene, node_execution, resources| {
            let _release = ReleasePreparationGate(held_drop.clone());
            let task = finish_original_task(scene, node_execution, resources)?;
            let control = release_original_context(scene, node_execution, resources)?;
            let deadline = MonotonicInstant::from_origin(Duration::from_secs(100));
            let operation = operation_number(59);
            let request =
                original_update(task, operation, observed.clone(), Some(held_drop.clone()));
            let (ingress_gate, ingress) = original_ingress();
            let reply = resources._async_runtime.block_on(async {
                tokio::time::timeout(
                    Duration::from_secs(5),
                    control.update_task(node_execution, request, deadline, ingress),
                )
                .await
            });
            let delivery = match reply {
                Ok(Ok(delivery)) => delivery,
                original => {
                    return Err(Box::new((
                        "the original released Task update did not reach Core inspection",
                        original,
                    )));
                }
            };
            record_original_terminal_reply(
                scene,
                &delivery,
                operation,
                deadline,
                OperationOutcome::NodeExecutionTerminalReceipt,
                &recorded,
            );
            drop(delivery);
            if !wait_until(|| held_drop.entered()) {
                return Err(Box::new(
                    "the original released Task update rich destructor did not enter",
                ));
            }
            if observed.drops.load(Ordering::SeqCst) != 0
                || observed.host_drops.load(Ordering::SeqCst) != 0
                || ingress_gate.available_permits() != 0
                || scene.node.registered_requests_for_test() != 1
            {
                recorded.lock().unwrap().push(
                    "the released Task update refunded its original rich raw, ingress or R before actual Drop".into(),
                );
            }
            held_drop.release();
            if !wait_until(|| {
                observed.drops.load(Ordering::SeqCst) == 1
                    && observed.host_drops.load(Ordering::SeqCst) == 1
                    && ingress_gate.available_permits() == 1
                    && scene.node.registered_requests_for_test() == 0
            }) {
                return Err(Box::new(
                    "the original released Task update did not physically dispose its raw and ingress",
                ));
            }
            Ok(None)
        },
        shutdown,
    );
    assert_eq!(disposed.drops.load(Ordering::SeqCst), 1);
    assert_eq!(disposed.host_drops.load(Ordering::SeqCst), 1);
    let mismatches = mismatches.lock().unwrap();
    assert!(mismatches.is_empty(), "{mismatches:?}");
}

struct OrdinaryWake(std::sync::mpsc::SyncSender<()>);
impl std::task::Wake for OrdinaryWake {
    fn wake(self: Arc<Self>) {
        let _ = self.0.try_send(());
    }
}

#[test]
fn real_node_closed_context_domain_refusal_physically_disposes_original_ingress() {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};
    let mismatches = Arc::new(Mutex::new(Vec::<String>::new()));
    let recorded = mismatches.clone();
    let disposed = Arc::new(DisposalObservation::default());
    let observed = disposed.clone();
    run_node_lifecycle_with_task(
        1,
        NodeClose::AlreadyReleased,
        compiled_task_geometry(),
        start_tasks,
        move |scene, node_execution, resources| {
            finish_original_task(scene, node_execution, resources)?;
            let control = release_original_context(scene, node_execution, resources)?;
            let deadline = MonotonicInstant::from_origin(Duration::from_secs(100));
            let operation = operation_number(60);
            let held_drop = Arc::new(PreparationGate::default());
            let _release = ReleasePreparationGate(held_drop.clone());
            let request = novarocks_execution_types::AdvanceNodeExecutionDomain::new(
                operation,
                node_execution,
                novarocks_execution_types::NodeExecutionDomainUpdate::SharedDynamicFilter {
                    version: DomainVersion::FIRST,
                    payload: Arc::new(OriginalDomainContent {
                        bytes: Some(vec![91; 64]),
                        observed: observed.clone(),
                        drop_gate: Some(held_drop.clone()),
                    }),
                },
            );
            let (ingress_gate, ingress) = original_ingress();
            let refusal = resources._async_runtime.block_on(async {
                tokio::time::timeout(
                    Duration::from_secs(5),
                    control.advance_node_execution_domain(request, deadline, ingress),
                )
                .await
            });
            let refusal = match refusal {
                Ok(Err(crate::WorkerRequestError::HandoffRefused(refusal))) => {
                    refusal.into_original_for_test()
                }
                original => {
                    return Err(Box::new((
                        "closed ordinary NodeExecution-domain update changed its refusal policy",
                        original,
                    )));
                }
            };
            let Some(retains_original) = scene.node.closed_node_execution_domain_refusal_for_test(
                node_execution,
                operation,
                &refusal,
            ) else {
                return Err(Box::new((
                    "closed NodeExecution-domain update lost its exact original refusal",
                    refusal,
                )));
            };
            // No RPC remains in flight. The original ordinary position is
            // still held by the real Root cleanup, not by the refusal.
            if !wait_until(|| held_drop.entered()) {
                return Err(Box::new(
                    "the rejected ingress did not start physical disposal",
                ));
            }
            assert!(!retains_original);
            assert_eq!(scene.node.registered_requests_for_test(), 0);
            assert_eq!(observed.drops.load(Ordering::SeqCst), 0);
            let (sender, receiver) = std::sync::mpsc::sync_channel(1);
            let wake = Waker::from(Arc::new(OrdinaryWake(sender)));
            let mut context = Context::from_waker(&wake);
            let mut next = Box::pin(ingress_gate.clone().acquire_owned());
            assert!(next.as_mut().poll(&mut context).is_pending());
            assert!(receiver.try_recv().is_err());
            held_drop.release();
            receiver
                .recv_timeout(Duration::from_secs(5))
                .map_err(|error| Box::new(error) as Failure)?;
            let Poll::Ready(Ok(ordinary)) = next.as_mut().poll(&mut context) else {
                return Err(Box::new(
                    "ordinary admission did not recover on the original cleanup wake",
                ));
            };
            assert_eq!(observed.host_drops.load(Ordering::SeqCst), 1);
            drop(ordinary);
            if !wait_until(|| {
                observed.drops.load(Ordering::SeqCst) == 1
                    && observed.host_drops.load(Ordering::SeqCst) == 1
                    && ingress_gate.available_permits() == 1
                    && scene.node.registered_requests_for_test() == 0
            }) {
                recorded.lock().unwrap().push(format!(
                    "closed NodeExecution-domain HandoffRefused retained original rich input/ingress without automatic disposal: retains_original={retains_original}",
                ));
            }
            scene
                .node
                .dispose_closed_node_execution_domain_refusal_for_test(
                    node_execution,
                    operation,
                    refusal,
                )
                .map_err(|original| Box::new(original) as Failure)?;
            if !wait_until(|| {
                observed.drops.load(Ordering::SeqCst) == 1
                    && observed.host_drops.load(Ordering::SeqCst) == 1
                    && ingress_gate.available_permits() == 1
                    && scene.node.registered_requests_for_test() == 0
            }) {
                return Err(Box::new(
                    "the exact refused NodeExecution-domain original did not physically clean up",
                ));
            }
            Ok(None)
        },
        shutdown,
    );
    assert_eq!(disposed.drops.load(Ordering::SeqCst), 1);
    assert_eq!(disposed.host_drops.load(Ordering::SeqCst), 1);
    let mismatches = mismatches.lock().unwrap();
    assert!(mismatches.is_empty(), "{mismatches:?}");
}

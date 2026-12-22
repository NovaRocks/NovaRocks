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

//! Original Worker retirement and covered observation under a full diagnostic queue.

use super::*;
use crate::{
    NodeExecutionLifecycleEvent, NodeExecutionLifecycleFact, NodeExecutionLifecycleObserver,
    WorkerObservationStream,
};
use novarocks_control_runtime::transaction::RuntimeError;

use novarocks_worker_decisions::{
    node_execution::{NodeExecutionAbortOrigin, TaskCloseIntent},
    observation::{CoveredObservationFact, CoveredObservationFrame},
};
use std::sync::mpsc::{self, Receiver, Sender, SyncSender, TryRecvError, TrySendError};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Submission {
    Queued,
    Full,
    Disconnected,
}
type Attempt = (NodeExecutionLifecycleEvent, Submission);

struct HeldObservationOutput {
    output: SyncSender<NodeExecutionLifecycleEvent>,
    attempts: Sender<Attempt>,
}

impl NodeExecutionLifecycleObserver for HeldObservationOutput {
    fn try_observe(&self, event: NodeExecutionLifecycleEvent) {
        let submission = match self.output.try_send(event) {
            Ok(()) => Submission::Queued,
            Err(TrySendError::Full(_)) => Submission::Full,
            Err(TrySendError::Disconnected(_)) => Submission::Disconnected,
        };
        let _ = self.attempts.send((event, submission));
    }
}

fn held_observation_output() -> (
    Arc<HeldObservationOutput>,
    Receiver<NodeExecutionLifecycleEvent>,
    Receiver<Attempt>,
) {
    let (output, held) = mpsc::sync_channel(1);
    let (attempts, observed) = mpsc::channel();
    (
        Arc::new(HeldObservationOutput { output, attempts }),
        held,
        observed,
    )
}

fn start_observed_tasks(
    root: &mut ProcessControlOwner,
    bundle: Option<bool>,
    observer: Arc<HeldObservationOutput>,
) -> Result<(TaskIoPorts, TaskResources), Failure> {
    let (mut ports, resources) = start_tasks_with_bundle(root, bundle)?;
    ports.protocol_events = Some(
        ports
            .protocol_events
            .take()
            .expect("the original Task observer is installed")
            .with_node_execution_observer(observer),
    );
    Ok((ports, resources))
}

fn next_frame(
    resources: &TaskResources,
    stream: &mut WorkerObservationStream,
    deadline: Instant,
) -> Result<CoveredObservationFrame, Failure> {
    let delivery = resources
        ._async_runtime
        .block_on(async { tokio::time::timeout_at(deadline.into(), stream.next()).await })
        .map_err(|error| Box::new(error) as Failure)?
        .map_err(|error| Box::new(error) as Failure)?;
    let frame = delivery.selected().frame.clone();
    delivery
        .delivered()
        .map_err(|(error, delivery)| Box::new((error, delivery)) as Failure)?;
    Ok(frame)
}

fn hold_output_across_local_expiry(
    scene: &Scenario<TaskResources>,
    node_execution: NodeExecutionRef,
    resources: &mut TaskResources,
    held_output: Receiver<NodeExecutionLifecycleEvent>,
    attempts: Receiver<Attempt>,
) -> Result<Option<HeldTaskDelivery>, Failure> {
    let task = compiled_root_task(node_execution);
    let bundle = resources
        .host
        .bundle
        .as_ref()
        .expect("the real preparation fixture");
    let _preparation_release = ReleasePreparationGate(bundle.prepare.clone());
    let _close_release = ReleaseTaskCloseGate(bundle.close.clone());
    bundle.close.arm(task);
    submit_compiled_root_create(scene, node_execution, task)?;
    if !wait_until(|| {
        bundle.prepare.entered() && scene.node.registered_requests_for_test() as u64 == 0
    }) {
        return Err(Box::new("the admitted Task's real preparation is not held"));
    }

    let scope = scene
        .node
        .original_node_execution_scope_for_test(node_execution)
        .expect("the exact original execution Scope");
    let original_scope_id = scope.snapshot().unwrap().id;
    scene.advance_to_client_timeout();
    let (expiry, result) = attempts
        .recv_timeout(Duration::from_secs(5))
        .map_err(|error| Box::new(error) as Failure)?;
    assert_eq!(expiry.node_execution, node_execution);
    assert_eq!(result, Submission::Queued);
    assert_eq!(expiry.fact, NodeExecutionLifecycleFact::LocalAbandoned);
    if !wait_until(|| {
        bundle.close.held().is_some() && scope.snapshot().is_ok_and(|scope| scope.stopped)
    }) {
        return Err(Box::new("the original Task close was not held before Stop"));
    }
    let (held_task, close_epoch, intent) = bundle.close.held().unwrap();
    assert_eq!(held_task, task);
    assert_eq!(expiry.close_epoch, close_epoch.get());
    assert_eq!(intent, TaskCloseIntent::Abort(AbortCause::Abandoned));
    let before_stop = scene
        .node
        .preparation_fixture_inventory(node_execution, task)
        .expect("the original preparing Task is still owned");
    assert_eq!(before_stop.scope.id, original_scope_id);
    assert!(before_stop.scope.stopped);
    assert!(!before_stop.stopped && !before_stop.body_exited);
    assert!(matches!(attempts.try_recv(), Err(TryRecvError::Empty)));

    // The expiry stays queued without a reader while the same original close,
    // Task preparation rollback, and retirement take their normal path.
    bundle.close.release();
    if !wait_until(|| {
        scene
            .node
            .preparation_fixture_inventory(node_execution, task)
            .is_some_and(|inventory| inventory.stopped && inventory.stop_call_exited)
    }) {
        return Err(Box::new(
            "the original Stop did not exit while preparation was held",
        ));
    }
    assert!(matches!(attempts.try_recv(), Err(TryRecvError::Empty)));
    // Reconnect after abandonment. An open subscription would keep the original node execution live.
    let mut stream = scene
        .task_control(node_execution)
        .begin_status_subscription(
            node_execution,
            operation_number(54),
            MonotonicInstant::from_origin(Duration::from_secs(100)),
            1,
            0,
        )
        .map_err(|error| Box::new(error) as Failure)?;
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match next_frame(resources, &mut stream, deadline)? {
            CoveredObservationFrame::CatchUpComplete { .. } => break,
            CoveredObservationFrame::CatchUp(CoveredObservationFact::FinalCounters(_))
            | CoveredObservationFrame::Live {
                fact: CoveredObservationFact::FinalCounters(_),
                ..
            } => return Err(Box::new("original preparation remains held")),
            _ => {}
        }
    }
    // There is no fresh protocol deadline or host work to wake the poller.
    // Only the original Task owns the blocked preparation. Its parent still
    // owes a real receipt, and neither owner can manufacture one on timeout.
    let activity = scene.node.local_activity();
    use novarocks_execution::runtime::termination::WorkKind;
    assert!(activity.has_active_local_work());
    scene.advance_past_local_timeout();
    if !wait_until(|| {
        activity.detached_count(WorkKind::Task) == 1 && !activity.has_active_local_work()
    }) {
        return Err(Box::new(
            "the idle Node did not detach the original blocked Task",
        ));
    }
    assert_eq!(activity.detached_count(WorkKind::NodeExecution), 0);
    assert_eq!(scope.snapshot().unwrap().id, original_scope_id);
    assert!(matches!(attempts.try_recv(), Err(TryRecvError::Empty)));
    bundle.prepare.release();

    let deadline = Instant::now() + Duration::from_secs(5);
    let receipt = loop {
        if let CoveredObservationFrame::Live {
            fact: CoveredObservationFact::FinalCounters(receipt),
            ..
        } = next_frame(resources, &mut stream, deadline)?
        {
            break receipt;
        }
    };
    assert_eq!(receipt.identity(), task);
    drop(stream);
    let converged = NodeExecutionLifecycleEvent {
        node_execution,
        close_epoch: expiry.close_epoch,
        fact: NodeExecutionLifecycleFact::AbortConverged(
            NodeExecutionAbortOrigin::LocalAbandonment,
        ),
    };
    assert_eq!(
        attempts
            .recv_timeout(Duration::from_secs(5))
            .map_err(|error| Box::new(error) as Failure)?,
        (converged, Submission::Full),
    );
    if !wait_until(|| matches!(scope.snapshot(), Err(RuntimeError::UnknownScope))) {
        return Err(Box::new(
            "the original execution Scope did not retire with a full observer",
        ));
    }
    assert_eq!(scene.node.metrics_snapshot().preparing_tasks, 0);
    assert!(
        resources
            .host
            .observed
            .protocol_events
            .lock()
            .unwrap()
            .iter()
            .any(|event| {
                matches!(event, crate::TaskProtocolEvent::TaskTerminalRetained { identity, state }
            if *identity == task && *state == TaskState::Aborted)
            })
    );
    assert_eq!(held_output.try_recv().unwrap(), expiry);
    assert!(held_output.try_recv().is_err());
    assert!(attempts.try_recv().is_err());
    Ok(None)
}

#[test]
fn full_node_execution_observation_output_does_not_hold_original_retirement() {
    let (observer, held_output, attempts) = held_observation_output();
    run_node_lifecycle_with_task(
        1,
        NodeClose::ClientTimeout,
        compiled_task_geometry(),
        |root| start_observed_tasks(root, Some(true), observer),
        |scene, node_execution, resources| {
            hold_output_across_local_expiry(scene, node_execution, resources, held_output, attempts)
        },
        shutdown,
    );
}

#[test]
fn release_does_not_wait_for_a_deferred_task_status_publication() {
    use novarocks_execution_types::ReleaseNodeExecution;

    run_node_lifecycle_with_task(
        1,
        NodeClose::AlreadyReleased,
        compiled_task_geometry(),
        |root| start_tasks_with_bundle(root, Some(true)),
        |scene, node_execution, resources| {
            let task = compiled_root_task(node_execution);
            let bundle = resources.host.bundle.as_ref().expect("real preparation");
            let preparation_release = ReleasePreparationGate(bundle.prepare.clone());
            scene
                .node
                .set_status_handoff_hold_for_test(node_execution, Some(task))
                .expect("original NodeExecution");
            let mut original_release = None;
            let created = submit_compiled_root_create_then(scene, node_execution, task, || {
                if !wait_until(|| {
                    scene.node.status_publication_for_test(node_execution) == Some((true, None))
                        && bundle.prepare.entered()
                        && scene.node.metrics_snapshot().preparing_tasks == 1
                }) {
                    return Err(Box::new(
                        "the first Task status did not reach its deferred source commit with the original preparation still paid",
                    ));
                }
                let control = scene.task_control(node_execution);
                let reply = resources._async_runtime.spawn(async move {
                    control
                        .release(
                            ReleaseNodeExecution::new(operation_number(162), node_execution),
                            MonotonicInstant::from_origin(Duration::from_secs(100)),
                        )
                        .await
                });
                let parked_after_close = wait_until(|| {
                    scene.node.status_publication_for_test(node_execution) == Some((true, None))
                        && scene
                            .node
                            .ordinary_node_execution_admission_closed_for_test(node_execution)
                        && reply.is_finished()
                });
                let reply_already_sent = reply.is_finished();
                original_release = Some(reply);
                scene
                    .node
                    .set_status_handoff_hold_for_test(node_execution, None)
                    .expect("original status handoff is still owned");
                if !parked_after_close || !reply_already_sent {
                    return Err(Box::new((
                        "the release reply did not progress while the original status was held",
                        parked_after_close,
                        reply_already_sent,
                    )));
                }
                Ok(())
            });
            // Also unblock the same lane if setup declined before advancing it.
            scene
                .node
                .set_status_handoff_hold_for_test(node_execution, None)
                .expect("original NodeExecution");
            created?;
            let reply = resources._async_runtime.block_on(async {
                tokio::time::timeout(
                    Duration::from_secs(5),
                    original_release.expect("the original Release future"),
                )
                .await
            });
            let delivery = match reply {
                Ok(Ok(Ok(crate::WorkerCloseDelivery::Hosted(delivery)))) => delivery,
                original => {
                    return Err(Box::new(("the original Release did not answer", original)));
                }
            };
            if !matches!(
                delivery.body(),
                NodeExecutionReplyBody::NodeExecution(ack) if matches!(ack.outcome,novarocks_execution_types::OperationOutcome::Accepted) && ack.receipt.state()==novarocks_execution_types::NodeExecutionState::Releasing && ack.receipt.termination_cause().is_none()
            ) {
                return Err(Box::new((
                    "expected immediate close acknowledgement",
                    delivery,
                )));
            }
            if !wait_until(|| {
                matches!(
                    scene.node.status_publication_for_test(node_execution),
                    Some((false, Some(_)))
                )
            }) {
                return Err(Box::new(
                    "the original accepted status did not commit after release",
                ));
            }

            drop(delivery);
            // Keep preparation parked until the actual stop returns.
            let node = scene.node.clone();
            resources.abort_regression = Some(std::thread::spawn(move || {
                let _preparation_release = preparation_release;
                assert!(
                    wait_until(|| node
                        .preparation_fixture_inventory(node_execution, task)
                        .is_some_and(|inventory| inventory.stopped && inventory.stop_call_exited)),
                    "the original Abort did not finish Task Stop while Prepare was parked"
                );
            }));
            Ok(None)
        },
        shutdown,
    );
}

#[test]
fn external_abandoned_abort_and_normal_release_keep_their_own_observations() {
    for (close, expected) in [
        (
            NodeClose::AbortWithAbandonedCause,
            Some(NodeExecutionLifecycleFact::AbortConverged(
                NodeExecutionAbortOrigin::RequestOrPolicy {
                    cause: AbortCause::Abandoned,
                },
            )),
        ),
        (NodeClose::Release, None),
    ] {
        let (observer, held_output, attempts) = held_observation_output();
        let mut selected = None;
        run_node_lifecycle_with_task(
            1,
            close,
            compiled_task_geometry(),
            |root| start_observed_tasks(root, None, observer),
            |_, node_execution, _| {
                selected = Some(node_execution);
                Ok(None)
            },
            shutdown,
        );
        let observed: Vec<_> = held_output.try_iter().collect();
        assert_eq!(observed.len(), usize::from(expected.is_some()));
        if let Some((event, expected)) = observed.first().zip(expected) {
            assert_eq!(Some(event.node_execution), selected);
            assert_eq!(event.fact, expected);
            assert_eq!(
                attempts.try_iter().collect::<Vec<_>>(),
                [(*event, Submission::Queued)]
            );
        } else {
            assert!(attempts.try_iter().next().is_none());
        }
    }
}

// The same paused Node clock drives the real client timer. Outstanding
// transport deliveries keep their R even after the stream stops protecting A.
#[test]
fn a_replacement_cancels_expiry_until_its_own_end_even_while_both_last_frames_are_held() {
    let (observer, held_output, attempts) = held_observation_output();
    run_node_lifecycle_with_task(
        1,
        NodeClose::ClientTimeout,
        compiled_task_geometry(),
        |root| start_observed_tasks(root, None, observer),
        |scene, node_execution, resources| {
            let due = scene
                .runtime
                .next_deadline()
                .expect("the original unobserved client deadline");
            let open = |op, generation| -> Result<_, Failure> {
                let mut stream = scene
                    .task_control(node_execution)
                    .begin_status_subscription(
                        node_execution,
                        operation_number(op),
                        MonotonicInstant::from_origin(Duration::from_secs(100)),
                        generation,
                        0,
                    )
                    .map_err(|error| Box::new(error) as Failure)?;
                let frame = resources
                    ._async_runtime
                    .block_on(async {
                        tokio::time::timeout(Duration::from_secs(5), stream.next()).await
                    })
                    .map_err(|error| Box::new(error) as Failure)?
                    .map_err(|error| Box::new(error) as Failure)?;
                assert!(matches!(
                    &frame.selected().frame,
                    CoveredObservationFrame::CatchUpComplete { .. }
                ));
                assert!(scene.runtime.next_deadline().is_none());
                Ok((stream, frame))
            };
            let (old, first) = open(121, 1)?;
            let (mut current, second) = open(122, 2)?;
            drop(old);
            assert_eq!(scene.node.registered_requests_for_test(), 2);
            current.end();
            current.end();
            drop(current);
            assert!(wait_until(|| scene.runtime.next_deadline() == Some(due)));
            scene.advance_to_client_timeout();
            let (expiry, result) = attempts
                .recv_timeout(Duration::from_secs(5))
                .map_err(|error| Box::new(error) as Failure)?;
            assert_eq!(expiry.node_execution, node_execution);
            assert_eq!(result, Submission::Queued);
            assert_eq!(expiry.fact, NodeExecutionLifecycleFact::LocalAbandoned);
            assert_eq!(scene.node.registered_requests_for_test(), 2);
            drop((first, second));
            assert!(wait_until(|| scene.node.registered_requests_for_test() == 0));
            assert_eq!(held_output.try_recv().unwrap(), expiry);
            scene.advance_past_local_timeout();
            Ok(None)
        },
        shutdown,
    );
}

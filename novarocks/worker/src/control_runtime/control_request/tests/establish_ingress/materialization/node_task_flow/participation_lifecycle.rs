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
    ParticipationLifecycleEvent, ParticipationLifecycleFact, ParticipationLifecycleObserver,
    WorkerObservationStream,
};
use novarocks_control_runtime::transaction::RuntimeError;
use novarocks_execution_types::{
    ParticipationConvergenceReceipt, ParticipationConvergenceState, ParticipationConvergenceVersion,
};
use novarocks_worker_decisions::{
    observation::{CoveredObservationFact, CoveredObservationFrame},
    participation::{ParticipationAbortOrigin, TaskCloseIntent},
};
use std::sync::mpsc::{self, Receiver, Sender, SyncSender, TryRecvError, TrySendError};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Submission {
    Queued,
    Full,
    Disconnected,
}
type Attempt = (ParticipationLifecycleEvent, Submission);

struct HeldObservationOutput {
    output: SyncSender<ParticipationLifecycleEvent>,
    attempts: Sender<Attempt>,
}

impl ParticipationLifecycleObserver for HeldObservationOutput {
    fn try_observe(&self, event: ParticipationLifecycleEvent) {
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
    Receiver<ParticipationLifecycleEvent>,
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
            .with_participation_observer(observer),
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
    participation: ParticipationRef,
    resources: &mut TaskResources,
    held_output: Receiver<ParticipationLifecycleEvent>,
    attempts: Receiver<Attempt>,
) -> Result<Option<HeldTaskDelivery>, Failure> {
    let task = compiled_root_task(participation);
    let bundle = resources
        .host
        .bundle
        .as_ref()
        .expect("the real preparation fixture");
    let _preparation_release = ReleasePreparationGate(bundle.prepare.clone());
    let _close_release = ReleaseTaskCloseGate(bundle.close.clone());
    bundle.close.arm(task);
    submit_compiled_root_create(scene, participation, task)?;
    if !wait_until(|| {
        bundle.prepare.entered() && scene.node.registered_requests_for_test() as u64 == 0
    }) {
        return Err(Box::new("the admitted Task's real preparation is not held"));
    }

    let scope = scene
        .node
        .original_participation_scope_for_test(participation)
        .expect("the exact original execution Scope");
    let original_scope_id = scope.snapshot().unwrap().id;
    let mut stream = scene
        .task_control(participation)
        .begin_status_subscription(
            participation,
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
            CoveredObservationFrame::CatchUp(CoveredObservationFact::ParticipationConvergence(
                _,
            ))
            | CoveredObservationFrame::Live {
                fact: CoveredObservationFact::ParticipationConvergence(_),
                ..
            } => {
                return Err(Box::new(
                    "the active Participation cannot already be converged",
                ));
            }
            _ => {}
        }
    }

    scene.advance_to_initial_lease_deadline();
    let (expiry, result) = attempts
        .recv_timeout(Duration::from_secs(5))
        .map_err(|error| Box::new(error) as Failure)?;
    assert_eq!(expiry.participation, participation);
    assert_eq!(result, Submission::Queued);
    assert_eq!(expiry.fact, ParticipationLifecycleFact::LocalLeaseExpired);
    if !wait_until(|| {
        bundle.close.held().is_some() && scope.snapshot().is_ok_and(|scope| scope.stopped)
    }) {
        return Err(Box::new("the original Task close was not held before Stop"));
    }
    let (held_task, close_epoch, intent) = bundle.close.held().unwrap();
    assert_eq!(held_task, task);
    assert_eq!(expiry.close_epoch, close_epoch.get());
    assert_eq!(intent, TaskCloseIntent::Abort(AbortCause::LeaseExpired));
    let before_stop = scene
        .node
        .preparation_fixture_inventory(participation, task)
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
            .preparation_fixture_inventory(participation, task)
            .is_some_and(|inventory| inventory.stopped && inventory.stop_call_exited)
    }) {
        return Err(Box::new(
            "the original Stop did not exit while preparation was held",
        ));
    }
    assert!(matches!(attempts.try_recv(), Err(TryRecvError::Empty)));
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
    assert_eq!(activity.detached_count(WorkKind::Participation), 0);
    assert_eq!(scope.snapshot().unwrap().id, original_scope_id);
    assert!(matches!(attempts.try_recv(), Err(TryRecvError::Empty)));
    bundle.prepare.release();

    let deadline = Instant::now() + Duration::from_secs(5);
    let receipt = loop {
        if let CoveredObservationFrame::Live {
            fact: CoveredObservationFact::ParticipationConvergence(receipt),
            ..
        } = next_frame(resources, &mut stream, deadline)?
        {
            break receipt;
        }
    };
    assert_eq!(
        receipt,
        ParticipationConvergenceReceipt::new(
            participation,
            ParticipationConvergenceVersion::FIRST,
            ParticipationConvergenceState::WorkerStoppedAndParticipationFenced,
        )
    );
    drop(stream);
    let converged = ParticipationLifecycleEvent {
        participation,
        close_epoch: expiry.close_epoch,
        fact: ParticipationLifecycleFact::AbortConverged(
            ParticipationAbortOrigin::LocalLeaseExpiry,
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
fn full_participation_observation_output_does_not_hold_original_retirement() {
    let (observer, held_output, attempts) = held_observation_output();
    run_node_lifecycle_with_task(
        1,
        NodeClose::LeaseExpiry,
        compiled_task_geometry(),
        |root| start_observed_tasks(root, Some(true), observer),
        |scene, participation, resources| {
            hold_output_across_local_expiry(scene, participation, resources, held_output, attempts)
        },
        shutdown,
    );
}

#[test]
fn quiesce_fence_waits_for_the_earlier_task_lane_without_stopping_other_handoffs() {
    use novarocks_execution_types::QuiesceParticipation;

    run_node_lifecycle_with_task(
        1,
        NodeClose::Abort,
        compiled_task_geometry(),
        |root| start_tasks_with_bundle(root, Some(true)),
        |scene, participation, resources| {
            let task = compiled_root_task(participation);
            let bundle = resources.host.bundle.as_ref().expect("real preparation");
            let preparation_release = ReleasePreparationGate(bundle.prepare.clone());
            scene
                .node
                .set_status_handoff_hold_for_test(participation, Some(task))
                .expect("original Participation");
            let mut original_quiesce = None;
            let created = submit_compiled_root_create_then(scene, participation, task, || {
                if !wait_until(|| {
                    scene.node.status_and_fence_waiting_for_test(participation)
                        == Some((true, false, None))
                        && bundle.prepare.entered()
                        && scene.node.metrics_snapshot().preparing_tasks == 1
                }) {
                    return Err(Box::new(
                        "the first Task status did not reach its deferred source commit with the original preparation still paid",
                    ));
                }
                let control = scene.task_control(participation);
                let reply = resources._async_runtime.spawn(async move {
                    control
                        .quiesce(
                            QuiesceParticipation::new(operation_number(162), participation),
                            MonotonicInstant::from_origin(Duration::from_secs(100)),
                        )
                        .await
                });
                let parked_after_close = wait_until(|| {
                    scene.node.status_and_fence_waiting_for_test(participation)
                        == Some((true, true, None))
                        && scene
                            .node
                            .ordinary_participation_admission_closed_for_test(participation)
                        && scene.node.metrics_snapshot().preparing_tasks == 1
                });
                let reply_already_sent = reply.is_finished();
                original_quiesce = Some(reply);
                scene
                    .node
                    .set_status_handoff_hold_for_test(participation, None)
                    .expect("original status handoff is still owned");
                if !parked_after_close || reply_already_sent {
                    return Err(Box::new((
                        "the fence did not wait while the admission effect progressed",
                        parked_after_close,
                        reply_already_sent,
                    )));
                }
                Ok(())
            });
            // Also unblock the same lane if setup declined before advancing it.
            scene
                .node
                .set_status_handoff_hold_for_test(participation, None)
                .expect("original Participation");
            created?;
            let reply = resources._async_runtime.block_on(async {
                tokio::time::timeout(
                    Duration::from_secs(5),
                    original_quiesce.expect("the original Quiesce future"),
                )
                .await
            });
            let delivery = match reply {
                Ok(Ok(Ok(delivery))) => delivery,
                original => {
                    return Err(Box::new(("the original Quiesce did not answer", original)));
                }
            };
            let Some((false, false, Some(first_status))) =
                scene.node.status_and_fence_waiting_for_test(participation)
            else {
                return Err(Box::new(
                    "both physical handoffs must retire after the Task status commits",
                ));
            };
            if !matches!(delivery.body(), ParticipationReplyBody::Quiesce { receipt, .. }
                if receipt.accepted_count() == 1
                    && receipt.fence_revision().is_some_and(|fence| fence.get() > first_status))
            {
                return Err(Box::new((
                    "Quiesce must follow the original accepted Task revision",
                    first_status,
                    delivery,
                )));
            }
            drop(delivery);
            // The outer scenario submits Abort after this callback returns.
            // Keep Prepare parked until that Abort's Task Stop has returned.
            let node = scene.node.clone();
            resources.abort_regression = Some(std::thread::spawn(move || {
                let _preparation_release = preparation_release;
                assert!(
                    wait_until(|| node
                        .preparation_fixture_inventory(participation, task)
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
fn external_lease_expired_abort_and_normal_release_keep_their_own_observations() {
    for (close, expected) in [
        (
            NodeClose::AbortWithLeaseExpiredCause,
            Some(ParticipationLifecycleFact::AbortConverged(
                ParticipationAbortOrigin::RequestOrPolicy {
                    cause: AbortCause::LeaseExpired,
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
            |_, participation, _| {
                selected = Some(participation);
                Ok(None)
            },
            shutdown,
        );
        let observed: Vec<_> = held_output.try_iter().collect();
        assert_eq!(observed.len(), usize::from(expected.is_some()));
        if let Some((event, expected)) = observed.first().zip(expected) {
            assert_eq!(Some(event.participation), selected);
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

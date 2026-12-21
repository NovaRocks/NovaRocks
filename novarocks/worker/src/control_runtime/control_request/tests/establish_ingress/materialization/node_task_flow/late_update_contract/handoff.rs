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

//! Actual original submissions against one production-sized worker per pool.
use super::*;
use novarocks_execution_types::{AdvanceNodeExecutionDomain, NodeExecutionDomainUpdate};
use std::task::{Context, Poll, Wake};

struct AbortWake(std::sync::mpsc::SyncSender<()>);
impl Wake for AbortWake {
    fn wake(self: Arc<Self>) {
        let _ = self.0.try_send(());
    }
}

fn shared_update(
    node: NodeExecutionRef,
    id: u8,
    observed: Arc<DisposalObservation>,
    gate: Option<Arc<PreparationGate>>,
) -> AdvanceNodeExecutionDomain {
    AdvanceNodeExecutionDomain::new(
        operation_number(id),
        node,
        NodeExecutionDomainUpdate::SharedDynamicFilter {
            version: DomainVersion::FIRST,
            payload: Arc::new(OriginalDomainContent {
                bytes: Some(vec![91; 64]),
                observed,
                drop_gate: gate,
            }),
        },
    )
}

fn blocked_late_update(
    scene: &Scenario<TaskResources>,
    node: NodeExecutionRef,
    task: TaskIdentity,
    resources: &TaskResources,
    gate: Arc<PreparationGate>,
) -> Result<Arc<DisposalObservation>, Failure> {
    let observed = Arc::new(DisposalObservation::default());
    let deadline = MonotonicInstant::from_origin(Duration::from_secs(100));
    let (_, ingress) = original_ingress();
    let reply = resources._async_runtime.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(5),
            scene.task_control(node).update_task(
                node,
                original_update(
                    task,
                    operation_number(170),
                    observed.clone(),
                    Some(gate.clone()),
                ),
                deadline,
                ingress,
            ),
        )
        .await
    });
    let Ok(Ok(delivery)) = reply else {
        return Err(Box::new(("late update did not complete", reply)));
    };
    drop(delivery);
    assert!(wait_until(|| gate.entered()));
    assert_eq!(observed.drops.load(Ordering::SeqCst), 0);
    Ok(observed)
}

#[test]
fn process_and_lifecycle_handoffs_recover_separately_while_pending_abort_wakes() {
    use novarocks_execution_types::AbortNodeExecution;
    use std::future::Future;
    run_node_lifecycle_with_task(
        1,
        NodeClose::AlreadyReleased,
        compiled_task_geometry(),
        start_single_lifecycle,
        |scene, node, resources| {
            let task = finish_original_task(scene, node, resources)?;
            let control =
                super::closed_admission::release_original_context(scene, node, resources)?;
            let deadline = MonotonicInstant::from_origin(Duration::from_secs(100));
            let process = Arc::new(PreparationGate::default());
            let _release = ReleasePreparationGate(process.clone());
            let disposed = Arc::new(DisposalObservation::default());
            for id in [171, 172] {
                let request = shared_update(
                    node,
                    id,
                    disposed.clone(),
                    (id == 171).then(|| process.clone()),
                );
                let (_, ingress) = original_ingress();
                let refusal = resources
                    ._async_runtime
                    .block_on(control.advance_node_execution_domain(request, deadline, ingress));
                let Err(crate::WorkerRequestError::HandoffRefused(refusal)) = refusal else {
                    return Err(Box::new(("expected closed process rejection", refusal)));
                };
                let refusal = refusal.into_original_for_test();
                assert_eq!(
                    scene.node.closed_node_execution_domain_refusal_for_test(
                        node,
                        operation_number(id),
                        &refusal
                    ),
                    Some(false)
                );
                scene
                    .node
                    .dispose_closed_node_execution_domain_refusal_for_test(
                        node,
                        operation_number(id),
                        refusal,
                    )
                    .map_err(|e| Box::new(e) as Failure)?;
                if id == 171 {
                    assert!(wait_until(|| process.entered()));
                    assert_eq!(control.ingress_pressure(), Default::default());
                }
            }
            assert!(wait_until(|| control.ingress_pressure().process_rejection));

            let local = Arc::new(PreparationGate::default());
            let _release_local = ReleasePreparationGate(local.clone());
            let first = blocked_late_update(scene, node, task, resources, local.clone())?;
            let second = Arc::new(DisposalObservation::default());
            let (permit, ingress) = original_ingress();
            let waiting = scene
                .node
                .submit_task_domain(
                    node,
                    original_update(task, operation_number(173), second.clone(), None),
                    deadline,
                    ingress,
                )
                .map_err(|e| Box::new(e) as Failure)?;
            drop(waiting);
            assert!(wait_until(|| control.ingress_pressure().rejected_update));
            assert!(control.ingress_pressure().process_rejection);
            assert_eq!(second.drops.load(Ordering::SeqCst), 0);

            let (tx, rx) = std::sync::mpsc::sync_channel(1);
            let waker = Waker::from(Arc::new(AbortWake(tx)));
            let mut context = Context::from_waker(&waker);
            let mut pending = scene.node.pending_abort_for_test(
                node,
                operation_number(174),
                deadline,
                &mut context,
            );
            rx.recv_timeout(Duration::from_secs(5))
                .map_err(|e| Box::new(e) as Failure)?;
            let Poll::Ready(Ok(reply)) = std::pin::Pin::new(&mut pending).poll(&mut context) else {
                return Err(Box::new(
                    "Abort notification did not deliver its original decision",
                ));
            };
            assert_eq!(reply.request().operation, operation_number(174));
            drop(reply);
            drop(pending);
            let abort = resources._async_runtime.block_on(async {
                tokio::time::timeout(
                    Duration::from_secs(5),
                    control.abort(
                        AbortNodeExecution::new(
                            operation_number(175),
                            node,
                            AbortCause::QueryFailed,
                        ),
                        deadline,
                    ),
                )
                .await
            });
            let Ok(Ok(delivery)) = abort else {
                return Err(Box::new(("Abort could not progress", abort)));
            };
            drop(delivery);
            assert_eq!(disposed.drops.load(Ordering::SeqCst), 0);
            assert_eq!(first.drops.load(Ordering::SeqCst), 0);

            process.release();
            assert!(wait_until(|| !control.ingress_pressure().process_rejection
                && disposed.host_drops.load(Ordering::SeqCst) == 2));
            assert!(control.ingress_pressure().rejected_update);
            assert_eq!(permit.available_permits(), 0);
            local.release();
            assert!(wait_until(|| control.ingress_pressure()
                == Default::default()
                && scene.node.registered_requests_for_test() == 0
                && permit.available_permits() == 1));
            for observation in [first, second] {
                assert_eq!(observation.host_drops.load(Ordering::SeqCst), 1);
                assert_eq!(observation.drops.load(Ordering::SeqCst), 1);
            }
            Ok(None)
        },
        shutdown,
    );
}

#[test]
fn ordinary_projection_and_duplicate_create_stay_with_the_original_on_full() {
    super::exercise_control_progress(true);
}

#[derive(Debug)]
struct ReplayInput(Arc<DisposalObservation>);
impl CreationContent for ReplayInput {
    fn encoded_len(&self) -> usize {
        0
    }
    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
    fn into_stored(self: Box<Self>) -> Box<dyn Any + Send> {
        panic!("duplicate create entered loader")
    }
}
impl Drop for ReplayInput {
    fn drop(&mut self) {
        self.0.drops.fetch_add(1, Ordering::SeqCst);
        if std::thread::current()
            .name()
            .is_some_and(|name| name.starts_with("worker-host-"))
        {
            self.0.host_drops.fetch_add(1, Ordering::SeqCst);
        }
    }
}

pub(super) fn exercise_handoffs(
    scene: &Scenario<TaskResources>,
    node: NodeExecutionRef,
    task: TaskIdentity,
    missing: TaskIdentity,
    resources: &TaskResources,
) -> Result<(), Failure> {
    use std::future::Future;
    let deadline = MonotonicInstant::from_origin(Duration::from_secs(100));
    let control = scene.task_control(node);
    // A real Update can advance the activation counters. Start these
    // concurrent submissions only after the bundle inventory assertions,
    // while the Task still has no installation or domain descriptor.
    let bundle = resources.host.bundle.as_ref().unwrap();
    let captured = Arc::new(PreparationGate::default());
    let _release_capture = ReleasePreparationGate(captured.clone());
    assert!(bundle.after_capture.set(captured.clone()).is_ok());
    bundle.prepare.release();
    assert!(wait_until(|| captured.entered()));
    for id in [181, 183, 182] {
        let gate = Arc::new(PreparationGate::default());
        let _release = ReleasePreparationGate(gate.clone());
        let first = blocked_late_update(scene, node, missing, resources, gate.clone())?;
        assert_eq!(control.ingress_pressure(), Default::default());
        let observed = Arc::new(DisposalObservation::default());
        let (permit, ingress) = original_ingress();
        if id == 183 {
            let request = Arc::new(
                CreateTask::try_new(
                    operation_number(21),
                    node,
                    TaskDescriptor::try_new(
                        task,
                        UniqueId::new(77, 88),
                        NonZeroUsize::MIN,
                        vec![],
                        ExchangeTopology::default(),
                    )
                    .unwrap(),
                    vec![],
                )
                .unwrap(),
            );
            let input = TaskCreationInput::new(
                FrozenBytes::freeze_encoded(b"root".to_vec()),
                Box::new(ReplayInput(observed.clone())),
            );
            let mut caller = Box::pin(control.create(request, input, 0, deadline, ingress));
            let wake = Waker::noop();
            let mut context = Context::from_waker(wake);
            // Publication can win either outbox check in the first poll.
            // The pending future or its returned delivery still owns the
            // external exit, even while the host handoff is blocked.
            let reply = caller.as_mut().poll(&mut context);
            assert!(wait_until(|| control.ingress_pressure().create));
            let reply = match reply {
                Poll::Pending => caller.as_mut().poll(&mut context),
                ready => ready,
            };
            let Poll::Ready(Ok(delivery)) = reply else {
                panic!("expected the duplicate Create reply under pressure");
            };
            assert_eq!(delivery.operation(), operation_number(21));
            assert!(matches!(
                delivery.reply(),
                crate::WorkerCreateReply::NodeExecution(crate::WorkerNodeExecutionReplyBody::Create {
                    outcome: OperationOutcome::Idempotent,
                    receipt,
                }) if receipt.identity() == task
            ));
            assert_eq!(permit.available_permits(), 0);
            assert_eq!(observed.drops.load(Ordering::SeqCst), 0);
            drop(delivery);
            drop(caller);
        } else {
            if id == 181 {
                let original = scene
                    .node
                    .submit_node_execution_domain(
                        shared_update(node, id, observed.clone(), None),
                        deadline,
                        ingress,
                        #[cfg(novarocks_dev_controls)]
                        false,
                    )
                    .map_err(|e| Box::new(e) as Failure)?;
                drop(original);
            } else {
                let original = scene
                    .node
                    .submit_task_domain(
                        node,
                        original_update(task, operation_number(id), observed.clone(), None),
                        deadline,
                        ingress,
                    )
                    .map_err(|e| Box::new(e) as Failure)?;
                drop(original);
            }
            assert!(wait_until(|| control.ingress_pressure().update));
            assert!(!control.ingress_pressure().rejected_update);
            // Successful capture releases ingress immediately.
            // The original R still owns its rich payload and projection.
            assert_eq!(permit.available_permits(), 1);
            assert!(scene.node.registered_requests_for_test() >= 2);
        }
        assert_eq!(observed.drops.load(Ordering::SeqCst), 0);
        assert!(!control.ingress_pressure().process_rejection);
        gate.release();
        let diagnostics = || {
            format!(
                "operation={id} pressure={:?} requests={} available={} first_drops={} drops={} host_drops={} inventory={:?}",
                control.ingress_pressure(),
                scene.node.registered_requests_for_test(),
                permit.available_permits(),
                first.drops.load(Ordering::SeqCst),
                observed.drops.load(Ordering::SeqCst),
                observed.host_drops.load(Ordering::SeqCst),
                scene.node.original_request_inventory_for_test(node),
            )
        };
        if id == 182 {
            // Projection may leave the pool before the original Task has
            // its descriptor. Keep that request alive through installation.
            assert!(
                wait_until(|| control.ingress_pressure() == Default::default()
                    && scene.node.registered_requests_for_test() == 1
                    && first.drops.load(Ordering::SeqCst) == 1),
                "{}",
                diagnostics()
            );
            assert_eq!(permit.available_permits(), 1, "{}", diagnostics());
            assert_eq!(
                observed.drops.load(Ordering::SeqCst),
                0,
                "{}",
                diagnostics()
            );
            captured.release();
            bundle.adoption.release();
            // The unread Root is sealed by the original NodeClose::Abort.
            assert!(
                wait_until(
                    || resources.host.observed.completed.load(Ordering::SeqCst) == 1
                        && scene.node.metrics_snapshot().preparing_tasks == 0
                ),
                "{}",
                diagnostics()
            );
        }
        assert!(
            wait_until(|| scene.node.registered_requests_for_test() == 0
                && control.ingress_pressure() == Default::default()
                && permit.available_permits() == 1),
            "{}",
            diagnostics()
        );
        for original in [observed, first] {
            assert_eq!(original.host_drops.load(Ordering::SeqCst), 1);
            assert_eq!(original.drops.load(Ordering::SeqCst), 1);
        }
    }
    Ok(())
}

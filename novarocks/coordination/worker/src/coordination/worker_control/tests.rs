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

use super::super::{
    execution_job::tests::Host,
    reply::ReplySlot,
    subscription::ObservationProjection,
    writer::tests::{header, header_for, node},
};
use super::*;
use crate::{
    ManualClock, MonotonicInstant, TaskExecutionPorts, TaskPreparationLimits,
    WorkerControlReplyBody, WorkerRequestError,
};
use novarocks_coordination_runtime::CoordinationExecutor;
use novarocks_execution_types::{
    AbortCause, AbortNodeExecution, AttemptId, NodeExecutionRef, OperationOutcome,
    QueryExecutionId, QueryId, testkit::task_operation_id,
};
use novarocks_worker_decisions::node_execution::{NodeExecutionConfig, RequestResult};
use std::{num::NonZeroUsize, time::Duration};

fn start() -> (WorkerNodeRuntime, Arc<Host>) {
    start_with(Duration::from_secs(60))
}
fn start_with(info_max_age: Duration) -> (WorkerNodeRuntime, Arc<Host>) {
    let host = Arc::new(Host::default());
    let data = tokio::runtime::Handle::current();
    let fixture = host.clone();
    let (worker, _) = WorkerNodeRuntime::start(WorkerNodeConfig {
        observation: ObservationProjection {
            fact_bytes: |_| Ok(8),
            max_frame_bytes: NonZeroUsize::new(8192).unwrap(),
        },
        backend: node().worker_process_id(),
        clock: Arc::new(ManualClock::new()),
        assemble: Arc::new(move |_| fixture.services()),
        execution_ports: TaskExecutionPorts::new(
            crate::local_activity::TestTermination(Duration::from_secs(5)),
            host.clone(),
            host.clone(),
        ),
        node_execution: NodeExecutionConfig {
            client_timeout: Duration::from_secs(30),
            info_max_age,
            metric_publish_interval: Duration::from_millis(250),
        },
        preparation: TaskPreparationLimits::try_new(2).unwrap(),
        coordination: CoordinationExecutor::for_test(data.clone()),
        data,
    })
    .unwrap();
    (worker, host)
}
fn deadline() -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_secs(10))
}
async fn done(worker: WorkerNodeRuntime) {
    while !worker.is_drained() {
        tokio::task::yield_now().await;
    }
    assert!(worker.try_shutdown().is_ok());
}
#[tokio::test]
async fn a_public_age_of_zero_starts_and_the_control_loop_removes_expired_details() {
    use super::super::{
        message::Sender,
        publication::TaskReadBinding,
        statistics::{TaskStatisticsProducer, TestMeasurements},
        writer::tests::task,
    };
    let (worker, _) = start_with(Duration::ZERO);
    let details = worker.task_control().front.task_info.clone();
    let (producer, _finalizer) = TaskStatisticsProducer::new(
        task(1),
        Arc::new(Sender::default()),
        Arc::new(TestMeasurements::default()),
    );
    details.accept(task(1), Arc::new(TaskReadBinding::new(task(1))), producer);
    assert!(details.try_bytes_estimate().unwrap() > 0);
    details.settle(task(1), worker.now());
    while details.try_bytes_estimate() != Some(0) {
        tokio::task::yield_now().await;
    }
    worker.begin_drain().unwrap();
    worker.confirm_ingress_closed().unwrap();
    done(worker).await;
}
#[tokio::test]
async fn concurrent_misses_share_the_first_header_and_a_stale_abort_reaches_that_instance() {
    let (worker, host) = start();
    let control = worker.task_control();
    let op = task_operation_id();
    let request = || {
        let RequestKind::Header(value) = header(op) else {
            unreachable!()
        };
        value
    };
    let (first, second) = tokio::join!(biased;control.establish(request(),deadline()),control.establish(request(),deadline()));
    let address = control.front.routes.get(node()).unwrap();
    let (slot, reply) = ReplySlot::pair();
    let abort = task_operation_id();
    let body = Box::new(NodeRequest::new(
        worker.now(),
        deadline(),
        abort,
        RequestKind::Abort(AbortNodeExecution::new(
            abort,
            node(),
            AbortCause::QueryFailed,
            novarocks_execution_types::testkit::protocol_retention(),
        )),
        slot,
    ));
    // The lookup missed before the elected header reached the control task.
    control.front.tx.send(Event::Miss(node(), body)).unwrap();
    let result = reply.await;
    worker.begin_drain().unwrap();
    worker.confirm_ingress_closed().unwrap();
    done(worker).await;
    assert_eq!(host.releases.load(Ordering::Acquire), 1);
    assert!(
        matches!(first.unwrap().body(),WorkerControlReplyBody::NodeExecution(ack) if ack.outcome==OperationOutcome::Accepted)
    );
    assert!(
        matches!(second.unwrap().body(),WorkerControlReplyBody::NodeExecution(ack) if ack.outcome==OperationOutcome::Idempotent)
    );
    assert!(matches!(result, Ok(Reply::Node(_))));
    assert!(address.published.retired.load(Ordering::Acquire));
    assert!(control.front.routes.get(node()).is_none());
}
#[tokio::test]
async fn failed_instance_is_not_looked_up_again_on_delivery() {
    let (worker, host) = start();
    let control = worker.task_control();
    let op = task_operation_id();
    let RequestKind::Header(request) = header(op) else {
        unreachable!()
    };
    control.establish(request, deadline()).await.unwrap();
    let address = control.front.routes.get(node()).unwrap();
    assert!(address.sender.send(NodeMessage::Panic).is_ok());
    while !address.published.failed.load(Ordering::Acquire) {
        tokio::task::yield_now().await;
    }
    let (slot, reply) = ReplySlot::pair();
    control.front.forward(
        address,
        Box::new(NodeRequest::new(
            worker.now(),
            deadline(),
            op,
            header(op),
            slot,
        )),
    );
    let result = reply.await;
    worker.begin_drain().unwrap();
    worker.confirm_ingress_closed().unwrap();
    done(worker).await;
    assert!(matches!(result, Err(WorkerRequestError::OwnerFailed)));
    assert_eq!(host.releases.load(Ordering::Acquire), 1);
}
#[tokio::test]
async fn drain_rejects_a_first_header_and_join_waits_for_slow_disposal() {
    struct Slow(std::sync::mpsc::Receiver<()>);
    impl Drop for Slow {
        fn drop(&mut self) {
            let _ = self.0.recv();
        }
    }
    let (worker, host) = start();
    let control = worker.task_control();
    let (release, hold) = std::sync::mpsc::channel();
    control.front.dispose(Slow(hold));
    worker.begin_drain().unwrap();
    let RequestKind::Header(request) = header(task_operation_id()) else {
        unreachable!()
    };
    let result = control.establish(request, deadline()).await;
    worker.confirm_ingress_closed().unwrap();
    tokio::task::yield_now().await;
    assert!(!worker.is_drained());
    release.send(()).unwrap();
    done(worker).await;
    assert!(matches!(
        result.unwrap().body(),
        WorkerControlReplyBody::Verdict(RequestResult::Outcome(OperationOutcome::Gone))
    ));
    assert_eq!(host.releases.load(Ordering::Acquire), 0);
}

/// Requests make the control task and the node writer read the serving state,
/// so an accidental abort appears only after real requests have been answered.
#[tokio::test]
async fn an_announced_shutdown_keeps_serving_until_drain_aborts_the_original_execution() {
    let (worker, host) = start();
    let control = worker.task_control();
    let memory = novarocks_memory::LocalMemoryManager::for_worker(8192, 0, 8192).unwrap();
    let protect = || {
        control
            .protect_process_memory(worker.backend(), &memory, 1024, 2048, || true)
            .outcome
    };
    let execution = |query| {
        NodeExecutionRef::new(
            QueryExecutionId::new(QueryId::new(1, query), AttemptId::new(1).unwrap()).unwrap(),
            node().coordinator_process_id(),
            node().worker_process_id(),
        )
    };
    let establish = async |op, execution| {
        let RequestKind::Header(request) = header_for(op, execution) else {
            unreachable!()
        };
        control.establish(request, deadline()).await.unwrap()
    };
    let op = task_operation_id();
    establish(op, node()).await;
    let address = control.front.routes.get(node()).unwrap();
    let shutdown = worker.shutdown_handle();
    assert_eq!(shutdown.announce(), crate::ShutdownAnnouncement::Announced);

    let replay = establish(op, node()).await;
    assert!(
        matches!(replay.body(), WorkerControlReplyBody::NodeExecution(ack) if ack.outcome == OperationOutcome::Idempotent)
    );
    assert!(address.published.closed.get().is_none());
    let accepted = establish(task_operation_id(), execution(22)).await;
    assert!(
        matches!(accepted.body(), WorkerControlReplyBody::NodeExecution(ack) if ack.outcome == OperationOutcome::Accepted)
    );
    assert_ne!(protect(), crate::ProcessMemoryOutcome::Stopping);
    assert!(worker.has_active_local_work());

    worker.begin_drain().unwrap();
    let rejected = establish(task_operation_id(), execution(23)).await;
    assert!(matches!(
        rejected.body(),
        WorkerControlReplyBody::Verdict(RequestResult::Outcome(OperationOutcome::Gone))
    ));
    assert_eq!(protect(), crate::ProcessMemoryOutcome::Stopping);
    assert_eq!(
        shutdown.announce(),
        crate::ShutdownAnnouncement::AlreadyAnnounced
    );
    worker.confirm_ingress_closed().unwrap();
    done(worker).await;
    assert!(matches!(
        address.published.closed.get(),
        Some(novarocks_worker_decisions::node_execution::NodeExecutionClose::Abort(_))
    ));
    assert_eq!(host.releases.load(Ordering::Acquire), 2);
}

#[tokio::test]
async fn a_replacement_answers_apply_with_a_receipt_and_subscription_with_its_process_id() {
    let (worker, _) = start();
    let control = worker.task_control();
    let foreign = novarocks_execution_types::NodeExecutionRef::new(
        node().query_execution_id(),
        node().coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let op = task_operation_id();
    let result = control
        .abort(
            AbortNodeExecution::new(
                op,
                foreign,
                AbortCause::QueryFailed,
                novarocks_execution_types::testkit::protocol_retention(),
            ),
            deadline(),
        )
        .await
        .unwrap();
    let super::super::api::WorkerCloseDelivery::Hosted(reply) = result else {
        panic!("missing abort receipt")
    };
    assert!(matches!(
        reply.body(),
        crate::WorkerNodeExecutionReplyBody::Verdict(RequestResult::Outcome(
            OperationOutcome::IdentityMismatch
        ))
    ));
    assert!(
        matches!(control.begin_status_subscription(foreign,task_operation_id(),deadline(),1,0),
        Err(WorkerRequestError::ForeignProcess(actual)) if actual==node().worker_process_id())
    );
    worker.begin_drain().unwrap();
    worker.confirm_ingress_closed().unwrap();
    done(worker).await;
}

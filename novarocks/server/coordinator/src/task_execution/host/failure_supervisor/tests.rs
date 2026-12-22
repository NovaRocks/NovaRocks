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

use super::*;
use crate::task_execution::{
    clock::ManualClock,
    host::failure_lifecycle::{Decision, FailureLifecycle},
    intent::{AckPayload, OperationAcknowledgement},
};
use novarocks_attempt::effect::OperationIntent;
use novarocks_execution_types::{
    AttemptId, NodeExecutionReceipt, NodeExecutionRef, NodeExecutionState, OperationKind,
    OperationOutcome, QueryExecutionId, QueryId, ReleaseNodeExecution, testkit::task_operation_id,
};
use std::time::Duration;
use tokio::time::Instant;

fn member() -> NodeExecutionRef {
    NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(5, 11), AttemptId::new(1).unwrap()).unwrap(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}

#[tokio::test(start_paused = true)]
async fn a_pending_release_allows_sibling_abort_and_settles_late_without_reopening() {
    let a = member();
    let b = NodeExecutionRef::new(
        a.query_execution_id(),
        a.coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let mut roster = FailureLifecycle::freeze(
        [a, b].into_iter(),
        Duration::from_secs(30),
        Default::default(),
    );
    roster.dispatch_header(a).unused();
    let pending_b = roster.dispatch_header(b);
    let id = task_operation_id();
    let op = OperationIntent::ReleaseNodeExecution(ReleaseNodeExecution::new(id, a));
    let report = roster
        .bind(
            &op,
            MonotonicInstant::from_origin(Duration::from_secs(1)),
            &ManualClock::new(),
            1,
        )
        .unwrap();
    let (lost, nodes) = roster.transfer();
    assert!(lost.is_empty());
    let (send, mut seen) = tokio::sync::mpsc::unbounded_channel();
    let jobs = nodes
        .into_iter()
        .map(|mut node| -> BoxFuture<'static, NodeResult> {
            let send = send.clone();
            Box::pin(async move {
                let request = node.request;
                match node.decide().await {
                    Decision::Closed => NodeResult::Closed,
                    Decision::Send => {
                        send.send(request).unwrap();
                        NodeResult::Unconfirmed(request)
                    }
                    Decision::Unconfirmed => panic!("unexpected expiry"),
                }
            })
        })
        .collect();
    let mut cleanup = Box::pin(cleanup_nodes(jobs));
    assert!(futures::poll!(cleanup.as_mut()).is_pending());
    assert!(matches!(seen.try_recv().unwrap(), CleanupRequest::Abort(r) if r.node_execution()==b));
    assert!(seen.try_recv().is_err());
    report.complete(
        &OperationAcknowledgement::worker_receipt(
            id,
            OperationKind::ReleaseNodeExecution,
            OperationOutcome::Accepted,
            AckPayload::NodeExecution(NodeExecutionReceipt::new(a, NodeExecutionState::Releasing)),
        ),
        false,
    );
    let (attempts, residual) = cleanup.await;
    assert!(attempts.is_empty());
    assert_eq!(residual.len(), 1);
    assert_eq!(residual[0].node_execution(), b);
    assert!(seen.try_recv().is_err());
    pending_b.unused();
}

#[tokio::test(start_paused = true)]
async fn unused_release_reuses_original_deadline_and_expiry_preserves_uncertainty() {
    let clock = ManualClock::new();
    let a = member();
    let id = task_operation_id();
    let op = OperationIntent::ReleaseNodeExecution(ReleaseNodeExecution::new(id, a));
    for unused in [true, false] {
        let mut roster =
            FailureLifecycle::freeze([a].into_iter(), Duration::from_secs(30), Default::default());
        let budget = Duration::from_millis(100);
        let start = Instant::now();
        let deadline = MonotonicInstant::from_origin(budget);
        let first = roster.bind(&op, deadline, &clock, 1).unwrap();
        first.complete(
            &OperationAcknowledgement::transport_unknown(id, OperationKind::ReleaseNodeExecution),
            true,
        );
        tokio::time::advance(budget / 2).await;
        let second = roster
            .bind(&op, MonotonicInstant::from_origin(budget * 2), &clock, 2)
            .unwrap();
        let mut cleanup = roster.transfer().1;
        let mut node = cleanup.pop().unwrap();
        assert!(
            matches!(node.request, CleanupRequest::Release(r) if r.envelope().operation_id() == id)
        );
        assert_eq!(node.deadline, start + budget);
        let mut decision = Box::pin(node.decide());
        assert!(futures::poll!(decision.as_mut()).is_pending());
        if unused {
            second.unused();
            assert_eq!(decision.await, Decision::Send);
        } else {
            tokio::time::advance(budget / 2).await;
            assert_eq!(decision.await, Decision::Unconfirmed);
            second.unused();
        }
    }
}

use crate::{
    rpc::{
        data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback, transport::Client,
    },
    task_execution::host::transport::{BackendFailureCleanup, FailureResidualPort, SendContext},
};
use novarocks_control_runtime::transaction::RuntimeLedger;
use tokio::{runtime::Handle, sync::Notify};

pub(crate) struct CleanupPeers {
    data: CoordinatorDataRuntime,
    peers: [(NodeExecutionRef, Loopback); 3],
    reply: Arc<Notify>,
}

impl CleanupPeers {
    pub(crate) async fn start([a, b, c]: [NodeExecutionRef; 3]) -> Self {
        Self {
            data: CoordinatorDataRuntime::new(Handle::current()),
            peers: [
                (a, Loopback::start().await),
                (b, Loopback::start().await),
                (c, Loopback::start().await),
            ],
            reply: Arc::new(Notify::new()),
        }
    }

    pub(crate) async fn primary_header(&self) -> OperationAcknowledgement {
        let (node, peer) = &self.peers[0];
        peer.pending_header(&self.data, *node).await.await
    }
    pub(crate) async fn pending_header(
        &self,
    ) -> impl Future<Output = OperationAcknowledgement> + use<> {
        let (node, peer) = &self.peers[1];
        peer.pending_header(&self.data, *node).await
    }
    pub(crate) fn expect_aborts(&self) {
        self.peers[0]
            .1
            .delay_abort(self.peers[0].0, self.reply.clone());
        for (node, peer) in &self.peers[1..] {
            peer.accept_abort(*node);
        }
    }
    pub(crate) fn port(
        &self,
        registration: &ActorRegistration,
        scope: &ScopeHandle,
        ledger: &RuntimeLedger,
        supervisor: &FailureSupervisor,
        finish: Box<dyn FailureResidualPort>,
    ) -> BackendFailureCleanup {
        let parent = supervisor.reservation_id();
        let targets = self
            .peers
            .iter()
            .map(|(node, peer)| {
                let backend = node.worker_process_id();
                let client = Client::for_endpoint(
                    peer.control_endpoint.rpc_endpoint().clone(),
                    novarocks_rpc_codec::rpc::RpcEndpointDomain::WorkerControl,
                    backend,
                    self.data.clone(),
                );
                (
                    backend,
                    SendContext {
                        registration: registration.clone(),
                        scope: scope.clone(),
                        ledger: ledger.clone(),
                        parent,
                        client,
                        transport: self.data.transport_budget(),
                        apply: self.data.apply_send_port().clone(),
                        clock: Arc::new(
                            crate::task_execution::clock::ProcessMonotonicClock::default(),
                        ),
                        observer: supervisor.observer,
                    },
                )
            })
            .collect();
        BackendFailureCleanup::new(
            Arc::new(targets),
            parent,
            supervisor.executor.clone(),
            finish,
        )
    }
    pub(crate) async fn wait_aborts(&self) {
        tokio::time::timeout(Duration::from_secs(3), async {
            while self
                .peers
                .iter()
                .any(|(_, peer)| peer.control_requests() == 0)
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("all three Abort RPCs precede A's response, B's header, and publication credit");
        for (i, (_, peer)) in self.peers.iter().enumerate() {
            assert_eq!(peer.control_requests(), 1);
            let requests = peer.applied_requests();
            assert_eq!(
                requests
                    .iter()
                    .filter(|r| r.creation_header.is_some())
                    .count(),
                usize::from(i == 0)
            );
        }
    }
    pub(crate) fn release(&self) {
        self.reply.notify_one();
    }
    pub(crate) async fn finish(mut self) {
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        self.data
            .drain_original_apply_until(deadline)
            .await
            .unwrap();
        self.data.drain_original_rpc_until(deadline).await.unwrap();
        for (_, peer) in &mut self.peers {
            assert_eq!(peer.control_requests(), 1);
            assert!(peer.settle().await);
        }
    }
}
impl Drop for CleanupPeers {
    fn drop(&mut self) {
        self.release();
    }
}

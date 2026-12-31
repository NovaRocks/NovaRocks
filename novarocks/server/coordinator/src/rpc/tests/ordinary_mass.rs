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
#[tokio::test]
async fn rpc_apply_results_and_both_original_joins_retire_while_ordinary_stays_filled() {
    let mut peer = Loopback::start().await;
    let handle = Handle::current();
    let mut data = CoordinatorDataRuntime::new(handle.clone());
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let execution =
        QueryExecutionId::new(QueryId::new(0x7a5c, 7), AttemptId::new(1).unwrap()).unwrap();
    let node_execution = NodeExecutionRef::new(
        execution,
        novarocks_cluster_types::testkit::coordinator_process_id(),
        backend,
    );
    // Hold every actual Tonic Buffer position on the same process's
    // ordinary connections. The pending calls keep their own waiter until
    // cancellation or return of the original position.
    use novarocks_rpc_codec::rpc::CoordinatorRpcLane;
    use novarocks_rpc_transport::rpc_lane::{
        TONIC_PENDING_PER_CONNECTION, coordinator_lane_connections,
    };
    let method = RpcMethod::ApplyTaskOperations;
    let ordinary = Client::for_backend(peer.descriptor(backend), data.calls.clone());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    let mut held = Vec::new();
    for _ in 0..coordinator_lane_connections(CoordinatorRpcLane::Submission) {
        let (_, acquired) = ordinary
            .grpc_with_channel_identity_for_test(method)
            .await
            .unwrap();
        let mut positions = Vec::new();
        for _ in 0..TONIC_PENDING_PER_CONNECTION {
            positions.push(
                ordinary
                    .reserve_acquired_for_test(&acquired, method, deadline)
                    .await
                    .unwrap(),
            );
        }
        held.push((acquired, positions));
    }
    let mut blocked = Box::pin(ordinary.ready_call_for_test(method, deadline));
    let mut cancelled = Box::pin(ordinary.ready_call_for_test(method, deadline));
    assert!(futures::poll!(&mut blocked).is_pending());
    assert!(futures::poll!(&mut cancelled).is_pending());
    drop(cancelled);
    let mut healthy = Loopback::start().await;
    healthy
        .probe_ordinary_submission(&data, novarocks_cluster_types::testkit::worker_process_id())
        .await;
    assert_eq!(healthy.applied_requests().len(), 1);
    assert!(peer.applied_requests().is_empty());
    assert!(futures::poll!(&mut blocked).is_pending());
    peer.expect_transport_unknown();
    peer.accept_abort(node_execution);
    let protocol = ProtocolIntent::AbortNodeExecution(AbortNodeExecution::new(
        novarocks_execution_types::testkit::task_operation_id(),
        node_execution,
        AbortCause::QueryFailed,
        novarocks_execution_types::testkit::protocol_retention(),
    ));

    let environment = env(&peer, node_execution, &data);
    let mut roster = roster(node_execution, environment.clock.clone());
    let operation = protocol.envelope().operation_id();
    let dispatch = batch(vec![protocol]);
    for i in 1..=2 {
        let generation = action(i);
        let plan = PreparedSendBatch::resolve(
            generation,
            &dispatch,
            &FrozenSendRequests::default(),
            &SendPayloads::new(Default::default()),
        )
        .unwrap();
        let (mut state, job, mut reports) = bind(plan, &mut roster, environment.clone());
        let joined = tokio::spawn(job.run());
        let mut failures = SendFailures::default();
        let mut facts = Vec::new();
        tokio::time::timeout(Duration::from_secs(3), async {
            while let Some(report) = reports.recv().await {
                assert!(futures::poll!(&mut blocked).is_pending());
                facts.extend(state.settle(report, &mut failures));
            }
            joined.await.unwrap();
        })
        .await
        .unwrap();
        assert!(state.complete());
        let [
            ExecutorFact::SendStarted { effect, .. },
            ExecutorFact::Operation(observed),
        ] = facts.as_slice()
        else {
            panic!("one original submission and result")
        };
        assert_eq!(*effect, generation);
        assert_eq!(observed.generation, generation);
        assert_eq!(observed.reply.operation_id(), operation);
        if i == 1 {
            assert_eq!(
                observed.reply.dispatch_result(),
                PassiveDispatch::TransportUnknown
            );
        } else {
            assert_eq!(
                observed.reply.worker_outcome(),
                Some(OperationOutcome::Accepted)
            );
        }
        assert!(futures::poll!(&mut blocked).is_pending());
    }
    assert!(roster.transfer().is_empty());
    let wire = peer.applied_requests();
    assert_eq!(wire.len(), 2);
    assert_eq!(wire[0], wire[1]);
    assert_eq!(peer.control_requests(), 2);

    for (_, positions) in &mut held {
        positions.clear();
    }
    let (resumed, source) = blocked.await.unwrap();
    assert!(
        held.iter()
            .any(|(original, _)| original.same_generation_for_test(&source))
    );
    drop((resumed, source, held, ordinary));

    shutdown(&mut peer, &mut data).await;
    assert!(healthy.settle().await);
}

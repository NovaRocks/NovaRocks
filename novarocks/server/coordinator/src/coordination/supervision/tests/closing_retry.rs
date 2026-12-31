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

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn selected_release_is_reused_instead_of_switching_to_abort() {
    let mut rig = Rig::new().await;
    let mut c = rig.start(None).await;
    rig.worker(&c);
    let _ = c.outcome(&[Fault::ReleaseRegistered]).await;
    rig.finish(c, Retired::BySupervisor).await;
    assert!(rig.peer.single_root_release_observed());
    assert!(!rig.peer.single_root_abort_observed());
    rig.drain(false).await;
}

/// The data runtime is never polled while the coordinator waits for a retry.
#[test]
fn abort_retries_on_control_after_the_statement_wait_expires() {
    use crate::task_execution::send::tests::{action, batch, bind, env, roster, shutdown};
    use novarocks_attempt::effect::OperationIntent;
    use novarocks_coordination::closing::resend::NodeResult;
    use novarocks_coordination::closing::resend::run;
    use novarocks_coordination::send::FrozenSendRequests;
    use novarocks_coordination::send::PreparedSendBatch;
    use novarocks_coordination::send::SendPayloads;
    use novarocks_coordination::send::report::SendFailures;
    use novarocks_execution_types::{AbortCause, AbortNodeExecution, testkit::task_operation_id};
    use tokio::runtime::Builder;
    let data = Builder::new_current_thread().enable_all().build().unwrap();
    let control = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let executor =
        novarocks_coordination_runtime::CoordinationExecutor::for_test(control.handle().clone());
    let mut calls = CoordinatorDataRuntime::new_with_executors(
        data.handle().clone(),
        executor.transport(),
        novarocks_rpc_codec::TransportBudget::DEFAULT,
    );
    let mut peer = control.block_on(async {
        let peer = Loopback::start().await;
        let node = *crate::task_execution::tests::start()
            .plan
            .headers
            .keys()
            .next()
            .unwrap();
        let env = env(&peer, node, &calls);
        let mut roster = roster(node, env.clock.clone());
        let id = task_operation_id();
        let request = AbortNodeExecution::new(
            id,
            node,
            AbortCause::QueryFailed,
            novarocks_execution_types::testkit::protocol_retention(),
        );
        let dispatch = batch(vec![OperationIntent::AbortNodeExecution(request)]);
        let (mut state, job, mut rx) = bind(
            PreparedSendBatch::resolve(
                action(1),
                &dispatch,
                &FrozenSendRequests::default(),
                &SendPayloads::new(Default::default()),
            )
            .unwrap(),
            &mut roster,
            env.clone(),
        );
        drop(job);
        let _ = state.settle(rx.try_recv().unwrap(), &mut SendFailures::default());
        let original = roster.transfer().pop().unwrap();
        assert_eq!(original.request.envelope().operation_id(), id);
        peer.expect_transport_unknown();
        peer.accept_abort(node);
        let since = Instant::now();
        let mut retry = Box::pin(run(original, env));
        assert!(
            tokio::time::timeout(Duration::from_millis(30), retry.as_mut())
                .await
                .is_err()
        );
        let result = tokio::time::timeout(WAIT, retry).await.unwrap();
        assert!(matches!(result, NodeResult::Confirmed(_)), "{result:?}");
        assert!(since.elapsed() >= Duration::from_millis(100));
        assert_eq!(peer.control_requests(), 2);
        peer
    });
    data.block_on(shutdown(&mut peer, &mut calls));
}

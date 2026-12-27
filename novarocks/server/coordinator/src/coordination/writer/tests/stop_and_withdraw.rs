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

//! Neither the runtime nor the unlaunched-job guard may report a second withdrawal.

use super::*;
use crate::{
    rpc::{data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback},
    task_execution::send::tests::{bind, creation, env, roster, shutdown},
};
use novarocks_attempt::{effect::OperationIntent, input::WithdrawalOutcome};
use novarocks_coordination::send::PreparedSendBatch;

#[tokio::test]
async fn same_turn_withdrawal_of_a_queued_send_reports_once_and_never_reaches_the_worker() {
    for handed_off in [false, true] {
        let (mut core, id, batch, requests, payloads) = creation();
        let OperationIntent::CreationHeader {
            node_execution: node,
            ..
        } = *batch.header().unwrap()
        else {
            unreachable!()
        };
        let batch = PreparedSendBatch::resolve(id, &batch, &requests, &payloads).unwrap();
        let mut peer = Loopback::start().await;
        let mut data = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
        let client = env(&peer, node, &data);
        let mut roster = roster(node, client.clock.clone());
        let (mut state, mut job, mut reports) = bind(batch, &mut roster, client);
        assert!(state.withdraw());
        let fact = if handed_off {
            job.run().await;
            state
                .settle(reports.try_recv().unwrap(), &mut SendFailures::default())
                .unwrap()
        } else {
            let fact = job.cancel_before_launch(state);
            tokio::task::spawn_blocking(move || drop(job))
                .await
                .unwrap();
            fact
        };
        assert!(
            matches!(fact,ExecutorFact::Withdrawn{effect,outcome:WithdrawalOutcome::DefinitelyUnsent} if effect==id)
        );
        core.apply(MonotonicInstant::ORIGIN, AttemptInput::Executor(fact))
            .unwrap();
        assert!(reports.recv().await.is_none());
        assert!(peer.applied_requests().is_empty());
        shutdown(&mut peer, &mut data).await;
    }
}

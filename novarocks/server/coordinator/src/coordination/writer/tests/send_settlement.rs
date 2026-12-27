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

//! A local send panic preserves coordinator provenance. A broken RPC reply remains a protocol error.

use super::*;
use crate::{
    rpc::{data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback},
    task_execution::send::tests::{bind, creation, env, roster, shutdown},
};
use novarocks_attempt::{effect::OperationIntent, port_projection::project_failure};
use novarocks_coordination::send::PreparedSendBatch;
use novarocks_coordination_types::QueryFailureReason;
use novarocks_coordinator_rpc::transport::ApplyEvent;
use novarocks_execution_types::failure::FailureProjection;

#[tokio::test]
async fn only_actual_bad_replies_are_protocol_violations() {
    for panic_at in [
        Some(ApplyEvent::Materialize),
        Some(ApplyEvent::Submitted),
        None,
    ] {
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
        if panic_at.is_none() {
            peer.expect_duplicate_receipts();
        } else if panic_at == Some(ApplyEvent::Submitted) {
            peer.expect_transport_unknown();
        }
        let mut data = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
        let mut client = env(&peer, node, &data);
        client.client.observe = Some(Arc::new(move |event| {
            if Some(event) == panic_at {
                panic!("local send panic")
            }
        }));
        let mut roster = roster(node, client.clock.clone());
        let (mut state, job, mut reports) = bind(batch, &mut roster, client);
        let joined = tokio::spawn(job.run()).await;
        let panicked = joined.as_ref().is_err_and(tokio::task::JoinError::is_panic);
        assert_eq!(panicked, panic_at.is_some());
        let mut failures = SendFailures::default();
        let now = MonotonicInstant::from_origin(std::time::Duration::from_secs(1));
        while let Ok(report) = reports.try_recv() {
            assert_eq!(report.generation, id);
            if let Some(fact) = state.settle(report, &mut failures) {
                core.apply(now, AttemptInput::Executor(fact)).unwrap();
            }
        }
        for fact in state.missing(&mut failures, job_failure(panicked)) {
            core.apply(now, AttemptInput::Executor(fact)).unwrap();
        }
        let step = core.drive(now).unwrap();
        let first = step.round_result.unwrap().unwrap_err();
        let cause = project_failure(&first, &mut |r| failures.project_failure(r)).unwrap();
        assert_eq!(
            cause.input().fact(),
            if panicked {
                QueryFailureReason::ExecutorWorkerPanicked
            } else {
                QueryFailureReason::PreparationProtocol
            }
            .failure_fact()
        );
        assert_eq!(roster.transfer().len(), 1);
        assert!(peer.applied_requests().len() <= 1);
        shutdown(&mut peer, &mut data).await;
    }
}

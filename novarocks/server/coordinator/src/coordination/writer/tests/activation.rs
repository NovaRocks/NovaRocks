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

//! Cancellation closes business authority even if the activation result arrives later.

use super::{fixtures::Logical, *};
use crate::{
    coordination::supervision::tests::Rig,
    rpc::{data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback},
};
use novarocks_logical_execution::{
    effect::{BackendEffect, LogicalEffectBody},
    input::{ActionResult, BackendFact},
};

#[test]
fn cancellation_during_activation_does_not_start_the_attempt_or_replace_the_cause() {
    for success in [true, false] {
        let mut script = Logical::new(false);
        script.cancel();
        let first = script.core.facts().failure().unwrap().clone();
        let result = if success {
            ActionResult::Backend(BackendFact::AttemptActivated {
                activation: script.activation,
                root: None,
            })
        } else {
            logical::missing(StatementJob::Activate, script.activation)
        };
        script.result(result);
        script.apply(LogicalInput::ActionExited {
            action: script.action,
        });
        assert_eq!(
            script.core.facts().failure().unwrap().execution_failure(),
            first.execution_failure()
        );
        assert!(!script.core.facts().attempt().authority_open);
        assert!(!script.log.0.iter().any(|e| matches!(
            e.body,
            LogicalEffectBody::Backend(BackendEffect::RunAttempt { .. })
        )));
        assert!(!script.core.facts().retirable());
    }
}

/// Activation reads the shared clock on another thread. Its reading can be
/// later than the one the writer took before receiving the activated attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn an_attempt_activated_after_the_writer_read_its_clock_still_runs() {
    let data = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let mut rig = Rig::from_parts(data, Loopback::start().await);
    let mut case = rig.start(None).await;
    rig.worker(&case);
    case.slot().slot.with_prepared(|material| {
        let later = material
            .core
            .now()
            .saturating_add(std::time::Duration::from_millis(1));
        material.core.drive(later).unwrap();
    });
    case.launch();
    let response = tokio::time::timeout(std::time::Duration::from_secs(8), case.response())
        .await
        .expect("original response");
    assert!(response.is_ok(), "{response:?}");
    rig.finish(case, false).await;
    rig.drain(false).await;
}

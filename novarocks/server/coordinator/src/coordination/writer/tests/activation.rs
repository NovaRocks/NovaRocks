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

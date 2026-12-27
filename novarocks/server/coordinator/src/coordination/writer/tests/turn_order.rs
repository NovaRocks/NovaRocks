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

//! Verify effect order across the startup and cancellation inputs of a single step.

use super::{fixtures::Logical, *};
use novarocks_logical_execution::{
    effect::{BackendEffect as Backend, ConsumerEffect as Consumer, LogicalEffectBody as Effect},
    input::{ActionResult, GovernanceFact},
};

#[test]
fn output_precedes_consumer_failure_and_the_terminal_cut_precedes_cleanup() {
    let mut script = Logical::new(true);
    script.cancel();
    let register = script.log.0[0].action;
    script.apply(LogicalInput::ActionResult {
        action: register,
        result: ActionResult::Governance(GovernanceFact::RemoteTrackingStarted {
            activation: script.activation,
        }),
    });
    script.apply(LogicalInput::ActionExited { action: register });
    script.result(logical::missing(StatementJob::Activate, script.activation));
    script.apply(LogicalInput::ActionExited {
        action: script.action,
    });
    let action = script
        .log
        .0
        .iter()
        .find(|e| {
            matches!(
                e.body,
                Effect::Governance(
                    novarocks_logical_execution::effect::GovernanceEffect::SettleRemoteTracking { .. }
                )
            )
        })
        .unwrap()
        .action;
    script.apply(LogicalInput::ActionResult {
        action,
        result: ActionResult::Governance(GovernanceFact::RemoteTrackingSettled {
            activation: script.activation,
        }),
    });
    assert!(!script.log.0.iter().any(|e| matches!(
        e.body,
        Effect::Backend(Backend::FinishResources { .. } | Backend::AbandonResources { .. })
    )));
    script.apply(LogicalInput::ActionExited { action });
    let position = |test: fn(&Effect) -> bool| {
        script
            .log
            .0
            .iter()
            .position(|effect| test(&effect.body))
            .unwrap_or_else(|| panic!("missing output in {:?}", script.log.0))
    };
    let expose = position(|e| matches!(e, Effect::Consumer(Consumer::ExposeOutput { .. })));
    let failure = position(|e| matches!(e, Effect::Consumer(Consumer::PublishFailure(_))));
    let cut = position(|e| matches!(e, Effect::Backend(Backend::RecordTerminalCut { .. })));
    let release = position(|e| {
        matches!(
            e,
            Effect::Backend(Backend::AbandonResources { .. } | Backend::FinishResources { .. })
        )
    });
    assert!(expose < failure && cut < release);
}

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

//! Closing before or during protocol start precludes new business dispatch.

use super::fixtures::*;
use novarocks_attempt::{
    AttemptCore, Core, effect::EffectBody, input::AttemptInput, port_projection::failure_input,
    start::OperationSize,
};
use novarocks_coordination_types::{
    AttemptStopReason, ExecutionFailure, ExecutionFailureSite, LogicalToAttempt,
    LogicalToAttemptBody, QueryFailureReason,
};

use Step::{Bootstrap, Close, Drive, Run};

enum Step {
    Bootstrap,
    Close,
    Drive,
    Run,
}

fn close(order: &[Step]) {
    let input = start();
    let now = input.initial_now;
    let activation = input.activation.identity;
    let mut core = Core::new(input, |_| {
        Ok(OperationSize {
            request: 256,
            reply: 256,
        })
    })
    .unwrap();
    let stop = AttemptInput::Port(LogicalToAttempt {
        activation,
        body: LogicalToAttemptBody::Stop {
            reason: AttemptStopReason::LogicalExecutionFailed,
            failure: ExecutionFailure::from_input(failure_input(
                QueryFailureReason::PreparationProtocol,
                "close during activation",
                ExecutionFailureSite::Coordinator,
            )),
        },
    });
    let mut stopped = false;
    for action in order {
        match action {
            Bootstrap => core.apply(now, AttemptInput::Bootstrap).unwrap(),
            Run => core.apply(now, AttemptInput::StartProtocol).unwrap(),
            Close => {
                stopped = true;
                core.apply(now, stop.clone()).unwrap();
            }
            Drive => {
                let step = core.drive(now).unwrap();
                assert_eq!(step.stop_producing, stopped);
                assert!(!step.effects.iter().any(|effect| matches!(
                    effect.body,
                    EffectBody::SendBatch { .. }
                        | EffectBody::StartPump { .. }
                        | EffectBody::OpenSubscription(_)
                )));
            }
        }
    }
}

#[test]
fn original_protocol_close_before_run_is_not_ready_and_survives_source_drop() {
    close(&[Bootstrap, Drive, Close, Drive, Run, Drive]);
}

#[test]
fn original_protocol_close_between_watch_preflight_and_registration_survives_actual_actor_retirement()
 {
    close(&[Bootstrap, Drive, Close, Run, Drive, Drive]);
}

#[test]
fn actual_protocol_step_close_during_run_settles_before_original_input_retirement() {
    close(&[Bootstrap, Drive, Run, Close, Drive, Drive]);
}

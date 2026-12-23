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

//! Must-drain output waits for both participants, including a late failure after a successful seal.

use super::fixtures::*;
use novarocks_attempt::input::AttemptInput;
use novarocks_execution_types::TaskState;

fn sealed(strict: bool) -> Script {
    let mut script = Script::chain(strict);
    script.frame(script.status(script.root, TaskState::Finished, 4));
    script.apply(AttemptInput::Port(script.seal()));
    script.drive();
    assert_eq!(script.sealed(), Some(true), "{:?}", script.ports);
    script
}

#[test]
fn strict_completion_waits_for_writer_and_summary_in_both_orders() {
    for reverse in [false, true] {
        let mut script = sealed(true);
        assert!(script.terminal().is_none());
        let mut peers = script.siblings.clone();
        if reverse {
            peers.reverse();
        }
        for (index, peer) in peers.into_iter().enumerate() {
            script.frame(script.status(peer, TaskState::Finished, 4));
            script.drive();
            assert_eq!(
                script.terminal().is_some(),
                index == 1,
                "{:?}",
                script.ports
            );
        }
        assert!(matches!(script.terminal(), Some(Terminal::Completed)));
    }
}

#[test]
fn source_failure_and_cancellation_remain_distinct_after_sealing() {
    let mut failed = sealed(true);
    failed.frame(failed.failed(failed.siblings[0]));
    failed.drive();
    assert!(matches!(failed.terminal(), Some(Terminal::Failed(_))));
    let mut cancelled = sealed(true);
    cancelled.cancel();
    cancelled.drive();
    let Some(Terminal::Failed(novarocks_attempt::failure::AttemptFailure::Logical(original))) =
        cancelled.terminal()
    else {
        panic!(
            "expected the original governed failure: {:?}",
            cancelled.ports
        );
    };
    use novarocks_logical_execution::cancel::{LogicalCancellationReason, cancellation_decision};
    let expected = cancellation_decision(LogicalCancellationReason::Requested);
    assert_eq!(
        original.input(),
        expected.failure.execution_failure().unwrap()
    );
}

#[test]
fn demand_driven_completion_does_not_wait_for_unused_siblings() {
    let script = sealed(false);
    assert!(
        matches!(script.terminal(), Some(Terminal::Completed)),
        "{:?}",
        script.ports
    );
    let seal = script
        .ports
        .iter()
        .position(|p| matches!(p, Output::SealResult { .. }))
        .unwrap();
    let terminal = script
        .ports
        .iter()
        .position(|p| matches!(p, Output::AttemptTerminal(_)))
        .unwrap();
    assert!(seal < terminal);
}

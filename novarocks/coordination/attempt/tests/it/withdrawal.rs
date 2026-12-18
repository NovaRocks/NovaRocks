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

//! A withdrawal addresses one physical send and preserves possible earlier writes.

use super::fixtures::*;
use novarocks_attempt::{
    AttemptCore, effect::*, input::*, port_output::AttemptToLogicalBody as Output,
    port_projection::failure_input,
};
use novarocks_coordination_types::{
    AttemptIssueSettlement, AttemptStopReason, ExecutionFailure, ExecutionFailureSite,
    LogicalToAttempt, LogicalToAttemptBody, QueryFailureReason,
};
use std::collections::BTreeSet;
#[test]
fn stop_keeps_prefix_and_withdraws_only_unstarted_business() {
    let mut run = Run::start();
    let (first, batch) = run.first[0].clone();
    run.confirm(0);
    let original = ExecutionFailure::from_input(failure_input(
        QueryFailureReason::PreparationProtocol,
        "cancel original query",
        ExecutionFailureSite::Coordinator,
    ));
    let step = run.turn(
        run.sources.owner,
        AttemptInput::Port(LogicalToAttempt {
            activation: run.activation,
            body: LogicalToAttemptBody::Stop {
                reason: AttemptStopReason::LogicalExecutionFailed,
                failure: original,
            },
        }),
    );
    assert!(step.stop_producing);
    let ids: BTreeSet<_> = step
        .effects
        .iter()
        .filter_map(|e| match e.body {
            EffectBody::Withdraw { effect } => Some(effect),
            _ => None,
        })
        .collect();
    assert!(ids.contains(&first));
    assert_eq!(ids.len(), 3);
    let step = run.turn(
        run.sources.transport,
        AttemptInput::Executor(ExecutorFact::Withdrawn {
            effect: first,
            outcome: WithdrawalOutcome::TooLate,
        }),
    );
    assert!(step.stop_producing);
    let effects = run.send(first, lost(&batch.items()[0]));
    assert!(
        !effects
            .iter()
            .any(|e| matches!(e.body, EffectBody::SendBatch { .. }))
    );
}
#[test]
fn only_same_send_withdrawal_releases_the_current_establish_generation() {
    let mut run = Run::start();
    let (first, batch) = run.first[0].clone();
    let effects = run.send(first, lost(batch.header().unwrap()));
    assert!(effects.iter().any(|e|matches!(&e.body,EffectBody::Port(m) if matches!(m.body,Output::HeaderDispatch{send,settlement:AttemptIssueSettlement::TransportUnknown,..} if send==first))));
    run.send(first, lost(&batch.items()[0]));
    run.now = run.core.next_deadline().unwrap();
    let step = run.turn(run.sources.actor, AttemptInput::Timer);
    let next=step.effects.iter().find(|e|matches!(&e.body,EffectBody::SendBatch{batch:other} if other.backend==batch.backend)).unwrap();
    assert_ne!(next.id, first);
    let stale = run.turn(
        run.sources.transport,
        AttemptInput::Executor(ExecutorFact::Withdrawn {
            effect: first,
            outcome: WithdrawalOutcome::DefinitelyUnsent,
        }),
    );
    assert!(stale.effects.is_empty());
    let current = run.turn(
        run.sources.transport,
        AttemptInput::Executor(ExecutorFact::Withdrawn {
            effect: next.id,
            outcome: WithdrawalOutcome::DefinitelyUnsent,
        }),
    );
    assert!(current.effects.iter().any(|e|matches!(&e.body,EffectBody::Port(m) if matches!(m.body,Output::HeaderDispatch{send,settlement:AttemptIssueSettlement::DefinitelyUnsent,..} if send==next.id))));
}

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

//! Public-contract fixtures for the two part-three behavior axes. No legacy
//! reducer, permit, host owner or private core state is manufactured here.
use crate::support::*;
use novarocks_coordination_types::AttemptIssueSettlement;
use novarocks_execution_types::{NodeExecutionRef, TaskOperationId};

pub(crate) fn operation(tag: u64) -> TaskOperationId {
    OperationIds::new(IdSeed::new(u128::from(tag) + 1000, 100)).issue()
}
pub(crate) fn roster(count: u8) -> Vec<NodeExecutionRef> {
    (1..=count)
        .map(|i| super::node_execution(u128::from(i)))
        .collect()
}
pub(crate) fn with_roster(count: u8) -> (Fixture, Vec<NodeExecutionRef>) {
    let participants = roster(count);
    let mut initial = start(LogicalOutputMode::CompletionOnly);
    initial.first_attempt.node_executions = participants.clone().into_boxed_slice();
    let mut f = Fixture::with_start(initial);
    f.begin();
    (f, participants)
}
pub(crate) fn header(
    f: &mut Fixture,
    p: NodeExecutionRef,
    tag: u64,
    settlement: AttemptIssueSettlement,
) {
    f.port(AttemptToLogicalBody::HeaderDispatch {
        send: AttemptActionId::new(tag.try_into().unwrap()),
        node_execution: p,
        operation_id: operation(tag),
        settlement,
    });
}
pub(crate) fn no_finish(f: &Fixture) {
    assert!(!f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Governance(
            GovernanceEffect::ResolveObligation { .. } | GovernanceEffect::CompleteWorkOwner
        ) | LogicalEffectBody::Backend(BackendEffect::FinishResources { .. })
    )));
    assert!(!f.core.facts().protocol_join_ready());
}
pub(crate) fn ack_housekeeping(f: &mut Fixture) {
    while let Some(index) = f.effects.iter().position(|e| {
        matches!(
            e.body,
            LogicalEffectBody::Consumer(
                ConsumerEffect::PublishFailure(_) | ConsumerEffect::PublishCompletion
            ) | LogicalEffectBody::Backend(
                BackendEffect::RecordTerminalCut { .. } | BackendEffect::RetirePreparation
            )
        )
    }) {
        let effect = f.effects.remove(index);
        let result = match effect.body {
            LogicalEffectBody::Consumer(_) => ActionResult::Consumer(ConsumerFact::Applied),
            _ => ActionResult::Backend(BackendFact::Applied),
        };
        f.ack(effect.action, result);
    }
}

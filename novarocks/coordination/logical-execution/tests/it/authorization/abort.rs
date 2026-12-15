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

use crate::{fixtures::attempt::*, support::*};
use novarocks_coordination_types::AttemptIssueSettlement;
#[test]
fn authorized_establish_already_requires_exact_abort_before_any_transport_observation() {
    use novarocks_logical_execution::facts::{
        AbortParticipationIssueState, ParticipationClosureState,
    };
    let mut r = AttemptFixture::new(LogicalOutputMode::ResultStream);
    let issued = roster(1)
        .into_iter()
        .enumerate()
        .map(|(i, p)| {
            let grant = r.grant(activation(1), p, 10 + i as u8);
            r.issue(activation(1), p, grant, 10 + i as u8)
        })
        .collect::<Vec<_>>();
    let first = backend_failure(
        1,
        "original failure before any authorized transport handoff",
    );
    r.fail(activation(1), first.clone());
    assert!(issued.iter().all(|i| {
        r.f.core
            .facts()
            .participation(activation(1), i.participation)
            .unwrap()
            .abort_authorizations
            == 0
    }));
    r.f.acknowledge_original_read_close(activation(1));
    let before=issued.iter().map(|i| {
        let fact=r.f.core.facts().participation(activation(1),i.participation).unwrap();
        assert_eq!(fact.closure,ParticipationClosureState::AbortPending);
        assert_eq!(fact.abort_authorizations,1);
        assert_eq!(fact.abort_issue_state,Some(AbortParticipationIssueState::AwaitingSettlement));
        assert!(fact.abort_operation.is_some());
        assert!(r.f.effects.iter().any(|e| matches!(&e.body,LogicalEffectBody::AttemptPort(message) if message.activation==activation(1)&&matches!(&message.body,LogicalToAttemptBody::Abort{action,request} if request.participation()==i.participation && Some(request.envelope().operation_id())==fact.abort_operation && Some(*action)==fact.current_abort_action))));
        fact
    }).collect::<Vec<_>>();
    for (i, original) in issued.into_iter().zip(before) {
        r.settle(i, AttemptIssueSettlement::TransportOwned).unwrap();
        r.settle(i, AttemptIssueSettlement::TransportUnknown)
            .unwrap();
        let after =
            r.f.core
                .facts()
                .participation(activation(1), i.participation)
                .unwrap();
        assert_eq!(after.abort_operation, original.abort_operation);
        assert_eq!(after.abort_authorizations, 1);
        assert_eq!(
            after.abort_issue_state,
            Some(AbortParticipationIssueState::AwaitingSettlement)
        );
        assert_eq!(after.current_abort_action, original.current_abort_action);
        assert_eq!(after.closure, ParticipationClosureState::AbortPending);
    }

    assert_eq!(
        r.f.core.facts().conclusion(),
        Some(LogicalConclusion::Failed)
    );
    assert_eq!(
        r.f.core.facts().attempt().accepted_failure,
        Some(first.input())
    );
}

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

use crate::fixtures::*;
use novarocks_execution_types::{AbortCause, NodeExecutionState, OperationOutcome};
use novarocks_worker_decisions::{
    node_execution::{
        NodeExecutionAbortOrigin, NodeExecutionClose, NodeExecutionCommand, NodeExecutionEffect,
        NodeExecutionInput, RequestResult,
    },
    observation::SubscriptionId,
};

fn binding(generation: u64, open: bool) -> NodeExecutionInput {
    let node_execution = node_execution();
    let id = SubscriptionId(generation);
    if open {
        NodeExecutionInput::SubscriptionOpened {
            node_execution,
            id,
            generation,
        }
    } else {
        NodeExecutionInput::SubscriptionEnded {
            node_execution,
            id,
            generation,
        }
    }
}

#[test]
fn stale_streams_cannot_reset_abandonment_or_displace_the_current_generation() {
    let mut c = core();
    let mut port = Port::default();
    activate(&mut c, &mut port);
    assert_eq!(c.unobserved_since(), Some(at(0)));
    for (now, generation, open) in [
        (2, 1, true),
        (29, 2, true),
        (30, 1, false),
        (71, 1, true),
        (91, 1, false),
    ] {
        c.handle(at(now), binding(generation, open), &mut port)
            .unwrap();
        assert_eq!(c.abandonment_deadline(), None);
    }
    assert_eq!(c.current_subscription(), Some((2, SubscriptionId(2))));
    for (now, generation, open) in [
        (101, 2, false),
        (102, 1, false),
        (103, 2, false),
        (104, 2, true),
    ] {
        c.handle(at(now), binding(generation, open), &mut port)
            .unwrap();
        assert_eq!(c.abandonment_deadline(), Some(at(131)));
    }
    c.handle(at(131), NodeExecutionInput::Tick, &mut port)
        .unwrap();
    assert_eq!(
        c.close(),
        Some(NodeExecutionClose::Abort(
            NodeExecutionAbortOrigin::LocalAbandonment
        ))
    );
    assert_eq!(c.retention_origin().unwrap().expires_at(), at(251));
}

#[test]
fn valid_access_before_timeout_moves_only_the_abandonment_deadline() {
    let mut c = core();
    let mut port = Port::default();
    activate(&mut c, &mut port);
    for now in [1, 20, 40, 63] {
        c.handle(
            at(now),
            NodeExecutionInput::Accessed {
                node_execution: node_execution(),
            },
            &mut port,
        )
        .unwrap();
        assert_eq!(c.abandonment_deadline(), Some(at(now + 30)));
    }
    let late = c.handle(at(93), binding(1, true), &mut port).unwrap();
    assert_eq!(c.state(), NodeExecutionState::Aborting);
    assert!(late.effects.iter().any(|e| matches!(
        e,
        NodeExecutionEffect::CloseExternalAdmission { close, .. }
            if close.abort_cause() == Some(AbortCause::Abandoned)
    )));
    assert_eq!(c.retention_origin().unwrap().closed_at(), at(93));
}

#[test]
fn release_is_acknowledged_once_and_retention_expires_even_with_a_slow_loader() {
    let mut c = core();
    let mut port = Port::default();
    activate(&mut c, &mut port);
    create(&mut c, &mut port, 1);
    let released = c
        .apply_fixture(
            at(3),
            rpc(operation(3), NodeExecutionCommand::Release),
            &mut port,
        )
        .unwrap();
    assert_eq!(
        released.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Accepted)
    );
    assert!(
        released
            .effects
            .iter()
            .any(|e| matches!(e, NodeExecutionEffect::ApplyTaskClose { .. }))
    );
    assert!(
        !released
            .effects
            .iter()
            .any(|e| matches!(e, NodeExecutionEffect::ReleaseHost { .. }))
    );
    let origin = c.retention_origin().unwrap();
    for (n, cmd) in [
        (4, NodeExecutionCommand::Release),
        (
            5,
            NodeExecutionCommand::Abort {
                cause: AbortCause::QueryFailed,
            },
        ),
    ] {
        let again = c
            .apply_fixture(at(n.into()), rpc(operation(n), cmd), &mut port)
            .unwrap();
        assert_eq!(
            again.requests[0].result,
            RequestResult::Outcome(OperationOutcome::NodeExecutionTerminalReceipt)
        );
        assert!(again.effects.is_empty());
        assert_eq!(c.retention_origin(), Some(origin));
    }
    c.handle(at(123), NodeExecutionInput::Tick, &mut port)
        .unwrap();
    assert_eq!(c.state(), NodeExecutionState::Gone);
    assert!(c.task(task(1)).is_some());
}

#[test]
fn domain_conflicts_and_expired_access_do_not_extend_a_pending_timeout() {
    use novarocks_execution_types::{ContentFingerprint, DomainVersion};
    use novarocks_worker_decisions::{
        creation::{PayloadId, RequestReplyTag},
        domain::NodeExecutionDomainInput,
    };
    let mut c = core();
    let mut port = Port::default();
    activate(&mut c, &mut port);
    let invalid = NodeExecutionCommand::UpdateNodeExecution {
        payload: PayloadId(3),
        update: NodeExecutionDomainInput::Filter {
            version: DomainVersion::FIRST,
            fingerprint: ContentFingerprint::from_bytes([98; 16]),
        },
    };
    let conflict = c
        .apply_fixture(at(29), rpc(operation(2), invalid), &mut port)
        .unwrap();
    assert_eq!(
        conflict.requests[0].result,
        RequestResult::Outcome(OperationOutcome::DomainConflict)
    );
    assert_eq!(c.abandonment_deadline(), Some(at(30)));
    c.handle_request(
        at(30),
        RequestReplyTag {
            operation: operation(9),
            deadline: at(30),
            token: std::num::NonZeroU64::MIN,
        },
        NodeExecutionCommand::Release,
        &mut port,
    )
    .unwrap();
    assert_eq!(
        c.close(),
        Some(NodeExecutionClose::Abort(
            NodeExecutionAbortOrigin::LocalAbandonment
        ))
    );
}

#[test]
fn host_release_is_local_and_later_than_the_protocol_reply() {
    let mut c = core();
    let mut port = Port::default();
    activate(&mut c, &mut port);
    let ack = c
        .apply_fixture(
            at(1),
            rpc(operation(7), NodeExecutionCommand::Release),
            &mut port,
        )
        .unwrap();
    assert_eq!(
        ack.requests[0].result,
        RequestResult::Outcome(OperationOutcome::Accepted)
    );
    assert!(
        ack.effects
            .iter()
            .all(|e| !matches!(e, NodeExecutionEffect::LocalHostReleased { .. }))
    );
    let sealed = c
        .handle(
            at(2),
            NodeExecutionInput::RuntimeFiltersSealed {
                node_execution: node_execution(),
            },
            &mut port,
        )
        .unwrap();
    assert!(
        sealed
            .effects
            .iter()
            .any(|e| matches!(e, NodeExecutionEffect::ReleaseHost { .. }))
    );
    let exited = c
        .handle(at(3), NodeExecutionInput::HostReleased, &mut port)
        .unwrap();
    assert!(exited.requests.is_empty());
    assert_eq!(
        exited.effects,
        vec![NodeExecutionEffect::LocalHostReleased {
            node_execution: node_execution(),
            close_epoch: c.generation(),
            abort_observation: None
        }]
    );
    assert!(!c.is_compact_retained());
}

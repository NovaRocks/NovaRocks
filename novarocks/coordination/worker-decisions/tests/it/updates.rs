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

use super::node_support::*;
use novarocks_execution_types::{
    CredentialEpoch, DomainProgression, ExchangeEdgeId, NodeExecutionDomainReceipt, PlanNodeId,
    SplitOffer, SplitProgress, SplitSequence, SplitWatermark, TaskDomainApplication,
    TaskDomainReceipt,
};
use novarocks_worker_decisions::{
    domain::{CredentialInput, NodeExecutionDomainInput, TaskDomainInput},
    node_execution::TaskUpdateRefusal,
};

fn filter(version: u64, byte: u8) -> TaskDomainInput {
    TaskDomainInput::Filter {
        version: DomainVersion::new(version).unwrap(),
        fingerprint: ContentFingerprint::from_bytes([byte; 16]),
    }
}
fn send(update: TaskDomainInput) -> Command {
    Command::UpdateTask {
        task: task(1),
        payload: PayloadId(7),
        update,
    }
}
fn apply(effects: &[Effect], expected: &TaskDomainInput) -> NonZeroU64 {
    let [
        Effect::ApplyTaskDomain {
            request, change, ..
        },
    ] = effects
    else {
        panic!("missing unique application: {effects:?}")
    };
    assert_eq!(change, expected);
    *request
}
fn complete(operation: NonZeroU64) -> Input {
    Input::UpdateApplied {
        task: task(1),
        operation,
        result: Ok(TaskDomainApplication::Applied),
    }
}
fn edge(n: u32) -> ExchangeEdgeId {
    ExchangeEdgeId::new(n).unwrap()
}
fn with_scan() -> Model {
    let mut m = Model::active();
    let mut creation = create(1);
    if let Command::Create { shape, .. } = &mut creation {
        shape.edges = [edge(1), edge(2), edge(3)].into();
        shape.destinations = [(edge(2), task(2)), (edge(2), task(3)), (edge(3), task(3))].into();
    }
    m.command(creation);
    m.send(Input::Installed {
        task: task(1),
        withdrawable_edges: [edge(1), edge(2)].into(),
        split_progress: vec![SplitProgress {
            plan_node_id: PlanNodeId::new(3).unwrap(),
            received_through: None,
            dequeued_through: None,
            queued_items: 0,
            queued_bytes: 0,
            window_bytes: 128,
            closed: false,
        }]
        .into(),
    });
    m.send(Input::ReadyToRun { task: task(1) });
    m
}
fn split(offer: SplitOffer) -> TaskDomainInput {
    TaskDomainInput::Split {
        node: PlanNodeId::new(3).unwrap(),
        offer,
    }
}
fn batch(first: u64, last: u64) -> SplitOffer {
    SplitOffer::Batch {
        first: SplitSequence::new(first).unwrap(),
        last: SplitSequence::new(last).unwrap(),
        no_more: false,
    }
}
fn split_result(operation: NonZeroU64, watermark: SplitWatermark, no_demand: bool) -> Input {
    Input::UpdateApplied {
        task: task(1),
        operation,
        result: Ok(TaskDomainApplication::Split {
            watermark,
            no_demand,
        }),
    }
}
fn withdraw() -> TaskDomainInput {
    TaskDomainInput::Close {
        destinations: vec![(edge(2), task(2))],
    }
}

#[test]
fn withdrawal_overtakes_a_blocked_split_and_the_receipt_preserves_actual_no_demand() {
    let mut m = with_scan();
    let offer = split(batch(1, 5));
    let first = apply(&m.command(send(offer.clone())), &offer);
    let close = apply(&m.command(send(withdraw())), &withdraw());
    expect(&m.send(complete(close)), OperationOutcome::Accepted);
    expect(&m.command(send(withdraw())), OperationOutcome::Idempotent);
    let prefix = SplitWatermark::empty().apply_offer(batch(1, 2));
    let result = m.send(split_result(first, prefix, true));
    assert!(
        matches!(reply(&result).body.as_ref(), Body::TaskDomain { receipt, .. }
        if matches!(receipt.as_ref(), TaskDomainReceipt::SplitAssignment(r) if r.watermark() == prefix && r.no_demand()))
    );
    m.send(Input::ApplyExited { task: task(1) });
    expect(
        &m.command(send(split(batch(1, 2)))),
        OperationOutcome::Idempotent,
    );
    assert!(matches!(
        reply(&m.command(send(split(batch(4, 5))))).body.as_ref(),
        Body::Domain(_)
    ));
}

#[test]
fn a_replay_waits_for_the_same_result_with_an_independent_deadline() {
    let mut m = with_scan();
    let offer = split(batch(1, 3));
    let first = apply(&m.rpc(31, 2, send(offer.clone())), &offer);
    assert!(m.rpc(31, 8, send(offer.clone())).is_empty());
    assert!(m.rpc(31, 9, send(offer)).is_empty());
    let timed_out = m.due(2, 0, false);
    assert_eq!(reply(&timed_out).request.token, first);
    assert_eq!(
        reply(&timed_out).result,
        RequestResult::TimeoutWhileAccepted
    );
    let result = m.send(split_result(
        first,
        SplitWatermark::empty().apply_offer(batch(1, 1)),
        true,
    ));
    let replies: Vec<_> = replies(&result).collect();
    assert_eq!(replies.len(), 2);
    assert!(std::sync::Arc::ptr_eq(&replies[0].body, &replies[1].body));
    assert_ne!(replies[0].request.token, replies[1].request.token);
    assert!(
        replies
            .iter()
            .all(|r| r.result == RequestResult::Outcome(OperationOutcome::Accepted))
    );
}

#[test]
fn abort_keeps_the_original_pending_request_but_retirement_requires_its_actual_join() {
    let mut m = with_scan();
    let offer = split(batch(1, 3));
    let operation = apply(&m.command(send(offer.clone())), &offer);
    expect(&m.command(abort()), OperationOutcome::Accepted);
    assert_eq!(retirement(&m.finish(false)), None);
    let result = m.send(split_result(
        operation,
        SplitWatermark::empty().apply_offer(batch(1, 2)),
        false,
    ));
    expect(&result, OperationOutcome::Accepted);
    assert_eq!(retirement(&result), None);
    assert_eq!(m.state(1), TaskState::Aborted);
    let joined = m.send(Input::ApplyExited { task: task(1) });
    assert_eq!(
        retirement(&joined),
        Some(TaskIngressRetirement::FailureStop)
    );
    assert!(matches!(
        m.send(exited(1)).last(),
        Some(Effect::ReleaseHost)
    ));
}

#[test]
fn application_failure_arrives_before_its_typed_refusal_and_does_not_revive_a_stopped_task() {
    let mut m = Model::running();
    let operation = apply(&m.command(send(filter(1, 8))), &filter(1, 8));
    m.send(propose([completion_failure(42)]));
    let result = m.send(Input::UpdateApplied {
        task: task(1),
        operation,
        result: Err(TaskUpdateRefusal::Domain(refusal())),
    });
    assert_eq!(reply(&result).body.as_ref(), &Body::Domain(*refusal()));
    assert_eq!(m.state(1), TaskState::Failing);
    m.send(Input::ApplyExited { task: task(1) });
    expect(
        &m.command(send(filter(2, 4))),
        OperationOutcome::TerminalRejected,
    );
}

#[test]
fn expired_waiting_updates_never_start_including_at_the_exact_join_time() {
    let mut m = Model::running();
    let first = apply(&m.command(send(filter(1, 3))), &filter(1, 3));
    assert!(m.rpc(31, 10, send(filter(2, 3))).is_empty());
    expect(&m.send(complete(first)), OperationOutcome::Accepted);
    m.now = at(10);
    let join = m.send(Input::ApplyExited { task: task(1) });
    expect(&join, OperationOutcome::OperationTimedOut);
    assert_eq!(join.len(), 1);
    expect(
        &m.rpc(33, 9, send(filter(3, 3))),
        OperationOutcome::OperationTimedOut,
    );
    apply(&m.command(send(filter(2, 3))), &filter(2, 3));
}

#[test]
fn updates_require_installation_but_different_tasks_can_apply_independently() {
    let mut m = Model::active();
    m.command(create(1));
    expect(
        &m.command(send(filter(1, 3))),
        OperationOutcome::InvalidStateOrRequest,
    );
    m.send(install(1));
    let first = apply(&m.command(send(filter(1, 3))), &filter(1, 3));
    m.command(create(2));
    m.send(install(2));
    let second = apply(
        &m.command(Command::UpdateTask {
            task: task(2),
            payload: PayloadId(8),
            update: filter(1, 3),
        }),
        &filter(1, 3),
    );
    assert_ne!(first, second);
    expect(
        &m.send(Input::UpdateApplied {
            task: task(2),
            operation: second,
            result: Ok(TaskDomainApplication::Applied),
        }),
        OperationOutcome::Accepted,
    );
    expect(&m.send(complete(first)), OperationOutcome::Accepted);
}

#[test]
fn seal_is_idempotent_and_later_input_conflicts_without_a_new_application() {
    let mut m = with_scan();
    let seal = split(SplitOffer::Seal);
    let first = apply(&m.command(send(seal.clone())), &seal);
    m.send(split_result(
        first,
        SplitWatermark::empty().apply_offer(SplitOffer::Seal),
        false,
    ));
    m.send(Input::ApplyExited { task: task(1) });
    expect(&m.command(send(seal)), OperationOutcome::Idempotent);
    assert!(matches!(
        reply(&m.command(send(split(batch(1, 1))))).body.as_ref(),
        Body::Domain(_)
    ));
}

#[test]
fn edge_updates_validate_the_entire_set_and_apply_only_the_delta() {
    let mut m = with_scan();
    let [a, b, strict] = [edge(1), edge(2), edge(3)];
    let x = (b, task(2));
    let y = (b, task(3));
    let open = |edges| TaskDomainInput::Open { edges };
    let close = |destinations| TaskDomainInput::Close { destinations };
    for bad in [
        open(vec![a, edge(9)]),
        close(vec![x, (strict, task(3))]),
        close(vec![x, (b, task(4))]),
    ] {
        assert!(matches!(
            reply(&m.command(send(bad))).body.as_ref(),
            Body::Domain(_)
        ));
    }
    for first in [open(vec![a]), close(vec![x])] {
        let token = apply(&m.command(send(first.clone())), &first);
        m.send(complete(token));
    }
    for (request, delta, expected) in [
        (
            open(vec![a, b]),
            open(vec![b]),
            TaskDomainReceipt::OpenExchangeEdges { opened: vec![a, b] },
        ),
        (
            close(vec![x, y]),
            close(vec![y]),
            TaskDomainReceipt::CloseExchangeDestination {
                destinations: vec![x, y],
            },
        ),
    ] {
        let token = apply(&m.command(send(request.clone())), &delta);
        for (answer, outcome) in [
            (m.send(complete(token)), OperationOutcome::Accepted),
            (m.command(send(request)), OperationOutcome::Idempotent),
        ] {
            assert!(
                matches!(reply(&answer).body.as_ref(), Body::TaskDomain { outcome: result, receipt } if *result == outcome && **receipt == expected)
            );
        }
    }
}

#[test]
fn filter_replay_conflict_and_older_receipts_retain_the_last_applied_content() {
    let mut m = Model::running();
    let token = apply(&m.command(send(filter(7, 4))), &filter(7, 4));
    m.send(complete(token));
    m.send(Input::ApplyExited { task: task(1) });
    for (version, want) in [
        (7, DomainProgression::Idempotent),
        (5, DomainProgression::Older),
    ] {
        let result = m.command(send(filter(version, 4)));
        assert!(
            matches!(reply(&result).body.as_ref(), Body::TaskDomain { receipt, .. }
            if matches!(receipt.as_ref(), TaskDomainReceipt::TaskDynamicFilter { accepted_version, progression }
                if accepted_version.get()==7 && *progression==want))
        );
    }
    assert!(matches!(
        reply(&m.command(send(filter(7, 5)))).body.as_ref(),
        Body::Domain(_)
    ));
}

/// The header applied version 1 with content `[2; 16]`.
#[test]
fn shared_filter_replay_and_conflict_keep_the_applied_content() {
    let shared = |version, byte| Command::UpdateNodeExecution {
        payload: PayloadId(9),
        update: NodeExecutionDomainInput::Filter {
            version: DomainVersion::new(version).unwrap(),
            fingerprint: ContentFingerprint::from_bytes([byte; 16]),
        },
    };
    let mut m = Model::active();
    // The host installs content only for `Apply`; it still settles a replay.
    // The last replay proves that the conflict replaced nothing.
    for (version, byte, want) in [
        (3, 4, DomainProgression::Apply),
        (3, 4, DomainProgression::Idempotent),
        (2, 4, DomainProgression::Older),
    ] {
        settle_shared_filter(&mut m, shared(version, byte), want);
    }
    let effects = m.command(shared(3, 5));
    assert!(matches!(reply(&effects).body.as_ref(), Body::Domain(_)));
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::ApplyNodeExecutionDomain { .. })),
        "{effects:?}"
    );
    settle_shared_filter(&mut m, shared(3, 4), DomainProgression::Idempotent);
}

fn settle_shared_filter(m: &mut Model, command: Command, want: DomainProgression) {
    let effects = m.command(command);
    let [
        Effect::ApplyNodeExecutionDomain {
            request,
            progression,
            ..
        },
    ] = effects.as_slice()
    else {
        panic!("missing unique settlement: {effects:?}")
    };
    assert_eq!(*progression, want);
    let settled = m.send(Input::SharedUpdateApplied {
        operation: *request,
        result: Ok(()),
    });
    m.send(Input::SharedApplyExited);
    let Body::NodeExecutionDomain { receipt, .. } = reply(&settled).body.as_ref() else {
        panic!("missing domain receipt: {settled:?}")
    };
    assert!(
        matches!(
            receipt,
            NodeExecutionDomainReceipt::SharedDynamicFilter { accepted_version, progression }
                if accepted_version.is_some_and(|accepted| accepted.get() == 3) && *progression == want
        ),
        "{receipt:?}"
    );
}

fn credential(epoch: u64, resource: u64) -> Command {
    Command::UpdateNodeExecution {
        payload: PayloadId(resource),
        update: NodeExecutionDomainInput::Credential(CredentialInput {
            credential_domain_id: semantics().credential_domain_id,
            epoch: CredentialEpoch::new(epoch).unwrap(),
            current_resource: 101,
            replacement_resource: resource,
            same_material: false,
        }),
    }
}

#[test]
fn a_credential_update_before_materialization_cannot_reach_the_instance() {
    let mut m = Model::establishing();
    let effects = m.command(credential(2, 102));
    expect(&effects, OperationOutcome::NotReady);
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::ApplyNodeExecutionDomain { .. }))
    );
}

#[test]
fn credentials_advance_on_success_and_waiters_compare_against_the_committed_resource() {
    let mut m = Model::active();
    let first = m.command(credential(2, 102));
    let [Effect::ApplyNodeExecutionDomain { request, .. }] = first.as_slice() else {
        panic!()
    };
    assert!(m.command(credential(2, 103)).is_empty());
    assert_eq!(m.core.current_credential().unwrap().resource, 101);
    m.send(Input::SharedUpdateApplied {
        operation: *request,
        result: Ok(()),
    });
    assert_eq!(m.core.current_credential().unwrap().resource, 102);
    let done = m.send(Input::SharedApplyExited);
    let [
        Effect::CompareCredential {
            request, expected, ..
        },
    ] = done.as_slice()
    else {
        panic!()
    };
    assert_eq!(expected.resource, 102);
    let compared = m.send(Input::CredentialCompared {
        operation: *request,
        same_material: true,
    });
    assert!(matches!(
        &compared[..],
        [Effect::ApplyNodeExecutionDomain {
            progression: DomainProgression::Idempotent,
            ..
        }]
    ));
}

#[test]
fn application_panics_are_typed_and_scoped_to_their_owner() {
    let mut m = Model::running();
    m.command(send(filter(1, 2)));
    let failure = m.send(Input::JobPanicked(JobPanic::Apply {
        task: task(1),
        failure: Box::new(completion_failure(1)),
        refusal: refusal(),
    }));
    assert_eq!(reply(&failure).body.as_ref(), &Body::Domain(*refusal()));
    assert_eq!(m.state(1), TaskState::Failing);
    assert_eq!(m.core.state(), NodeExecutionState::Active);
    m.command(credential(2, 102));
    let shared = m.send(Input::JobPanicked(JobPanic::ApplyShared {
        refusal: refusal(),
    }));
    assert_eq!(reply(&shared).body.as_ref(), &Body::Domain(*refusal()));
    assert_eq!(m.core.current_credential().unwrap().resource, 101);
    assert_eq!(m.core.state(), NodeExecutionState::Aborting);
}

#[test]
fn shared_apply_and_its_join_are_both_required_before_releasing_the_host() {
    let mut m = Model::active();
    let first = m.command(credential(2, 102));
    let [Effect::ApplyNodeExecutionDomain { request, .. }] = first.as_slice() else {
        panic!()
    };
    m.command(Command::Release);
    let result = m.send(Input::SharedUpdateApplied {
        operation: *request,
        result: Ok(()),
    });
    assert!(matches!(result.as_slice(), [Effect::Reply(_)]));
    assert!(matches!(
        m.send(Input::SharedApplyExited).as_slice(),
        [Effect::ReleaseHost]
    ));
}

#[test]
fn replays_waiting_behind_an_earlier_application_share_the_actual_split_prefix() {
    let mut m = with_scan();
    let first = apply(&m.command(send(filter(1, 3))), &filter(1, 3));
    let offer = split(batch(1, 10));
    assert!(m.rpc(23, 40, send(offer.clone())).is_empty());
    assert!(m.rpc(23, 30, send(offer.clone())).is_empty());
    expect(&m.send(complete(first)), OperationOutcome::Accepted);
    let token = apply(&m.send(Input::ApplyExited { task: task(1) }), &offer);
    let prefix = SplitWatermark::empty().apply_offer(batch(1, 3));
    let returned = m.send(split_result(token, prefix, true));
    let answers: Vec<_> = replies(&returned).collect();
    assert_eq!(answers.len(), 2);
    assert!(std::sync::Arc::ptr_eq(&answers[0].body, &answers[1].body));
    assert!(m.send(Input::ApplyExited { task: task(1) }).is_empty());
}

#[test]
fn a_terminated_application_replies_with_its_original_task_rejection() {
    let mut m = Model::running();
    let token = apply(&m.command(send(filter(1, 3))), &filter(1, 3));
    m.command(abort());
    m.finish(false);
    let result = m.send(Input::UpdateApplied {
        task: task(1),
        operation: token,
        result: Err(TaskUpdateRefusal::Terminal),
    });
    expect(&result, OperationOutcome::TerminalRejected);
    assert_eq!(reply(&result).request.token, token);
    assert_eq!(m.state(1), TaskState::Aborted);
    assert_eq!(
        retirement(&m.send(Input::ApplyExited { task: task(1) })),
        Some(TaskIngressRetirement::FailureStop)
    );
}

#[test]
fn late_queued_shared_update_cannot_restart_after_an_earlier_application() {
    let mut m = Model::active();
    let first = m.command(credential(2, 102));
    let [Effect::ApplyNodeExecutionDomain { request, .. }] = first.as_slice() else {
        panic!()
    };
    assert!(m.rpc(23, 5, credential(3, 103)).is_empty());
    m.send(Input::SharedUpdateApplied {
        operation: *request,
        result: Ok(()),
    });
    m.now = at(5);
    let joined = m.send(Input::SharedApplyExited);
    expect(&joined, OperationOutcome::OperationTimedOut);
    assert_eq!(joined.len(), 1);
    assert_eq!(m.core.current_credential().unwrap().resource, 102);
}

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

use super::fixtures::{at, bytes, node_execution, task};
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_execution_types::{
    AbortCause, AttemptId, NodeExecutionRef, NodeExecutionState, OperationOutcome,
    ProtocolRetention, QueryExecutionId, QueryId,
};
use novarocks_worker_decisions::{
    control::ControlReplyBody,
    control::{ControlCore, Effect, Input, Instance, Report, Request},
    node_execution::{CoreError, NodeExecutionReplyBody, RequestResult},
};
use std::time::Duration;

fn core() -> ControlCore {
    ControlCore::new(node_execution().worker_process_id(), at(0))
}

fn abort(cause: AbortCause, seconds: u64) -> Request {
    let retention = ProtocolRetention::new(Duration::from_secs(seconds)).unwrap();
    Request::Abort(cause, retention)
}

fn apply(core: &mut ControlCore, now: u64, input: Input) -> Vec<Effect> {
    let mut effects = Vec::new();
    core.handle(at(now), input, &mut effects).unwrap();
    effects
}

fn miss(node: NodeExecutionRef, request: Request) -> Input {
    Input::Miss {
        node,
        request,
        deadline: at(100),
    }
}

fn elect(core: &mut ControlCore, now: u64, node: NodeExecutionRef) -> Instance {
    match apply(core, now, miss(node, Request::Header)).as_slice() {
        [Effect::Establish(instance)] => *instance,
        other => panic!("unexpected establishment: {other:?}"),
    }
}

fn answer(effects: &[Effect]) -> OperationOutcome {
    match effects {
        [Effect::Reply(ControlReplyBody::Verdict(RequestResult::Outcome(outcome)))] => *outcome,
        [Effect::Reply(ControlReplyBody::CreateNodeExecution(body))] => {
            let NodeExecutionReplyBody::Verdict(RequestResult::Outcome(outcome)) = body.as_ref()
            else {
                panic!("expected a create refusal")
            };
            *outcome
        }
        other => panic!("unexpected reply: {other:?}"),
    }
}

fn assert_abort(effects: &[Effect], expected: OperationOutcome) {
    let [Effect::Reply(ControlReplyBody::NodeExecution(ack))] = effects else {
        panic!("missing early abort: {effects:?}")
    };
    assert_eq!(ack.outcome, expected);
    assert_eq!(ack.receipt.node_execution(), node_execution());
    assert_eq!(ack.receipt.state(), NodeExecutionState::TerminalRetained);
    assert_eq!(
        ack.receipt.termination_cause(),
        Some(AbortCause::QueryFailed)
    );
}

#[test]
fn a_header_published_after_lookup_wins_the_recheck_for_all_four_requests() {
    let mut c = core();
    let node = node_execution();
    let instance = elect(&mut c, 0, node);
    for request in [
        Request::Create(task(1)),
        abort(AbortCause::QueryFailed, 10),
        Request::Release,
        Request::Header,
    ] {
        assert_eq!(
            apply(&mut c, 1, miss(node, request)),
            [Effect::Forward(instance)]
        );
    }
    assert!(c.next_due().is_none());
}

#[test]
fn release_then_abort_then_release_retains_one_cause_until_the_original_deadline() {
    let mut c = core();
    let node = node_execution();
    for request in [Request::Create(task(1)), Request::Release] {
        assert_eq!(
            answer(&apply(&mut c, 1, miss(node, request))),
            OperationOutcome::NodeExecutionNotEstablished
        );
        assert!(c.next_due().is_none());
    }
    assert_abort(
        &apply(&mut c, 2, miss(node, abort(AbortCause::QueryFailed, 10))),
        OperationOutcome::Accepted,
    );
    for request in [
        Request::Release,
        Request::Header,
        abort(AbortCause::PeerTaskFailed, 60),
    ] {
        assert_abort(
            &apply(&mut c, 11, miss(node, request)),
            OperationOutcome::NodeExecutionTerminalReceipt,
        );
    }
    assert_eq!(
        answer(&apply(&mut c, 11, miss(node, Request::Create(task(1))))),
        OperationOutcome::NodeExecutionTerminalReceipt
    );
    assert_eq!(c.next_due(), Some(at(12)));
    elect(&mut c, 12, node);
    assert!(c.next_due().is_none());
}

#[test]
fn a_creation_inside_the_retention_of_an_early_abort_meets_the_original_decision() {
    let mut c = core();
    let node = node_execution();
    assert_abort(
        &apply(&mut c, 0, miss(node, abort(AbortCause::QueryFailed, 15))),
        OperationOutcome::Accepted,
    );
    for now in [6, 14] {
        assert_abort(
            &apply(&mut c, now, miss(node, Request::Header)),
            OperationOutcome::NodeExecutionTerminalReceipt,
        );
        assert_eq!(
            answer(&apply(&mut c, now, miss(node, Request::Create(task(1))))),
            OperationOutcome::NodeExecutionTerminalReceipt
        );
        assert_eq!(c.next_due(), Some(at(15)));
        assert_eq!(c.inventory().directory_records, 1);
    }
    apply(&mut c, 15, Input::Tick);
    assert_eq!(c.inventory().directory_records, 0);
}

#[test]
fn a_drain_publishes_its_flag_before_notifying_nodes_and_refuses_further_headers() {
    let node = node_execution();
    let mut c = core();
    let instance = elect(&mut c, 1, node);
    assert_eq!(
        apply(&mut c, 1, Input::Drain),
        [Effect::PublishDrain, Effect::Drain(instance)]
    );
    assert_eq!(
        answer(&apply(&mut c, 1, miss(node, Request::Header))),
        OperationOutcome::Gone
    );
    assert_eq!(
        apply(&mut c, 1, miss(node, Request::Release)),
        [Effect::Forward(instance)]
    );
    let mut c = core();
    assert_eq!(apply(&mut c, 1, Input::Drain), [Effect::PublishDrain]);
    assert_eq!(
        answer(&apply(&mut c, 1, miss(node, Request::Header))),
        OperationOutcome::Gone
    );
    assert!(apply(&mut c, 1, Input::Drain).is_empty());
}

#[test]
fn only_a_decided_header_real_retirement_and_expiry_remove_the_original_instance() {
    use Report::{
        HeaderDecided as Header, ResourcesRetired as Retired, RetentionExpired as Expired,
    };
    for order in [
        [Header, Retired, Expired],
        [Header, Expired, Retired],
        [Retired, Header, Expired],
        [Expired, Header, Retired],
        [Retired, Expired, Header],
        [Expired, Retired, Header],
    ] {
        let node = node_execution();
        let mut c = core();
        let old = elect(&mut c, 1, node);
        assert_eq!(
            apply(&mut c, 2, Input::Report(old, Report::WriterFailed)),
            [Effect::Invalidate(old)]
        );
        for report in &order[..2] {
            assert!(apply(&mut c, 2, Input::Report(old, *report)).is_empty());
            assert_eq!(
                apply(&mut c, 2, miss(node, Request::Release)),
                [Effect::Forward(old)]
            );
        }
        assert_eq!(
            apply(&mut c, 3, Input::Report(old, order[2])),
            [Effect::Remove(old)]
        );
        let new = elect(&mut c, 4, node);
        assert_ne!(old, new);
        for report in order {
            assert!(apply(&mut c, 4, Input::Report(old, report)).is_empty());
        }
        assert_eq!(
            apply(&mut c, 4, miss(node, Request::Release)),
            [Effect::Forward(new)]
        );
    }
}

#[test]
fn listener_shutdown_only_replaces_expiry_and_never_implies_physical_exit() {
    let node = node_execution();
    for retired in [false, true] {
        let mut c = core();
        let id = elect(&mut c, 1, node);
        apply(&mut c, 1, Input::Report(id, Report::HeaderDecided));
        if retired {
            assert!(apply(&mut c, 2, Input::Report(id, Report::ResourcesRetired)).is_empty());
        }
        apply(&mut c, 2, Input::Drain);
        let closed = apply(&mut c, 2, Input::IngressClosed);
        if retired {
            assert_eq!(closed, [Effect::IngressClosed(id), Effect::Remove(id)]);
        } else {
            assert_eq!(closed, [Effect::IngressClosed(id)]);
            assert_eq!(
                apply(&mut c, 3, Input::Report(id, Report::ResourcesRetired)),
                [Effect::Remove(id)]
            );
        }
        assert_eq!(
            answer(&apply(&mut c, 3, miss(node, Request::Release))),
            OperationOutcome::Gone
        );
    }
}

#[test]
fn identity_fences_deadlines_and_administrative_order_are_independent() {
    let node = node_execution();
    let mut c = core();
    assert_eq!(
        c.handle(at(0), Input::IngressClosed, &mut Vec::new()),
        Err(CoreError::IllegalFact)
    );
    for request in [
        Request::Header,
        abort(AbortCause::QueryFailed, 10),
        Request::Release,
        Request::Create(task(1)),
    ] {
        assert_eq!(
            answer(&apply(
                &mut c,
                1,
                Input::Miss {
                    node,
                    deadline: at(1),
                    request
                }
            )),
            OperationOutcome::OperationTimedOut
        );
    }
    assert!(c.next_due().is_none());
    let id = elect(&mut c, 1, node);
    let owner = CoordinatorProcessId::try_from_bytes(bytes(3)).unwrap();
    let foreign = NodeExecutionRef::new(node.query_execution_id(), owner, node.worker_process_id());
    let other_worker = NodeExecutionRef::new(
        node.query_execution_id(),
        node.coordinator_process_id(),
        WorkerProcessId::try_from_bytes(bytes(4)).unwrap(),
    );
    let other_query = NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(9, 8), AttemptId::new(1).unwrap()).unwrap(),
        owner,
        node.worker_process_id(),
    );
    for input in [
        miss(foreign, Request::Header),
        miss(other_worker, Request::Release),
        miss(other_query, Request::Create(task(1))),
    ] {
        assert_eq!(
            answer(&apply(&mut c, 1, input)),
            OperationOutcome::IdentityMismatch
        );
    }
    let other = elect(&mut c, 2, other_query);
    let fence = Input::Fence(node.coordinator_process_id());
    assert_eq!(apply(&mut c, 2, fence), [Effect::OwnerFenced(id)]);
    assert!(apply(&mut c, 2, fence).is_empty());
    assert_eq!(
        answer(&apply(&mut c, 2, miss(node, Request::Header))),
        OperationOutcome::Gone
    );
    assert_eq!(
        apply(&mut c, 2, miss(other_query, Request::Header)),
        [Effect::Forward(other)]
    );
    assert_eq!(
        c.handle(at(1), Input::Tick, &mut Vec::new()),
        Err(CoreError::TimeRegressed)
    );
}

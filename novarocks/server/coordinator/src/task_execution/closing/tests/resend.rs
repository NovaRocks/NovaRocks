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

//! Supervised closes retain the original identity and absolute deadline.

use super::super::resend::{NodeResult, run_node};
use super::*;
use OperationDispatchResult as D;
use novarocks_attempt::operation::{IngressRejection, WorkerReceiptOutcome};

fn reply(record: &CloseRecord, request: CleanupRequest, generation: AttemptActionId, result: D) {
    let ack = OperationAcknowledgement::from_dispatch_result(
        request.envelope().operation_id(),
        request.envelope().kind(),
        result,
        AckPayload::None,
    );
    let stamp = report(record, generation);
    assert!(settle(record, generation, request, &ack, stamp));
}

#[tokio::test(start_paused = true)]
async fn an_unlaunched_release_reuses_the_request_across_transient_failures_and_capped_backoff() {
    let a = node();
    let mut roster = freeze([a], 12000);
    let request = release(a);
    let record = roster.bind_close(request, ms(12000), action(11));
    record.settle(action(11), None, Disposition::Unlaunched, None);
    let cleanup = roster.transfer().pop().unwrap();
    let mut attempts = Vec::new();
    let result = run_node(cleanup, |key, end| {
        assert_eq!(key.operation, request.envelope().operation_id());
        let now = record.clock.now();
        assert_eq!(
            end,
            now.saturating_add(request.envelope().max_wait().get())
                .min(ms(12000))
        );
        attempts.push((key.generation.get(), now.since_origin().as_millis()));
        match attempts.len() {
            1 => reply(&record, request, key.generation, D::DefinitelyUnsent),
            2 | 5 | 6 => reply(&record, request, key.generation, D::TransportUnknown),
            3 => reply(
                &record,
                request,
                key.generation,
                D::IngressRejected(IngressRejection::HandoffBlocked),
            ),
            4 => reply(
                &record,
                request,
                key.generation,
                D::WorkerReceipt(WorkerReceiptOutcome::from_contract(
                    OperationOutcome::OperationTimedOut,
                )),
            ),
            7 => {
                let ack = acknowledgement(
                    request,
                    a,
                    OperationOutcome::Accepted,
                    NodeExecutionState::Releasing,
                );
                let stamp = report(&record, key.generation);
                assert!(settle(&record, key.generation, request, &ack, stamp));
            }
            _ => panic!("a confirmed release cannot be replayed"),
        }
        ready(())
    })
    .await;
    assert!(matches!(
        result,
        NodeResult::Confirmed(WorkerClosure::Releasing)
    ));
    assert_eq!(
        attempts,
        [
            (12, 0),
            (13, 100),
            (14, 300),
            (15, 700),
            (16, 1500),
            (17, 2500),
            (18, 3500)
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_selected_abort_replays_the_original_operation_only_after_the_original_reports_unknown() {
    let a = node();
    let mut roster = freeze([a], 2000);
    let request = abort(a);
    let record = roster.bind_close(request, ms(2000), action(11));
    let cleanup = roster.transfer().pop().unwrap();
    let mut retry = Box::pin(run_node(cleanup, |key, _| {
        assert_eq!(key.operation, request.envelope().operation_id());
        assert_eq!(key.generation, action(12));
        assert_eq!(record.clock.now(), ms(150));
        let ack = acknowledgement(request, a, OperationOutcome::Gone, NodeExecutionState::Gone);
        let stamp = report(&record, key.generation);
        assert!(settle(&record, key.generation, request, &ack, stamp));
        ready(())
    }));
    assert!(futures::poll!(retry.as_mut()).is_pending());
    tokio::time::advance(Duration::from_millis(50)).await;
    reply(&record, request, action(11), D::TransportUnknown);
    assert!(matches!(
        retry.await,
        NodeResult::Confirmed(WorkerClosure::Gone(None))
    ));
}

#[tokio::test(start_paused = true)]
async fn a_fallback_abort_stops_on_permanent_failure_or_the_frozen_cut() {
    for dispatch in [
        D::WorkerReceipt(WorkerReceiptOutcome::from_contract(
            OperationOutcome::OwnerFailed,
        )),
        D::NonWorkerRejected,
        D::ApplyReplyContractViolation,
        D::UnclassifiedRejection,
        D::TransportUnknown,
    ] {
        let a = node();
        let mut roster = freeze([a], 300);
        roster.dispatch_header(a);
        let cleanup = roster.transfer().pop().unwrap();
        let request = cleanup.request;
        let record = cleanup.record.clone();
        let mut times = Vec::new();
        let result = run_node(cleanup, |key, end| {
            assert_eq!(key.operation, request.envelope().operation_id());
            assert_eq!(end, ms(300));
            times.push(record.clock.now());
            reply(&record, request, key.generation, dispatch);
            ready(())
        })
        .await;
        assert!(
            matches!(result,NodeResult::Unconfirmed(CleanupRequest::Abort(r)) if r.envelope()==request.envelope())
        );
        if dispatch == D::TransportUnknown {
            assert_eq!(times, [ms(0), ms(100)]);
        } else {
            assert_eq!(times, [ms(0)]);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_pending_release_does_not_delay_a_sibling_abort_or_extend_the_selected_cut() {
    for unused in [true, false] {
        let a = node();
        let b = sibling(a);
        let mut roster = freeze([a, b], 30000);
        roster.dispatch_header(a);
        roster.dispatch_header(b);
        let request = release(a);
        let record = roster.bind_close(request, ms(100), action(1));
        reply(&record, request, action(1), D::TransportUnknown);
        tokio::time::advance(Duration::from_millis(50)).await;
        roster.bind_close(request, ms(200), action(2));
        let mut nodes = roster.transfer();
        assert_eq!(nodes.len(), 2);
        let pending = nodes.remove(
            nodes
                .iter()
                .position(|n| n.request.node_execution() == a)
                .unwrap(),
        );
        let other = nodes.pop().unwrap();
        let abort = other.request;
        assert!(matches!(abort,CleanupRequest::Abort(r) if r.node_execution()==b));
        let other_record = other.record.clone();
        let mut waiting = Box::pin(run_node(pending, |key, end| {
            assert!(unused);
            assert_eq!(key.generation, action(3));
            assert_eq!(key.operation, request.envelope().operation_id());
            assert_eq!(end, ms(100));
            assert_eq!(record.clock.now(), ms(50));
            let ack = acknowledgement(
                request,
                a,
                OperationOutcome::Accepted,
                NodeExecutionState::Releasing,
            );
            let stamp = report(&record, key.generation);
            assert!(settle(&record, key.generation, request, &ack, stamp));
            ready(())
        }));
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        let sibling = run_node(other, |key, _| {
            assert_eq!(other_record.clock.now(), ms(50));
            reply(&other_record, abort, key.generation, D::NonWorkerRejected);
            ready(())
        })
        .await;
        assert!(matches!(sibling,NodeResult::Unconfirmed(r) if r.node_execution()==b));
        if unused {
            assert!(record.settle(action(2), None, Disposition::Unlaunched, None));
            assert!(matches!(
                waiting.await,
                NodeResult::Confirmed(WorkerClosure::Releasing)
            ));
        } else {
            assert!(
                matches!(waiting.await,NodeResult::Unconfirmed(r) if r.envelope()==request.envelope())
            );
            assert_eq!(record.clock.now(), ms(100));
            assert!(!record.settle(action(2), None, Disposition::Unlaunched, None));
        }
    }
}

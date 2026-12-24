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

//! Observe dispatch, exact original operation selection and the timestamp
//! retained for each unprocessed report.

use super::super::resend::{NodeResult, run_node};
use super::*;
use crate::task_execution::clock::ManualClock;

#[test]
fn only_dispatched_headers_and_unconfirmed_selections_are_handed_off() {
    let a = node();
    let b = sibling(a);
    let c = sibling(a);
    let d = sibling(a);
    let mut roster = ClosingRoster::freeze(
        [a, b, c, d],
        Duration::from_secs(20),
        Default::default(),
        OperationWaitCaps::DEFAULT,
        Arc::new(ManualClock::new()),
    );
    roster.dispatch_header(a);
    roster.dispatch_header(a);
    for (generation, node) in [(1, b), (2, c)] {
        let request = release(node);
        let record = roster.bind_close(request, ms(100), action(generation));
        let reported = if node == b { node } else { d };
        let ack = acknowledgement(
            request,
            reported,
            OperationOutcome::Accepted,
            NodeExecutionState::Releasing,
        );
        let delivery = report(&record, action(generation));
        assert!(settle(&record, action(generation), request, &ack, delivery));
        assert_eq!(
            record.confirmed(),
            (node == b).then_some(WorkerClosure::Releasing)
        );
    }
    let cleanup = roster.transfer();
    assert_eq!(cleanup.len(), 2);
    assert!(cleanup.iter().any(|n|matches!(n.request,CleanupRequest::Abort(r) if r.node_execution()==a && r.cause()==AbortCause::QueryFailed)));
    assert!(
        cleanup
            .iter()
            .any(|n| matches!(n.request,CleanupRequest::Release(r) if r.node_execution()==c))
    );
}

#[tokio::test(start_paused = true)]
async fn repeated_cuts_only_shorten_active_future_and_fallback_requests() {
    let a = node();
    let b = sibling(a);
    let c = sibling(a);
    let mut roster = freeze([a, b, c], 500);
    roster.dispatch_header(c);
    let request = release(a);
    let first = roster.bind_close(request, ms(100), action(7));
    assert!(!roster.collect_due(ms(99)));
    assert!(roster.collect_due(ms(100)));
    assert!(!roster.collect_due(ms(100)));
    for end in [100, 60, 60, 200] {
        roster.tighten(ms(end));
        assert_eq!(first.deadline(), ms(if end == 100 { 100 } else { 60 }));
    }
    assert!(!roster.collect_due(ms(59)));
    assert!(roster.collect_due(ms(60)));
    assert!(!roster.collect_due(ms(61)));
    let second = roster.bind_close(request, ms(200), action(8));
    assert!(Arc::ptr_eq(&first, &second));
    let late_selection = roster.bind_close(abort(b), ms(200), action(9));
    assert_eq!(late_selection.deadline(), ms(60));
    let cleanup = roster.transfer();
    assert_eq!(cleanup.len(), 3);
    assert!(cleanup.iter().all(|row| row.record.deadline() == ms(60)));
}

#[tokio::test(start_paused = true)]
async fn shorten_before_settlement_checks_each_generation_and_preserves_the_timely_ack() {
    for early in [true, false] {
        for late in [100, 101] {
            let a = node();
            let mut roster = freeze([a], 200);
            let request = release(a);
            let record = roster.bind_close(request, ms(200), action(1));
            let early_ack = acknowledgement(
                request,
                a,
                OperationOutcome::Accepted,
                NodeExecutionState::Releasing,
            );
            let later_ack =
                acknowledgement(request, a, OperationOutcome::Gone, NodeExecutionState::Gone);
            tokio::time::advance(Duration::from_millis(99)).await;
            let first = early.then(|| report(&record, action(1)));
            let last = if early {
                roster.bind_close(request, ms(250), action(2));
                action(2)
            } else {
                action(1)
            };
            tokio::time::advance(Duration::from_millis(late - 99)).await;
            let second = report(&record, last);
            assert_eq!(second.at, ms(late));
            assert!(record.confirmed().is_none());
            roster.tighten(ms(100));
            assert!(roster.collect_due(ms(101)));
            let cleanup = roster.transfer().pop().unwrap();
            let mut waiting = Box::pin(run_node(cleanup, |_, _| async {
                panic!("no sends at or after the shortened deadline")
            }));
            if let Some(first) = first {
                assert_eq!(first.at, ms(99));
                assert!(futures::poll!(waiting.as_mut()).is_pending());
                assert!(settle(&record, action(1), request, &early_ack, first));
            }
            assert!(!settle(&record, last, request, &later_ack, second));
            assert_eq!(
                record.confirmed(),
                early.then_some(WorkerClosure::Releasing)
            );
            let result = waiting.await;
            assert_eq!(
                matches!(result, NodeResult::Confirmed(WorkerClosure::Releasing)),
                early
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn original_cut_is_strict_even_when_the_supervisor_polls_later() {
    for request_for_node in [release, abort] {
        for at in [99, 100, 101] {
            let a = node();
            let mut roster = freeze([a], 1000);
            let request = request_for_node(a);
            let record = roster.bind_close(request, ms(100), action(7));
            let cleanup = roster.transfer().pop().unwrap();
            tokio::time::advance(Duration::from_millis(at)).await;
            let stamp = report(&record, action(7));
            tokio::time::advance(Duration::from_millis(102 - at)).await;
            let ack = acknowledgement(
                request,
                a,
                OperationOutcome::NodeExecutionTerminalReceipt,
                NodeExecutionState::TerminalRetained,
            );
            assert_eq!(settle(&record, action(7), request, &ack, stamp), at < 100);
            let result = run_node(cleanup, |_, _| async {
                panic!("expired close was replayed")
            })
            .await;
            assert_eq!(
                matches!(
                    result,
                    NodeResult::Confirmed(WorkerClosure::TerminalRetained(None))
                ),
                at < 100
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn the_original_abort_is_awaited_and_a_replay_cannot_override_a_confirmed_decision() {
    let a = node();
    let mut roster = freeze([a], 2000);
    let request = abort(a);
    let record = roster.bind_close(request, ms(2000), action(8));
    let cleanup = roster.transfer().pop().unwrap();
    assert_eq!(cleanup.request.envelope(), request.envelope());
    let mut waiting = Box::pin(run_node(cleanup, |_, _| async {
        panic!("selected Abort must await the original reply")
    }));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    let ack = acknowledgement(
        request,
        a,
        OperationOutcome::NodeExecutionTerminalReceipt,
        NodeExecutionState::Releasing,
    );
    let stamp = report(&record, action(8));
    assert!(settle(&record, action(8), request, &ack, stamp));
    assert!(matches!(
        waiting.await,
        NodeResult::Confirmed(WorkerClosure::Releasing)
    ));
    record.register(action(9));
    let conflict = OperationAcknowledgement::worker_receipt(
        request.envelope().operation_id(),
        OperationKind::AbortNodeExecution,
        OperationOutcome::Accepted,
        AckPayload::NodeExecution(
            NodeExecutionReceipt::new(a, NodeExecutionState::Aborting)
                .with_termination_cause(Some(AbortCause::QueryFailed)),
        ),
    );
    let stamp = report(&record, action(9));
    settle(&record, action(9), request, &conflict, stamp);
    assert_eq!(record.confirmed(), Some(WorkerClosure::Releasing));
}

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

//! What each request is answered in each endpoint state, and what a closed
//! endpoint still holds.

use super::*;
use crate::runtime::task_control::test_support::Owner;
use novarocks_execution_types::ordered_retained_stream::exchange::{
    ExchangeBacklog, ExchangeEnd, ExchangeUnitSequence,
};
use novarocks_execution_types::{
    AbortCause, TaskConclusionPort, TaskConclusionProposal, TaskFailurePhase, TaskIdentity,
};

struct Input {
    task: Arc<Owner>,
    endpoint: Arc<ExchangeReceiveEndpoint>,
    streams: Vec<ExchangeStreamIdentity>,
}

const NODE: i32 = 3;

impl Input {
    /// Two senders. The first announced eight bytes and delivered three.
    fn new() -> Self {
        let task = Owner::new();
        let control = Arc::new(task.view(TaskFailurePhase::Execution));
        let (mut input, streams) = fixture::input(control.identity(), NODE, 2);
        input.control = Arc::new(RuntimeErrorState::for_task(control));
        let endpoint = ExchangeEndpointFactory::default().create(input).unwrap();
        let input = Self {
            task,
            endpoint,
            streams,
        };
        let [first, ..] = input.streams[..] else {
            unreachable!()
        };
        let granted = input.endpoint.register(backlog(first)).unwrap();
        assert_eq!(granted.facts.credit_end_offset, 8);
        let receipt = input.endpoint.deliver(unit(first, 1, 0, 3)).unwrap();
        assert_eq!(receipt.verdict, ExchangeAdmissionVerdict::Applied);
        input
    }

    fn conclude(&self, proposal: TaskConclusionProposal<ExecutionFailure>) {
        self.task.submit(proposal);
    }

    /// Every request a sender can make, valid and invalid alike.
    fn answers(&self) -> Vec<Result<ExchangeStreamFacts, ExchangeRefusal>> {
        let stream = self.streams[0];
        let deliver = |frame| self.endpoint.deliver(frame).map(|receipt| receipt.facts);
        let register = |entry| self.endpoint.register(entry).map(|answer| answer.facts);
        vec![
            deliver(unit(stream, 1, 0, 3)),
            deliver(unit(stream, 2, 3, 5)),
            deliver(unit(stream, 9, 900, 1)),
            register(backlog(stream)),
            register(ExchangeDemandEntry::test_end(stream, 3, 8)),
            register(ExchangeDemandEntry::test_end(stream, 1, 0)),
        ]
    }
}

fn backlog(stream: ExchangeStreamIdentity) -> ExchangeDemandEntry {
    ExchangeDemandEntry {
        stream,
        operation: ExchangeDemandOperation::Register(ExchangeBacklog {
            next_sequence: ExchangeUnitSequence::FIRST,
            start_offset: 0,
            pending_wire_bytes: 8,
            head_wire_bytes: 3,
            following_wire_lengths: vec![5],
        }),
    }
}

fn unit(
    stream: ExchangeStreamIdentity,
    sequence: u64,
    start: u64,
    bytes: usize,
) -> ExchangeUnitReceiverFrame {
    let payload = bytes::Bytes::from(vec![1; bytes]);
    ExchangeUnitReceiverFrame::test_single_unit(stream, 2, sequence, start, payload, false)
}

fn assert_all_stopped(input: &Input) {
    for answer in input.answers() {
        let refusal = answer.unwrap_err();
        assert!(matches!(refusal, ExchangeRefusal::FailureStopped));
        assert_eq!(refusal.failure_fact(), EXCHANGE_ROUTE_FAILURE_STOP);
    }
}

#[test]
fn a_stranger_is_not_routed_in_any_state() {
    let close: [fn(&ExchangeReceiveEndpoint); 3] = [
        |_| {},
        |endpoint| endpoint.shut(EndpointClose::Normal),
        ExchangeReceiveEndpoint::fail_stop,
    ];
    for close in close {
        let input = Input::new();
        close(&input.endpoint);
        let known = input.streams[0];
        let other_task = |task: TaskIdentity| {
            TaskIdentity::new(
                task.query_execution_id(),
                task.stage_id(),
                novarocks_execution_types::TaskId::new(77).unwrap(),
                task.worker_process_id(),
            )
        };
        let source = known.source();
        let stream = |source, destination, node| {
            ExchangeStreamIdentity::try_new(source, destination, FragmentNodeId::new(node)).unwrap()
        };
        let source_of = novarocks_execution_types::ExchangeSource::new;
        let strangers = [
            stream(
                source_of(other_task(source.task()), 0),
                known.destination(),
                NODE,
            ),
            stream(source_of(source.task(), 1), known.destination(), NODE),
            stream(source, other_task(known.destination()), NODE),
            stream(source, known.destination(), NODE + 1),
        ];
        let mut refusals = vec![
            input
                .endpoint
                .deliver(ExchangeUnitReceiverFrame {
                    sender_count: 3,
                    ..unit(known, 1, 0, 3)
                })
                .unwrap_err(),
        ];
        for stranger in strangers {
            refusals.push(input.endpoint.deliver(unit(stranger, 1, 0, 3)).unwrap_err());
            refusals.push(input.endpoint.register(backlog(stranger)).unwrap_err());
        }
        for refusal in refusals {
            assert_eq!(refusal.failure_fact(), EXCHANGE_ROUTE_NOT_HELD);
        }
        assert!(
            input.task.accepted().is_none(),
            "a stranger cannot fail the Task"
        );
    }
}

#[test]
fn a_normally_closed_input_answers_every_request_with_its_final_facts() {
    let input = Input::new();
    input.endpoint.shut(EndpointClose::Normal);
    let last = input.answers().swap_remove(0).unwrap();
    assert_eq!(last.custody_through, 1);
    assert_eq!(
        last.receiver_closed,
        Some(ExchangeUnitCloseDisposition::Withdrawn)
    );
    // The job's failure path after a normal close changes nothing.
    input.endpoint.shut(EndpointClose::FailureStop);
    for answer in input.answers() {
        assert_eq!(answer.unwrap(), last);
    }
    let receipt = input
        .endpoint
        .deliver(unit(input.streams[0], 2, 3, 5))
        .unwrap();
    assert_eq!(receipt.verdict, ExchangeAdmissionVerdict::Idempotent);
    assert!(input.task.accepted().is_none());
    let mut listed = 0;
    let process = input.streams[0].source().task().worker_process_id();
    input
        .endpoint
        .visit_open_streams(process, None, |_| listed += 1);
    assert_eq!(listed, 0);
}

#[test]
fn a_stop_by_the_node_overrides_a_normal_close_and_refuses_every_request() {
    let stopped: [fn(&ExchangeReceiveEndpoint); 3] = [
        ExchangeReceiveEndpoint::fail_stop,
        |endpoint| endpoint.shut(EndpointClose::FailureStop),
        |endpoint| {
            endpoint.shut(EndpointClose::Normal);
            endpoint.fail_stop();
        },
    ];
    for stop in stopped {
        let input = Input::new();
        stop(&input.endpoint);
        assert!(!input.endpoint.is_normally_closed());
        assert_all_stopped(&input);
        input.endpoint.shut(EndpointClose::Normal);
        assert_all_stopped(&input);
        assert!(input.task.accepted().is_none());
    }
}

// Observes the intake itself: it owns the Task's memory binding, the decode
// schemas and the control, none of which show through the public answers.
#[test]
fn a_close_releases_what_only_receiving_needs_and_a_node_stop_leaves_it_to_the_job() {
    for stopped_first in [false, true] {
        let input = Input::new();
        let intake = Arc::downgrade(input.endpoint.state().intake.as_ref().unwrap());
        if stopped_first {
            input.endpoint.fail_stop();
            assert!(intake.upgrade().is_some());
            assert_eq!(input.endpoint.snapshot().queued_units, 1);
        }
        input.endpoint.shut(EndpointClose::Normal);
        assert!(intake.upgrade().is_none());
        assert_eq!(input.endpoint.snapshot().queued_units, 0);
        assert_eq!(input.endpoint.is_normally_closed(), !stopped_first);
        assert_eq!(input.answers()[0].is_ok(), !stopped_first);
    }
}

#[test]
fn a_task_that_is_no_longer_needed_keeps_receiving_until_its_job_closes_it() {
    let input = Input::new();
    input.conclude(TaskConclusionProposal::Canceled(
        CancelReason::UpstreamNoLongerNeeded,
    ));
    let receipt = input
        .endpoint
        .deliver(unit(input.streams[0], 2, 3, 5))
        .unwrap();
    assert_eq!(receipt.verdict, ExchangeAdmissionVerdict::Applied);
    assert_eq!(receipt.facts.custody_through, 2);
    assert_eq!(receipt.facts.receiver_closed, None);
}

#[test]
fn a_failed_or_aborted_task_refuses_requests_before_its_job_closes_the_input() {
    let failure: ExecutionFailure = novarocks_functions::KernelFailure::DeadlineExceeded.into();
    for proposal in [
        TaskConclusionProposal::Aborted(AbortCause::PeerTaskFailed),
        TaskConclusionProposal::Failed {
            cause: failure,
            phase: TaskFailurePhase::Execution,
        },
    ] {
        let input = Input::new();
        input.conclude(proposal);
        assert_all_stopped(&input);
    }
}

#[test]
fn the_request_that_fails_the_task_gets_the_cause_and_the_next_ones_a_stop() {
    let input = Input::new();
    let stream = input.streams[0];
    let refusal = input.endpoint.deliver(unit(stream, 9, 900, 1)).unwrap_err();
    let ExchangeRefusal::Failed(cause) = refusal else {
        panic!("the sender that broke the contract learns how: {refusal}");
    };
    assert_ne!(cause.failure_fact(), EXCHANGE_ROUTE_FAILURE_STOP);
    let accepted = input.task.accepted().expect("the Task has the failure");
    assert!(matches!(
        accepted.neutral().conclusion(),
        TaskConclusion::Terminated(TerminationDetail::Failed(_))
    ));
    assert_all_stopped(&input);
}

// Only the sender learns that its announcement broke the contract. The Task
// has lost no input by it and keeps receiving. Data that carries the same
// announcement is refused before any of it is copied, and fails the Task.
#[test]
fn a_broken_announcement_fails_the_task_only_when_it_comes_with_data() {
    let input = Input::new();
    let stream = input.streams[0];
    let early_end = ExchangeEnd {
        sequence: ExchangeUnitSequence::FIRST,
        end_offset: 0,
    };
    let refusal = input
        .endpoint
        .register(ExchangeDemandEntry {
            stream,
            operation: ExchangeDemandOperation::TerminalEnd(early_end),
        })
        .unwrap_err();
    assert!(matches!(refusal, ExchangeRefusal::Failed(_)));
    assert!(input.task.accepted().is_none());

    let mut frame = unit(stream, 2, 3, 5);
    frame.terminal_end = Some(early_end);
    let refusal = input.endpoint.deliver(frame).unwrap_err();
    assert!(matches!(refusal, ExchangeRefusal::Failed(_)));
    assert!(input.task.accepted().is_some());
    assert_eq!(input.endpoint.snapshot().queued_units, 1);
    assert_all_stopped(&input);
}

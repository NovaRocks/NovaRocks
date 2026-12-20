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

// Private scheduler turns expose the retained suffix and exact replay identity.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use novarocks_execution_types::{AttemptId, QueryId};

use crate::query_execution::connector_domain::TaskSplitAssignments;

use super::*;

struct ScriptedTransport {
    outcomes: Mutex<VecDeque<Result<TaskUpdateOutcome, TaskUpdateTransportError>>>,
    requests: Mutex<Vec<usize>>,
    stop_after_first_send: bool,
}

impl TaskUpdateTransport for ScriptedTransport {
    fn progress(
        &self,
        _: &crate::query_execution::split_assignment::AssignmentTarget,
        node: i32,
    ) -> Option<crate::query_execution::split_assignment::TargetProgress> {
        crate::query_execution::split_assignment::installed_test_progress(node)
    }
    fn begin(
        &self,
        _execution_id: QueryExecutionId,
        _target: &AssignmentTarget,
        request: &TaskSplitAssignments,
    ) -> Result<TaskUpdateTicket, TaskUpdateTransportError> {
        self.requests
            .lock()
            .expect("scripted transport requests")
            .push(std::ptr::from_ref(request).addr());
        Ok(TaskUpdateTicket(1))
    }

    fn poll(
        &self,
        _ticket: TaskUpdateTicket,
        stop: &SplitAssignmentStop,
    ) -> Option<Result<TaskUpdateOutcome, TaskUpdateTransportError>> {
        if self.stop_after_first_send {
            stop.stop();
        }
        Some(
            self.outcomes
                .lock()
                .expect("scripted transport outcomes")
                .pop_front()
                .expect("scripted transport has an outcome"),
        )
    }
}

fn target() -> AssignmentTarget {
    AssignmentTarget {
        worker_index: 7,
        task_key: UniqueId::new(8, 9),
    }
}

fn retry_policy(error_duration: Duration, initial_backoff: Duration) -> TaskUpdateRetryPolicy {
    TaskUpdateRetryPolicy::try_new(
        error_duration,
        error_duration,
        initial_backoff,
        initial_backoff,
    )
    .expect("valid retry policy")
}

fn scheduler(
    transport: Arc<dyn TaskUpdateTransport>,
    retry_policy: TaskUpdateRetryPolicy,
    stop: SplitAssignmentStop,
) -> SplitAssignmentScheduler {
    let execution_id =
        QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).expect("attempt id"))
            .expect("execution id");
    SplitAssignmentScheduler::new(
        execution_id,
        transport,
        BTreeMap::new(),
        1,
        BTreeMap::new(),
        retry_policy,
        stop,
    )
}

#[test]
fn retryable_unknown_outcome_reuses_the_same_immutable_request() {
    let transport = Arc::new(ScriptedTransport {
        outcomes: Mutex::new(VecDeque::from([
            Err(TaskUpdateTransportError::retryable_network("ack dropped")),
            Ok(TaskUpdateOutcome::Accepted(Vec::new())),
        ])),
        requests: Mutex::new(Vec::new()),
        stop_after_first_send: false,
    });
    let stop = SplitAssignmentStop::default();
    let scheduler = scheduler(
        Arc::clone(&transport) as Arc<dyn TaskUpdateTransport>,
        retry_policy(Duration::from_millis(50), Duration::from_millis(1)),
        stop,
    );
    let target = target();
    let request = TaskSplitAssignments::new(target.task_key, Vec::new());

    assert!(matches!(
        scheduler.send_until_confirmed(&target, &request),
        Ok(TaskUpdateOutcome::Accepted(_))
    ));
    assert_eq!(
        *transport
            .requests
            .lock()
            .expect("scripted transport requests"),
        vec![std::ptr::from_ref(&request).addr(); 2]
    );
}

#[test]
fn fatal_transport_error_is_not_retried() {
    let transport = Arc::new(ScriptedTransport {
        outcomes: Mutex::new(VecDeque::from([Err(TaskUpdateTransportError::fatal(
            "request encoding failed",
        ))])),
        requests: Mutex::new(Vec::new()),
        stop_after_first_send: false,
    });
    let stop = SplitAssignmentStop::default();
    let scheduler = scheduler(
        Arc::clone(&transport) as Arc<dyn TaskUpdateTransport>,
        retry_policy(Duration::from_millis(50), Duration::from_millis(1)),
        stop,
    );
    let target = target();
    let request = TaskSplitAssignments::new(target.task_key, Vec::new());

    let error = scheduler
        .send_until_confirmed(&target, &request)
        .expect_err("fatal transport failure must stop the send");
    assert_eq!(error.kind(), TaskUpdateTransportErrorKind::Fatal);
    assert_eq!(
        transport
            .requests
            .lock()
            .expect("scripted transport requests")
            .len(),
        1
    );
}

#[test]
fn exhausted_retry_budget_keeps_the_last_network_error_and_context() {
    let transport = Arc::new(ScriptedTransport {
        outcomes: Mutex::new(VecDeque::from([Err(
            TaskUpdateTransportError::retryable_network("last response lost"),
        )])),
        requests: Mutex::new(Vec::new()),
        stop_after_first_send: false,
    });
    let stop = SplitAssignmentStop::default();
    let scheduler = scheduler(
        Arc::clone(&transport) as Arc<dyn TaskUpdateTransport>,
        retry_policy(Duration::from_millis(2), Duration::from_millis(2)),
        stop,
    );
    let target = target();
    let request = TaskSplitAssignments::new(target.task_key, Vec::new());

    let error = scheduler
        .send_until_confirmed(&target, &request)
        .expect_err("retry budget must eventually expire");
    assert_eq!(error.kind(), TaskUpdateTransportErrorKind::RetryableNetwork);
    assert!(error.detail().contains("backend=7"));
    assert!(error.detail().contains("attempts=1"));
    assert!(error.detail().contains("elapsed_ms="));
    assert!(error.detail().contains("last response lost"));
}

#[test]
fn stop_interrupts_retry_backoff_without_waiting_for_the_budget() {
    let transport = Arc::new(ScriptedTransport {
        outcomes: Mutex::new(VecDeque::from([Err(
            TaskUpdateTransportError::retryable_network("connection reset"),
        )])),
        requests: Mutex::new(Vec::new()),
        stop_after_first_send: true,
    });
    let stop = SplitAssignmentStop::default();
    let scheduler = scheduler(
        Arc::clone(&transport) as Arc<dyn TaskUpdateTransport>,
        retry_policy(Duration::from_secs(2), Duration::from_secs(1)),
        stop,
    );
    let target = target();
    let request = TaskSplitAssignments::new(target.task_key, Vec::new());
    let started = Instant::now();

    let error = scheduler
        .send_until_confirmed(&target, &request)
        .expect_err("stop must interrupt retry backoff");
    assert_eq!(error.kind(), TaskUpdateTransportErrorKind::Closed);
    assert!(started.elapsed() < Duration::from_millis(100));
}

#[test]
fn malformed_ack_shape_is_a_fatal_contract_error() {
    let request = TaskSplitAssignments::new(UniqueId::new(8, 9), Vec::new());
    let error = validate_accepted_ack(&request, &[])
        .expect_err("an empty request may not accept a malformed empty acknowledgement");
    assert!(error.contains("node count"));
}

#[test]
fn split_source_error_names_the_scan_it_belongs_to() {
    assert!(
        SplitAssignmentSchedulerError::SplitSource {
            scan: Some(ScanNodeKey::new(FragmentId::from(3u32), 7)),
            detail: "closed".to_owned()
        }
        .to_string()
        .contains("fragment 3 node 7")
    );
}

#[test]
fn two_fragments_scanning_at_the_same_node_keep_their_own_tasks() {
    // What this catches: a plan that numbers its nodes per fragment gives
    // every fragment a node 0, so keying admitted tasks by the node alone
    // merges two scans and leaves one of them reading nothing.
    let left = ScanNodeKey::new(FragmentId::from(1u32), 0);
    let right = ScanNodeKey::new(FragmentId::from(2u32), 0);
    assert_ne!(left, right);
    let tasks = BTreeMap::from([(left, vec![target()]), (right, Vec::new())]);
    assert_eq!(tasks.len(), 2);
    assert_eq!(tasks[&left], vec![target()]);
    assert!(tasks[&right].is_empty());
}

use crate::query_execution::split_assignment::{
    AcceptedPlanNode, TargetProgress, installed_test_progress,
};
use novarocks_connector_api::connector::{self as spi, read_stack as read};
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct Column;
impl read::ColumnHandle for Column {}
#[derive(Debug)]
struct Unit(u64);
impl read::ConnectorSplit for Unit {
    fn retained_size_in_bytes(&self) -> u64 {
        self.0
    }
}
struct Connector {
    binding: novarocks_connector_types::ConnectorReadBinding,
}
impl read::adapter::TypedConnectorReadRuntime for Connector {
    type Table = ();
    type Execution = ();
    type Column = Column;
    type Transaction = ();
    type Split = Unit;
    fn binding(&self) -> &novarocks_connector_types::ConnectorReadBinding {
        &self.binding
    }
    fn transaction(&self) -> Self::Transaction {}
}
struct Encoder {
    payload: novarocks_connector_types::ConnectorEncodedPayload,
}
impl spi::ConnectorReadWireEncoder for Encoder {
    fn owner(&self) -> &str {
        "original-nonempty-split"
    }
    fn encode_relation_payload(
        &self,
        _: &read::ConnectorReadRelation,
    ) -> Result<
        novarocks_connector_types::ConnectorReadRelationPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("this delivery component never encodes a relation")
    }
    fn encode_column_payload(
        &self,
        _: &read::ConnectorReadColumnHandle,
    ) -> Result<
        novarocks_connector_types::ConnectorEncodedPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("this delivery component never encodes a column")
    }
    fn encode_transaction_payload(
        &self,
        _: &read::ConnectorReadTransactionHandle,
    ) -> Result<
        novarocks_connector_types::ConnectorEncodedPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("this delivery component never encodes a transaction")
    }
    fn encode_split_payload(
        &self,
        _: &read::ConnectorReadSplit,
    ) -> Result<
        novarocks_connector_types::ConnectorReadSplitPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        Ok(novarocks_connector_types::ConnectorReadSplitPayload::new(
            novarocks_connector_types::ConnectorReadSplitCategory::SystemRelation,
            self.payload.clone(),
        ))
    }
}
fn units(body: usize, sizes: &[u64]) -> (Arc<dyn ConnectorReadWireEncoder>, Vec<Split>) {
    let selected_catalog_name =
        novarocks_connector_types::CatalogName::parse("original.nonempty").unwrap();
    let catalog = novarocks_connector_types::CatalogHandle::new(
        selected_catalog_name.clone(),
        novarocks_connector_types::CatalogVersion::from_bytes([0x29; 32]),
    );
    let descriptor = novarocks_connector_types::CatalogConnectorBinding {
        connector_name: novarocks_connector_types::ConnectorName::parse("original-nonempty")
            .unwrap(),
        catalog_name: selected_catalog_name,
    };
    let payload = novarocks_connector_types::ConnectorEncodedPayload::new(
        novarocks_connector_types::ConnectorEnvelopeHeader::new(
            descriptor.connector_name.clone(),
            catalog.clone(),
            novarocks_connector_types::ConnectorCodecCategory::ReadSplit,
        ),
        vec![0x42; body].into(),
    );
    let adapter = read::adapter::ReadRuntimeAdapter::new(Arc::new(Connector {
        binding: novarocks_connector_types::ConnectorReadBinding::new(
            catalog,
            descriptor.connector_name,
        ),
    }));

    (
        Arc::new(Encoder { payload }),
        sizes
            .iter()
            .map(|&bytes| Split::new(adapter.wrap_split(Unit(bytes))))
            .collect(),
    )
}

struct WindowPort {
    latest: Mutex<TargetProgress>,
    sent: Mutex<Vec<novarocks_proto::connector_read::SplitAssignment>>,
    pending: AtomicBool,
    lose_ack: AtomicBool,
}
impl TaskUpdateTransport for WindowPort {
    fn progress(&self, _: &AssignmentTarget, _: i32) -> Option<TargetProgress> {
        Some(self.latest.lock().unwrap().clone())
    }
    fn begin(
        &self,
        _: QueryExecutionId,
        dst: &AssignmentTarget,
        req: &TaskSplitAssignments,
    ) -> Result<TaskUpdateTicket, TaskUpdateTransportError> {
        assert_eq!(dst, &target());
        assert_eq!(req.task_key(), dst.task_key);
        let mut sent = self.sent.lock().unwrap();
        let ticket = TaskUpdateTicket(sent.len() as u64);
        sent.push(req.assignments()[0].to_proto());
        Ok(ticket)
    }
    fn poll(
        &self,
        ticket: TaskUpdateTicket,
        _: &SplitAssignmentStop,
    ) -> Option<Result<TaskUpdateOutcome, TaskUpdateTransportError>> {
        if self.pending.load(Ordering::SeqCst) {
            return None;
        }
        if self.lose_ack.swap(false, Ordering::SeqCst) {
            return Some(Err(TaskUpdateTransportError::retryable_network(
                "unknown receipt",
            )));
        }
        let sent = self.sent.lock().unwrap();
        let a = &sent[ticket.0 as usize];
        Some(Ok(TaskUpdateOutcome::Accepted(vec![AcceptedPlanNode {
            plan_node_id: a.plan_node_id,
            accepted_through_sequence: a.splits.last().map_or(0, |s| s.sequence_id),
            no_more_splits: a.no_more_splits,
            queued_splits: 0,
        }])))
    }
}
impl WindowPort {
    fn change(&self, f: impl FnOnce(&mut SplitProgress)) {
        f(&mut Arc::make_mut(&mut self.latest.lock().unwrap().queues)[0]);
    }
    fn lengths(&self) -> Vec<(usize, bool)> {
        self.sent
            .lock()
            .unwrap()
            .iter()
            .map(|a| (a.splits.len(), a.no_more_splits))
            .collect()
    }
}
fn scan(id: i32) -> ScanNodeKey {
    ScanNodeKey::new(FragmentId::from(1u32), id)
}
fn window_scheduler(
    body: usize,
    sizes: &[u64],
    limit: usize,
) -> (SplitAssignmentScheduler, Arc<WindowPort>) {
    let (encoder, items) = units(body, sizes);
    let mut latest = installed_test_progress(1).unwrap();
    latest.operation_limit = limit;
    latest.queues = Arc::from([
        latest.queues[0],
        installed_test_progress(2).unwrap().queues[0],
    ]);
    let execution = latest.task.query_execution_id();
    let port = Arc::new(WindowPort {
        latest: Mutex::new(latest),
        sent: Mutex::new(Vec::new()),
        pending: AtomicBool::new(false),
        lose_ack: AtomicBool::new(false),
    });
    let mut scheduler = SplitAssignmentScheduler::new(
        execution,
        port.clone(),
        BTreeMap::from([(scan(1), vec![target()]), (scan(2), vec![target()])]),
        4096,
        BTreeMap::from([(scan(1), encoder.clone()), (scan(2), encoder)]),
        retry_policy(Duration::from_secs(15), Duration::from_millis(1)),
        SplitAssignmentStop::default(),
    );
    scheduler
        .start_delivery(
            scan(1),
            BTreeMap::from([(target(), items)]),
            SplitEnumeration::NaturalEnd(Box::default()),
        )
        .unwrap();
    (scheduler, port)
}
fn settle(scheduler: &mut SplitAssignmentScheduler) {
    for _ in 0..12 {
        if !scheduler.drive_delivery().unwrap() {
            return;
        }
    }
    panic!("split sender failed to park or complete")
}
fn replay(scheduler: &mut SplitAssignmentScheduler, port: &WindowPort) {
    port.lose_ack.store(true, Ordering::SeqCst);
    assert!(scheduler.drive_delivery().unwrap());
    let due = scheduler.next_delivery_wake_at().unwrap();
    std::thread::sleep(due.saturating_duration_since(Instant::now()));
    assert!(scheduler.drive_delivery().unwrap());
    let sent = port.sent.lock().unwrap();
    assert!(sent[sent.len() - 2] == sent[sent.len() - 1]);
}
#[test]
fn split_window_replays_original_segments_until_terminal_ack() {
    let (mut scheduler, port) = window_scheduler(6 << 20, &[6 << 20; 3], 16 << 20);
    assert!(scheduler.drive_delivery().unwrap());
    replay(&mut scheduler, &port);
    assert_eq!(
        scheduler.task_split_state[&target()].windows[&1]
            .uncovered
            .len(),
        2
    );
    assert!(scheduler.drive_delivery().unwrap());
    port.change(|q| {
        q.received_through = Some(3);
        q.queued_items = 3;
        q.queued_bytes = 18 << 20;
    });
    replay(&mut scheduler, &port);
    assert!(!scheduler.is_terminal_for(scan(1)));
    settle(&mut scheduler);
    assert!(scheduler.is_terminal_for(scan(1)));
    assert_eq!(
        port.lengths(),
        [(2, false), (2, false), (1, true), (1, true)]
    );
    let sent = port.sent.lock().unwrap();
    assert_eq!(
        [
            sent[0].splits[0].sequence_id,
            sent[0].splits[1].sequence_id,
            sent[2].splits[0].sequence_id
        ],
        [1, 2, 3]
    );
}

#[test]
fn split_window_charges_uncovered_even_after_ack_and_resumes_from_snapshot() {
    let (mut scheduler, port) = window_scheduler(8, &[30 << 20; 4], 64 << 20);
    settle(&mut scheduler);
    assert_eq!(port.lengths(), [(2, false), (1, false)]);
    assert_eq!(
        scheduler.task_split_state[&target()].windows[&1]
            .uncovered
            .iter()
            .map(|(_, b)| b)
            .sum::<u64>(),
        90 << 20
    );
    assert!(scheduler.next_delivery_wake_at().is_none());
    assert!(scheduler.is_backpressured(scan(1)));
    let (_, items) = units(8, &[1]);
    scheduler
        .start_delivery(
            scan(2),
            BTreeMap::from([(target(), items)]),
            SplitEnumeration::Closed,
        )
        .unwrap();
    settle(&mut scheduler);
    assert!(scheduler.is_terminal_for(scan(2)));
    assert!(!scheduler.is_terminal_for(scan(1)));
    port.change(|q| {
        q.received_through = Some(3);
        q.dequeued_through = Some(1);
        q.queued_items = 2;
        q.queued_bytes = 60 << 20;
    });
    settle(&mut scheduler);
    assert!(scheduler.is_terminal_for(scan(1)));
    assert_eq!(
        port.lengths(),
        [(2, false), (1, false), (1, true), (1, true)]
    );
    assert_eq!(
        scheduler.task_split_state[&target()].windows[&1].uncovered,
        [(4, 30 << 20)]
    );
}

#[test]
fn split_window_thresholds_allow_empty_terminal_but_never_bypass_method_limit() {
    for (items, bytes) in [(1, 64 << 20), (4096, 4096)] {
        let fill = |q: &mut SplitProgress| {
            q.received_through = Some(items);
            q.queued_items = items;
            q.queued_bytes = bytes;
        };
        let (mut scheduler, port) = window_scheduler(8, &[1], 64 << 20);
        port.change(fill);
        settle(&mut scheduler);
        assert!(port.lengths().is_empty());
        assert!(scheduler.next_delivery_wake_at().is_none());
        scheduler.stop.stop();
        assert!(matches!(
            scheduler.drive_delivery(),
            Err(SplitAssignmentSchedulerError::Closed)
        ));
        scheduler.close();
        assert!(scheduler.task_split_state.is_empty() && !scheduler.delivery_in_progress());
        let (mut scheduler, port) = window_scheduler(8, &[], 64 << 20);
        port.change(fill);
        settle(&mut scheduler);
        assert_eq!(port.lengths(), [(0, true)]);
        let (mut scheduler, port) = window_scheduler(1024, &[1], 1024);
        port.change(fill);
        assert!(matches!(
            scheduler.drive_delivery(),
            Err(SplitAssignmentSchedulerError::Codec(_))
        ));
        assert!(port.lengths().is_empty());
    }
}

#[test]
fn split_window_oversize_head_and_closed_suffix_do_not_prove_coverage() {
    let (mut scheduler, port) = window_scheduler(8, &[70 << 20, 1], 64 << 20);
    let receipts = Arc::new(SplitEnumerationReceipts::new(
        scheduler.execution_id,
        std::iter::once(scan(1)),
    ));
    scheduler.install_enumeration_receipts(receipts.clone());
    port.change(|q| {
        q.received_through = Some(9);
        q.queued_items = 1;
        q.queued_bytes = 60 << 20;
    });
    settle(&mut scheduler);
    assert_eq!(port.lengths(), [(1, false)]);
    assert_eq!(port.sent.lock().unwrap()[0].splits[0].sequence_id, 10);
    let mut used = port.latest.lock().unwrap().queues[0];
    used = scheduler
        .task_split_state
        .get_mut(&target())
        .unwrap()
        .windows
        .get_mut(&1)
        .unwrap()
        .reconcile(used)
        .unwrap();
    assert_eq!(used.queued_bytes, 130 << 20);
    port.change(|q| {
        q.dequeued_through = Some(9);
        q.queued_items = 0;
        q.queued_bytes = 0;
    });
    settle(&mut scheduler);
    assert_eq!(port.lengths(), [(1, false)]);
    port.change(|q| q.closed = true);
    settle(&mut scheduler);
    assert!(!scheduler.delivery_in_progress());
    assert!(receipts.complete(scheduler.execution_id).is_none());
}

#[test]
fn split_window_separates_final_seal_and_accepts_large_single() {
    let (mut scheduler, port) = window_scheduler(200, &[64 << 20], 64 << 20);
    let progress = port.latest.lock().unwrap().clone();
    let (encoder, splits) = units(200, &[64 << 20]);
    let quote = quote_target(
        progress.task,
        PlanNodeId::new(1).unwrap(),
        progress.operation_limit,
        progress.update_wait,
        std::iter::once(encoder.encode_scheduled_split(1, 1, splits[0].split())),
        false,
    )
    .unwrap();
    port.latest.lock().unwrap().operation_limit = quote.operation_bytes;
    settle(&mut scheduler);
    assert_eq!(port.lengths(), [(1, false), (0, true)]);
    let (mut scheduler, port) = window_scheduler(49 << 20, &[49 << 20], 64 << 20);
    settle(&mut scheduler);
    assert_eq!(port.lengths(), [(1, true)]);
}

#[test]
fn pending_split_uses_the_original_ticket_and_only_a_real_loss_starts_the_error_budget() {
    let (mut scheduler, port) = window_scheduler(64, &[64], 1 << 20);
    scheduler.retry_policy = TaskUpdateRetryPolicy::try_new(
        Duration::from_millis(1),
        Duration::from_millis(5),
        Duration::from_millis(1),
        Duration::from_millis(1),
    )
    .unwrap();
    assert!(scheduler.drive_delivery().unwrap());
    port.pending.store(true, Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(10));
    for _ in 0..3 {
        assert!(!scheduler.drive_delivery().unwrap());
        assert!(scheduler.next_delivery_wake_at().is_none());
        assert_eq!(port.lengths().len(), 1);
    }
    port.pending.store(false, Ordering::SeqCst);
    settle(&mut scheduler);
    assert!(scheduler.is_terminal_for(scan(1)));
    assert_eq!(port.lengths().len(), 1);

    let (mut scheduler, port) = window_scheduler(64, &[64], 1 << 20);
    assert!(scheduler.drive_delivery().unwrap());
    replay(&mut scheduler, &port);
    port.pending.store(true, Ordering::SeqCst);
    let expiry = scheduler.next_delivery_wake_at().unwrap();
    assert!(!scheduler.drive_delivery().unwrap());
    assert_eq!(scheduler.next_delivery_wake_at(), Some(expiry));
    let current = scheduler
        .deliveries
        .front_mut()
        .unwrap()
        .current
        .as_mut()
        .unwrap();
    current.first_retryable_error = Some(Instant::now() - scheduler.retry_policy.error_duration());
    let error = scheduler.drive_delivery().unwrap_err();
    assert!(
        matches!(error, SplitAssignmentSchedulerError::Transport { detail, .. } if detail.contains("unknown receipt"))
    );
    assert_eq!(port.lengths().len(), 2);
}

#[test]
fn stopping_a_pending_split_does_not_restart_it() {
    let (mut scheduler, port) = window_scheduler(64, &[64], 1 << 20);
    assert!(scheduler.drive_delivery().unwrap());
    port.pending.store(true, Ordering::SeqCst);
    assert!(!scheduler.drive_delivery().unwrap());
    scheduler.stop.stop();
    assert!(matches!(
        scheduler.drive_delivery(),
        Err(SplitAssignmentSchedulerError::Closed)
    ));
    assert_eq!(port.lengths().len(), 1);
}

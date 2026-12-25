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

//! Supply terminal split assignments and a real Connector source with gated close.

use super::super::{Emit, SplitEvent, desk::SplitDesk, pump::SplitPump};
use crate::{
    query_execution::{
        connector_domain::{PlanNodeAssignmentState, TaskSplitAssignment},
        split_assignment::{
            AssignmentTarget, TaskUpdateTicket, TaskUpdateTransport, TaskUpdateTransportError,
        },
        split_assignment_round::failure_observation_plan_with_close,
    },
    rpc::data_runtime::CoordinatorDataRuntime,
    wake::CountingWake,
};
use novarocks_attempt::{
    effect::TaskDomainIntent,
    input::{ExecutorFact, SplitDeliveryRef},
    start::PayloadRef,
};
use novarocks_cluster_types::UniqueId;
use novarocks_connector_api::connector::ConnectorReadWireEncoder;
use novarocks_execution_types::{
    AttemptId, QueryExecutionId, QueryId, StageId, TaskId, TaskIdentity,
};
use std::{
    num::NonZeroU64,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

pub(super) fn events() -> (Emit, UnboundedReceiver<SplitEvent>) {
    let (tx, rx) = unbounded_channel();
    (
        Arc::new(move |event| tx.send(event).expect("live writer")),
        rx,
    )
}

pub(super) const PUMP: PayloadRef = PayloadRef(NonZeroU64::MIN);

pub(super) fn payload(id: u64) -> PayloadRef {
    PayloadRef(NonZeroU64::new(id).unwrap())
}

fn execution() -> QueryExecutionId {
    QueryExecutionId::new(QueryId::new(41, 42), AttemptId::new(1).unwrap()).unwrap()
}

pub(super) struct Desk {
    pub(super) desk: Arc<SplitDesk>,
    pub(super) tasks: [TaskIdentity; 2],
    pub(super) targets: [AssignmentTarget; 2],
    pub(super) wake: Arc<CountingWake>,
    pub(super) events: UnboundedReceiver<SplitEvent>,
}

impl Desk {
    pub(super) fn new() -> Self {
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let tasks = [1, 2].map(|id| {
            TaskIdentity::new(
                execution(),
                StageId::new(1).unwrap(),
                TaskId::new(id).unwrap(),
                process,
            )
        });
        let targets = [1, 2].map(|id| AssignmentTarget {
            worker_index: 0,
            task_key: UniqueId::new(1, id),
        });
        let desk = SplitDesk::new(
            PUMP,
            execution(),
            targets
                .iter()
                .zip(tasks)
                .map(|(target, task)| (target.task_key, task))
                .collect(),
        );
        let (emit, events) = events();
        let wake = Arc::new(CountingWake::default());
        desk.start(wake.clone(), emit);
        Self {
            desk,
            tasks,
            targets,
            wake,
            events,
        }
    }

    pub(super) fn begin(
        &self,
        index: usize,
        node: i32,
    ) -> Result<TaskUpdateTicket, TaskUpdateTransportError> {
        let target = &self.targets[index];
        let assignment = PlanNodeAssignmentState::default()
            .assign(node, vec![], true, Arc::new(TerminalOnlyEncoder))
            .unwrap();
        let request = TaskSplitAssignment::new(target.task_key, assignment);
        self.desk.begin(execution(), target, &request)
    }

    pub(super) fn bind(&mut self, index: usize, reference: PayloadRef) -> SplitDeliveryRef {
        let SplitEvent::Update(update) = self.events.try_recv().unwrap() else {
            panic!("expected one update");
        };
        let (task, assignment, fact) = update.bind(reference);
        assert_eq!(task, self.tasks[index]);
        let ExecutorFact::PumpTaskUpdate {
            pump: PUMP,
            delivery,
            task: target,
            domain:
                TaskDomainIntent::SplitAssignment {
                    node,
                    offer,
                    payload,
                    queued_bytes,
                },
        } = fact
        else {
            panic!("expected an assignment for this pump");
        };
        assert_eq!(target, task);
        assert_eq!(payload, reference);
        assert_eq!(node, assignment.node());
        assert_eq!(offer, assignment.offer());
        assert_eq!(queued_bytes, assignment.payload().encoded_len());
        delivery
    }

    pub(super) fn expect_retired(&mut self, reference: PayloadRef) {
        assert!(matches!(self.events.try_recv(), Ok(SplitEvent::Retire(id)) if id == reference));
    }
}

pub(super) struct Source {
    pub(super) pump: Arc<SplitPump>,
    pub(super) enumerations: Arc<AtomicUsize>,
    pub(super) closes: Arc<AtomicUsize>,
    runtime: CoordinatorDataRuntime,
    release: Option<mpsc::Sender<()>>,
}

impl Source {
    pub(super) fn new(fail_close: bool) -> Self {
        let runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
        let (release, held) = mpsc::channel();
        let (plan, enumerations, closes) = failure_observation_plan_with_close(
            execution(),
            runtime.connector_blocking_io().clone(),
            Some(held),
            fail_close,
        );
        let pump = SplitPump::prepare(
            PUMP,
            execution(),
            plan,
            Default::default(),
            runtime.clone(),
            Arc::default(),
        )
        .unwrap();
        Self {
            pump,
            enumerations,
            closes,
            runtime,
            release: Some(release),
        }
    }

    pub(super) async fn wait_for_close(&self) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while self.closes.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the original close starts");
    }

    pub(super) fn release(&mut self) {
        self.release.take().unwrap().send(()).unwrap();
    }

    pub(super) async fn finish(mut self) {
        assert!(self.pump.unresolved().is_none());
        assert_eq!(self.closes.load(Ordering::SeqCst), 1);
        let deadline = Instant::now() + Duration::from_secs(5);
        self.runtime
            .drain_original_apply_until(deadline)
            .await
            .unwrap();
        assert!(self.runtime.original_apply_joined());
        self.runtime
            .drain_original_rpc_until(deadline)
            .await
            .unwrap();
        self.runtime
            .shutdown_connector_io_until(deadline)
            .await
            .unwrap();
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        if let Some(sender) = self.release.take() {
            let _ = sender.send(());
        }
    }
}

struct TerminalOnlyEncoder;

impl ConnectorReadWireEncoder for TerminalOnlyEncoder {
    fn owner(&self) -> &str {
        "split-delivery-test"
    }

    fn encode_relation_payload(
        &self,
        _relation: &novarocks_connector_api::connector::read_stack::ConnectorReadRelation,
    ) -> Result<
        novarocks_connector_types::ConnectorReadRelationPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("split delivery tests never encode a relation")
    }

    fn encode_column_payload(
        &self,
        _column: &novarocks_connector_api::connector::read_stack::ConnectorReadColumnHandle,
    ) -> Result<
        novarocks_connector_types::ConnectorEncodedPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("split delivery tests never encode a column")
    }

    fn encode_transaction_payload(
        &self,
        _transaction: &novarocks_connector_api::connector::read_stack::ConnectorReadTransactionHandle,
    ) -> Result<
        novarocks_connector_types::ConnectorEncodedPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("split delivery tests never encode a transaction")
    }

    fn encode_split_payload(
        &self,
        _split: &novarocks_connector_api::connector::read_stack::ConnectorReadSplit,
    ) -> Result<
        novarocks_connector_types::ConnectorReadSplitPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("split delivery tests never enumerate a split")
    }
}

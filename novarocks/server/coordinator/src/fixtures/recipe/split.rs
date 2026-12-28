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

//! One original Connector enumeration in the installed split assignment.
//! The gate holds its real CPU call; it is neither a protocol conclusion nor
//! a receipt that a BE accepted a SplitAssignment update.
use super::*;
use crate::query_execution::split_assignment_round::RoundSplitAssignmentPlan;
use novarocks_connector_api::connector::{self as spi, read_stack as read};
use novarocks_coordination::split::{AssignmentTarget, ScanNodeKey};
use novarocks_query::preparation::connector_io::ConnectorBlockingIoResponsibility;

/// Where the source wakes its writer.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum SplitWake {
    /// Before it blocks inside the fetch.
    InFetch,
    /// Before the fetch returns without a batch.
    NotReady,
    /// Before it blocks inside the close that follows its last batch.
    InClose,
}

#[derive(Default)]
pub(crate) struct OriginalSplitObservation {
    pub(crate) wake: std::sync::OnceLock<SplitWake>,
    pub(crate) call: Arc<HoldGate>,
    pub(crate) close_call: Arc<HoldGate>,
    pub(crate) closes: AtomicUsize,
    pub(crate) drops: AtomicUsize,
}
struct OriginalSource {
    observed: Arc<OriginalSplitObservation>,
    waker: Option<std::task::Waker>,
    finished: bool,
}
impl OriginalSource {
    fn wake_at(&self, moment: SplitWake) -> bool {
        let due = self.observed.wake.get() == Some(&moment);
        if due {
            self.waker.as_ref().unwrap().wake_by_ref();
        }
        due
    }
}
impl read::ConnectorSplitSource for OriginalSource {
    fn poll_next_batch(
        &mut self,
        cx: &mut std::task::Context<'_>,
        max_size: usize,
        filter: &read::ConnectorReadDynamicFilterSnapshot,
    ) -> std::task::Poll<
        Result<
            read::ConnectorSplitBatch<read::ConnectorReadSplit>,
            novarocks_connector_types::ConnectorError,
        >,
    > {
        self.waker = Some(cx.waker().clone());
        self.wake_at(SplitWake::InFetch);
        if self.wake_at(SplitWake::NotReady) {
            return std::task::Poll::Pending;
        }
        std::task::Poll::Ready(self.next_batch(max_size, filter))
    }
    fn next_batch(
        &mut self,
        max_size: usize,
        _: &read::ConnectorReadDynamicFilterSnapshot,
    ) -> Result<
        read::ConnectorSplitBatch<read::ConnectorReadSplit>,
        novarocks_connector_types::ConnectorError,
    > {
        assert!(max_size > 0);
        self.observed.call.wait();
        self.finished = true;
        Ok(read::ConnectorSplitBatch::new(Vec::new(), true))
    }
    fn is_finished(&self) -> bool {
        self.finished
    }
    fn close(&mut self) -> Result<(), novarocks_connector_types::ConnectorError> {
        assert_eq!(self.observed.closes.fetch_add(1, Ordering::AcqRel), 0);
        if self.wake_at(SplitWake::InClose) {
            self.observed.close_call.wait();
        }
        Ok(())
    }
}
impl Drop for OriginalSource {
    fn drop(&mut self) {
        self.observed.drops.fetch_add(1, Ordering::AcqRel);
    }
}
struct EmptySourceEncoder;
impl spi::ConnectorReadWireEncoder for EmptySourceEncoder {
    fn owner(&self) -> &str {
        "original-empty-split-source"
    }
    fn encode_relation_payload(
        &self,
        _: &read::ConnectorReadRelation,
    ) -> Result<
        novarocks_connector_types::ConnectorReadRelationPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("the original empty source has no relation payload")
    }
    fn encode_column_payload(
        &self,
        _: &read::ConnectorReadColumnHandle,
    ) -> Result<
        novarocks_connector_types::ConnectorEncodedPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("the original empty source has no column payload")
    }
    fn encode_transaction_payload(
        &self,
        _: &read::ConnectorReadTransactionHandle,
    ) -> Result<
        novarocks_connector_types::ConnectorEncodedPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("the original empty source has no transaction payload")
    }
    fn encode_split_payload(
        &self,
        _: &read::ConnectorReadSplit,
    ) -> Result<
        novarocks_connector_types::ConnectorReadSplitPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("the original empty source emits no split payload")
    }
}
pub(crate) async fn original_plan(
    root: TaskIdentity,
    fragment: u32,
    task_key: novarocks_cluster_types::UniqueId,
    scope: &StatementContext,
    window: &ResultWindowAlias,
    data: &CoordinatorDataRuntime,
    observed: Arc<OriginalSplitObservation>,
) -> RoundSplitAssignmentPlan {
    let responsibility = ConnectorBlockingIoResponsibility::admit(scope, window).unwrap();
    let scan = ScanNodeKey::new(fragment, 7);
    let feedback = novarocks_query::filter::feedback::RuntimeFilterFeedbackState::new(
        root.query_execution_id(),
        Default::default(),
    )
    .unwrap();
    let source = OwnedSource::new(
        scan,
        Box::new(OriginalSource {
            observed,
            waker: None,
            finished: false,
        }),
        Arc::new(EmptySourceEncoder),
        Arc::new(feedback),
        Vec::new(),
        Some(responsibility),
    );
    RoundSplitAssignmentPlan::new(
        BTreeMap::from([(
            scan,
            vec![AssignmentTarget {
                worker_index: 0,
                task_key,
            }],
        )]),
        vec![source],
        Duration::ZERO,
        data.connector_blocking_io().clone(),
    )
}

use novarocks_query::preparation::scan_source::OwnedSource;

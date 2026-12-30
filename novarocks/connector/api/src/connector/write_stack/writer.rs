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

//! Backend-local writer execution contract.
//!
//! One driver's asynchronous owner task exclusively owns exactly one
//! [`ConnectorBatchWriter`] for its whole lifetime: it opens it, appends to it,
//! and either finishes or aborts it. No writer is shared between drivers, so
//! no driver waits for another writer to finish. Early-effect writers share
//! only short synchronous updates to their Task's effect totals.

use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use novarocks_connector_types::ConnectorMutationContributionGroupId;

use crate::connector::write_stack::runtime::{ConnectorCommitFragment, ConnectorWriterHandle};
use crate::connector::{
    CatalogHandle, ConnectorError, ConnectorErrorKind, ConnectorRequestContext,
};
use novarocks_connector_types::WriteTargetOrdinal;

/// Where, in this exact execution attempt, a writer is running.
///
/// A connector may use these facts for attempt-local output naming, logging,
/// metrics, and failure localization. They are never an external commit
/// authority, never part of a commit fragment's identity, and never a recovery
/// token: losing or replaying them cannot change what was or was not committed.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct ConnectorWriterPhysicalContext {
    execution_query_id: [u8; 16],
    execution_attempt_id: u64,
    task_key: [u8; 16],
    driver_id: u32,
    writer_ordinal: u32,
}

impl ConnectorWriterPhysicalContext {
    pub const fn new(
        execution_query_id: [u8; 16],
        execution_attempt_id: u64,
        task_key: [u8; 16],
        driver_id: u32,
        writer_ordinal: u32,
    ) -> Self {
        Self {
            execution_query_id,
            execution_attempt_id,
            task_key,
            driver_id,
            writer_ordinal,
        }
    }

    pub const fn execution_query_id(&self) -> [u8; 16] {
        self.execution_query_id
    }

    pub const fn execution_attempt_id(&self) -> u64 {
        self.execution_attempt_id
    }

    pub const fn task_key(&self) -> [u8; 16] {
        self.task_key
    }

    pub const fn driver_id(&self) -> u32 {
        self.driver_id
    }

    pub const fn writer_ordinal(&self) -> u32 {
        self.writer_ordinal
    }
}

/// Identity attached by the receiving task to one shard chunk. The sender
/// identity comes from the authenticated exchange roster and the driver
/// count from that task's frozen assignment. Neither is a payload column.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConnectorPositionShardSource {
    group: ConnectorMutationContributionGroupId,
    task_key: [u8; 16],
    driver_count: NonZeroU32,
}

impl ConnectorPositionShardSource {
    pub const fn new(
        group: ConnectorMutationContributionGroupId,
        task_key: [u8; 16],
        driver_count: NonZeroU32,
    ) -> Self {
        Self {
            group,
            task_key,
            driver_count,
        }
    }

    pub const fn group(&self) -> ConnectorMutationContributionGroupId {
        self.group
    }

    pub const fn task_key(&self) -> [u8; 16] {
        self.task_key
    }

    pub const fn driver_count(&self) -> NonZeroU32 {
        self.driver_count
    }
}

/// Immutable connector state for one bound input. Clones share both the
/// decoded recipe and its preparation. Neither may carry physical writer I/O.
#[derive(Clone)]
pub struct ConnectorPreparedWriter {
    handle: ConnectorWriterHandle,
    pub(super) state: super::runtime::OpaqueWritePayload,
}

impl ConnectorPreparedWriter {
    pub fn new<T: Send + Sync + 'static>(handle: ConnectorWriterHandle, state: T) -> Self {
        Self {
            handle,
            state: super::runtime::OpaqueWritePayload::new(state),
        }
    }

    pub const fn handle(&self) -> &ConnectorWriterHandle {
        &self.handle
    }
}

/// The Task retains this evidence independently of the driver, its connection,
/// and its success fragments. One snapshot covers all writers of this Task.
#[derive(Clone, Default)]
pub struct ConnectorWriteEffects(Arc<Mutex<WriteEffects>>);

#[derive(Default)]
struct WriteEffects {
    committed: u64,
    unknown: u128,
}

impl ConnectorWriteEffects {
    /// Register a possible externally visible write before polling the send.
    /// Staging a private artifact does not affect the destination.
    pub fn begin(&self, rows: u64) -> ConnectorPendingWrite {
        let mut state = self.0.lock().expect("Task write effects");
        state.unknown += u128::from(rows);
        ConnectorPendingWrite {
            effects: self.clone(),
            rows,
        }
    }

    /// Confirmed affected rows and rows whose outcome is still unknown.
    pub fn snapshot(&self) -> (u64, u64) {
        let state = self.0.lock().expect("Task write effects");
        (
            state.committed,
            u64::try_from(state.unknown).unwrap_or(u64::MAX),
        )
    }
}

/// Each send may be settled once. Dropping the future on cancellation or
/// connection loss leaves its full unresolved range in the Task.
#[must_use = "leave the send unresolved only when its effect is unknown"]
pub struct ConnectorPendingWrite {
    effects: ConnectorWriteEffects,
    rows: u64,
}

impl ConnectorPendingWrite {
    /// Register another execution owned by the same transaction before sending it.
    pub fn extend(&mut self, rows: u64) {
        let mut state = self.effects.0.lock().expect("Task write effects");
        state.unknown += u128::from(rows);
        self.rows += rows;
    }

    pub fn committed(self, affected: u64) {
        self.partial(affected, 0);
    }

    pub fn rolled_back(self) {
        self.partial(0, 0);
    }

    /// Resolve the known portion, keeping only the uncertain part outstanding.
    pub fn partial(self, committed: u64, unknown: u64) {
        let mut state = self.effects.0.lock().expect("Task write effects");
        state.unknown -= u128::from(self.rows - unknown);
        state.committed = state.committed.saturating_add(committed);
    }
}

/// Everything one driver needs to open its own writer.
pub struct ConnectorOpenWriterRequest {
    pub prepared: ConnectorPreparedWriter,
    pub target: WriteTargetOrdinal,
    pub expected_schema: SchemaRef,
    pub physical: ConnectorWriterPhysicalContext,
    pub context: ConnectorRequestContext,
    pub resources: Option<crate::connector::ConnectorExecutionResources>,
    /// Observation for writes accepted by this Task's data or delete files.
    pub physical_written_bytes: Option<crate::connector::ConnectorIoBytesRecorder>,
}

/// The original writer's complete but unsealed output inventory.
pub trait ConnectorPreparedWriterFinish: Send {
    fn fragments(&self) -> &[ConnectorCommitFragment];

    /// Revoke the original writer's deletion authority and move its inventory.
    /// This transition is infallible and does no allocation, I/O or callbacks.
    fn seal(self: Box<Self>) -> Vec<ConnectorCommitFragment>;
}

/// A driver-local asynchronous writer.
///
/// Every lifecycle future is polled by the writer's single-owner I/O task, never
/// by the driver. `finish` returns zero or more independent commit fragments — one per written
/// artifact — instead of a single opaque report document. By default a failure
/// leaves the destination unpublished. The coordinator owns staging cleanup
/// and only imports rows from confirmed fragments. An explicitly admitted
/// early-effect target can commit batches before finish. Those writers record
/// possible and confirmed changes in the original Task before relinquishing
/// control. A missing fragment never proves that no such change took place.
#[async_trait::async_trait]
pub trait ConnectorBatchWriter: Send {
    async fn append(&mut self, batch: RecordBatch) -> Result<(), ConnectorError>;

    /// Consume one position-shard batch from a single authenticated source.
    async fn append_position_shards(
        &mut self,
        _source: ConnectorPositionShardSource,
        _batch: RecordBatch,
    ) -> Result<(), ConnectorError> {
        Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "Connector writer does not admit position shards",
        ))
    }

    /// Seal this writer's complete output and describe every staged artifact.
    /// Before returning success, revoke this writer's local deletion authority
    /// over those artifacts. Later abort, Drop, transport loss, task/context
    /// retirement and an absent FE receipt must not regain that authority.
    /// The original supervised output carrier owns transport custody; only the
    /// FE's complete receiving path can authorize subsequent publication or
    /// exact cleanup. Sealing itself neither commits nor proves FE receipt.
    ///
    /// Failure before sealing keeps local cleanup with this same writer. An
    /// empty successful output is sealed too and is not a failure.
    async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
        Ok(self.prepare_finish().await?.seal())
    }

    /// Complete fallible staging while keeping the original deletion journal
    /// live. The returned borrow exposes the full inventory to the existing
    /// output author. Dropping it ends the borrow without sealing: the original
    /// writer remains the only author that can abort these staged artifacts.
    async fn prepare_finish(
        &mut self,
    ) -> Result<Box<dyn ConnectorPreparedWriterFinish + '_>, ConnectorError> {
        Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "Connector writer does not support pre-seal output authorization",
        ))
    }

    /// Observe a completed seal from a caller using the prepared inventory.
    /// Observation is performed after the actual seal, outside its transition.
    fn observe_sealed_finish(&self, _fragments: usize) {}

    /// Local cleanup of still-unsealed artifacts after failure or cancellation.
    /// A successfully sealed writer must treat this as an idempotent no-op.
    /// It never reaches external catalog metadata. Unconfirmed deletions remain
    /// the same writer's responsibility until actual disposition.
    async fn abort(&mut self) -> Result<(), ConnectorError>;
}

/// The backend-local write capability of one exact catalog generation.
///
/// It can prepare and open writers. There is deliberately no begin,
/// finish, abort, or reconcile here: a backend never holds a commit session and
/// never mutates catalog metadata.
#[async_trait::async_trait]
pub trait ConnectorWriteExecution: Send + Sync {
    fn catalog_handle(&self) -> &CatalogHandle;

    /// Prepare the immutable input once during Task binding. This operation
    /// cannot access credentials or perform I/O. Stateless writers only need
    /// the original decoded handle.
    fn prepare_writer(
        &self,
        handle: ConnectorWriterHandle,
        _target: WriteTargetOrdinal,
        _expected_schema: &SchemaRef,
    ) -> Result<ConnectorPreparedWriter, ConnectorError> {
        Ok(ConnectorPreparedWriter::new(handle, ()))
    }

    /// Construct one driver-local writer without publishing or staging any
    /// external effect before returning it. The future must be cancellation
    /// safe: dropping it may abandon construction and there is no writer value
    /// available to receive `abort`. Local artifacts are cleaned by the writer. Shared
    /// staging objects remain under the coordinator's cleanup authority.
    async fn open_writer(
        &self,
        request: ConnectorOpenWriterRequest,
    ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError>;
}

/// Build the backend write capability for one frozen catalog generation.
pub trait ConnectorWriteExecutionFactory: Send + Sync {
    fn build(
        &self,
        properties: &crate::connector::CatalogProperties,
    ) -> Result<Arc<dyn ConnectorWriteExecution>, ConnectorError>;
}

#[cfg(test)]
mod effect_tests {
    use super::ConnectorWriteEffects;

    #[test]
    fn write_effects_keep_committed_and_uncertain_rows_without_a_fragment() {
        let task = ConnectorWriteEffects::default();
        let a = task.clone();
        let b = task.clone();
        a.begin(6).committed(5);
        let mut first = a.begin(1);
        first.extend(2);
        let second = b.begin(4);
        assert_eq!(task.snapshot(), (5, 7));
        first.rolled_back();
        second.partial(2, 1);
        assert_eq!(task.snapshot(), (7, 1));
        drop(b.begin(2));
        drop((a, b));
        assert_eq!(task.snapshot(), (7, 3));
    }
}

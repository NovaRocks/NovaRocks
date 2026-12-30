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
//! the append path holds no cross-driver lock and there is no "last driver
//! finishes" protocol.

use std::num::NonZeroU32;
use std::sync::Arc;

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
/// artifact — instead of a single opaque report document. A writer that fails
/// any step must leave the destination unpublished. A shared staging table
/// may contain committed batches. Its coordinator owns both cleanup and
/// publication, and only imports rows from confirmed writer fragments.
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

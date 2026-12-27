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

//! Worker-owned connector writer lifecycle and its role-local observation port.
//!
//! A Worker opens and drives the writer that one of its drivers owns.  Runtime
//! metrics, logging, and debug fault selection remain role-local effects, so
//! this module emits already-observed lifecycle facts through a one-way port
//! instead of depending on an RPC adapter.  The port cannot open a writer,
//! produce a fragment, or alter a writer result.  Its only control result is a
//! debug-only request to hold an already-live append; the Worker retains the
//! pending future and cancellation ownership.

use std::sync::Arc;

use arrow::array::RecordBatch;
use novarocks_connector_api::connector::write_stack::{
    ConnectorBatchWriter, ConnectorCommitFragment, ConnectorOpenWriterRequest,
    ConnectorWriteExecution, ConnectorWriterPhysicalContext,
};
use novarocks_connector_types::WriteTargetOrdinal;
use novarocks_connector_types::{CatalogHandle, ConnectorError};
use novarocks_execution_types::QueryExecutionId;

/// Immutable identity of one driver-local connector writer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConnectorWriterObservation {
    execution_id: QueryExecutionId,
    node_id: i32,
    target: WriteTargetOrdinal,
    physical: ConnectorWriterPhysicalContext,
}

impl ConnectorWriterObservation {
    pub const fn new(
        execution_id: QueryExecutionId,
        node_id: i32,
        target: WriteTargetOrdinal,
        physical: ConnectorWriterPhysicalContext,
    ) -> Self {
        Self {
            execution_id,
            node_id,
            target,
            physical,
        }
    }

    pub const fn execution_id(&self) -> QueryExecutionId {
        self.execution_id
    }

    pub const fn node_id(&self) -> i32 {
        self.node_id
    }

    pub const fn target(&self) -> WriteTargetOrdinal {
        self.target
    }

    pub const fn physical(&self) -> ConnectorWriterPhysicalContext {
        self.physical
    }
}

/// A Worker-owned writer lifecycle fact for a role-local observer to render.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorWriteObservation {
    WriterOpened {
        writer: ConnectorWriterObservation,
        catalog: CatalogHandle,
    },
    WriterOpenFailed {
        writer: ConnectorWriterObservation,
        catalog: CatalogHandle,
        reason: String,
    },
    WriterFinished {
        writer: ConnectorWriterObservation,
        rows: u64,
        commit_fragments: u64,
    },
    WriterFinishFailed {
        writer: ConnectorWriterObservation,
        rows: u64,
        reason: String,
    },
    WriterAborted {
        writer: ConnectorWriterObservation,
        rows: u64,
        outcome: ConnectorWriterAbortOutcome,
    },
}

/// The settled outcome of a best-effort local writer abort.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorWriterAbortOutcome {
    Succeeded,
    Failed,
}

/// The role-local action owner retains its original permission and decides
/// when a selected debug hold ends. Worker polls this future inside the
/// original append; it neither interprets control files nor spawns a waiter.
#[cfg(novarocks_dev_controls)]
pub type ConnectorAppendHold = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<(), ConnectorError>> + Send + 'static>,
>;

/// Renders Worker-observed connector writer facts without gaining write
/// authority.
pub trait ConnectorWriteObservationPort: Send + Sync {
    fn observe(&self, observation: ConnectorWriteObservation);

    /// Selected-action hold only; Worker retains the connector operation and
    /// its original cancellation owner. Action/role end merely releases it.
    #[cfg(novarocks_dev_controls)]
    fn hold_append(
        &self,
        _writer: ConnectorWriterObservation,
    ) -> Result<Option<ConnectorAppendHold>, ConnectorError> {
        Ok(None)
    }
}

/// The Worker-owned decorator around one query-leased write capability.
///
/// It forwards all connector authority unchanged.  The decorator observes facts
/// only after each corresponding connector call settles, so an observer cannot
/// manufacture a writer, a row count, or a commit fragment.
pub struct ObservedConnectorWriteExecution {
    inner: Arc<dyn ConnectorWriteExecution>,
    execution_id: QueryExecutionId,
    node_id: i32,
    observation: Arc<dyn ConnectorWriteObservationPort>,
    #[cfg(novarocks_dev_controls)]
    writer_observer: Option<Arc<dyn novarocks_execution::runtime::exchange::TestEventObserver>>,
    #[cfg(novarocks_dev_controls)]
    writer_role: &'static str,
}

impl ObservedConnectorWriteExecution {
    pub fn new(
        inner: Arc<dyn ConnectorWriteExecution>,
        execution_id: QueryExecutionId,
        node_id: i32,
        observation: Arc<dyn ConnectorWriteObservationPort>,
        #[cfg(novarocks_dev_controls)] writer_observer: Option<
            Arc<dyn novarocks_execution::runtime::exchange::TestEventObserver>,
        >,
    ) -> Self {
        Self {
            inner,
            execution_id,
            node_id,
            observation,
            #[cfg(novarocks_dev_controls)]
            writer_observer,
            #[cfg(novarocks_dev_controls)]
            writer_role: "data",
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub fn with_writer_role(mut self, role: &'static str) -> Self {
        self.writer_role = role;
        self
    }
}

#[async_trait::async_trait]
impl ConnectorWriteExecution for ObservedConnectorWriteExecution {
    fn catalog_handle(&self) -> &CatalogHandle {
        self.inner.catalog_handle()
    }

    fn prepare_writer(
        &self,
        handle: novarocks_connector_api::connector::write_stack::ConnectorWriterHandle,
        target: WriteTargetOrdinal,
        expected_schema: &arrow::datatypes::SchemaRef,
    ) -> Result<
        novarocks_connector_api::connector::write_stack::ConnectorPreparedWriter,
        ConnectorError,
    > {
        self.inner.prepare_writer(handle, target, expected_schema)
    }

    async fn open_writer(
        &self,
        request: ConnectorOpenWriterRequest,
    ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError> {
        let writer = ConnectorWriterObservation::new(
            self.execution_id,
            self.node_id,
            request.target,
            request.physical,
        );
        let catalog = self.inner.catalog_handle().clone();
        // The debug hold borrows only the already-admitted operation control.
        // It must not wait for the longer-lived role session after Task stop.
        #[cfg(novarocks_dev_controls)]
        let append_control = request.context.original_operation_control();
        #[cfg(novarocks_dev_controls)]
        let append_stop = request.context.stop().clone();
        match self.inner.open_writer(request).await {
            Ok(inner) => {
                self.observation
                    .observe(ConnectorWriteObservation::WriterOpened { writer, catalog });
                #[cfg(novarocks_dev_controls)]
                emit_writer_marker(
                    self.writer_observer.as_deref(),
                    novarocks_observation_markers::CONNECTOR_WRITER_OPENED,
                    writer,
                    self.writer_role,
                );
                Ok(Box::new(ObservedConnectorBatchWriter {
                    inner,
                    writer,
                    observation: Arc::clone(&self.observation),
                    rows: 0,
                    #[cfg(novarocks_dev_controls)]
                    append_control,
                    #[cfg(novarocks_dev_controls)]
                    append_stop,
                }))
            }
            Err(error) => {
                self.observation
                    .observe(ConnectorWriteObservation::WriterOpenFailed {
                        writer,
                        catalog,
                        reason: error.to_string(),
                    });
                Err(error)
            }
        }
    }
}

/// One driver's writer, wrapped so its rows and lifecycle facts remain local
/// to the Worker that actually drove it.
struct ObservedConnectorBatchWriter {
    inner: Box<dyn ConnectorBatchWriter>,
    writer: ConnectorWriterObservation,
    observation: Arc<dyn ConnectorWriteObservationPort>,
    rows: u64,
    #[cfg(novarocks_dev_controls)]
    append_control: novarocks_connector_api::connector::ConnectorOperationControlView,
    #[cfg(novarocks_dev_controls)]
    append_stop: novarocks_resource_api::stop::StopToken,
}

impl ObservedConnectorBatchWriter {
    async fn append_batch(
        &mut self,
        source: Option<
            novarocks_connector_api::connector::write_stack::ConnectorPositionShardSource,
        >,
        batch: RecordBatch,
    ) -> Result<(), ConnectorError> {
        #[cfg(novarocks_dev_controls)]
        if let Some(release) = self.observation.hold_append(self.writer)? {
            use novarocks_connector_api::connector::ConnectorOperationControl;
            // No connector append has started yet. Ending this artificial wait
            // never drops an in-flight connector future or reborrows its writer.
            let mut release = std::pin::pin!(release);
            let released = loop {
                let deadline = self.append_control.deadline();
                tokio::select! {
                    outcome = &mut release => break outcome,
                    _ = self.append_stop.stopped() => break Ok(()),
                    _ = tokio::time::sleep_until(deadline.into()) => break Ok(()),
                    _ = self.append_control.deadline_shortened_since(deadline) => {}
                }
            };
            // Preserve the original operation author's typed stop/deadline
            // failure. Action/role end alone just releases the debugging hold.
            self.append_control.check_active()?;
            released?;
        }
        let rows = batch.num_rows() as u64;
        match source {
            Some(source) => self.inner.append_position_shards(source, batch).await?,
            None => self.inner.append(batch).await?,
        }
        self.rows = self.rows.saturating_add(rows);
        Ok(())
    }
}

#[async_trait::async_trait]
impl ConnectorBatchWriter for ObservedConnectorBatchWriter {
    async fn append(&mut self, batch: RecordBatch) -> Result<(), ConnectorError> {
        self.append_batch(None, batch).await
    }

    async fn append_position_shards(
        &mut self,
        source: novarocks_connector_api::connector::write_stack::ConnectorPositionShardSource,
        batch: RecordBatch,
    ) -> Result<(), ConnectorError> {
        self.append_batch(Some(source), batch).await
    }

    async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
        match self.inner.finish().await {
            Ok(fragments) => {
                self.observation
                    .observe(ConnectorWriteObservation::WriterFinished {
                        writer: self.writer,
                        rows: self.rows,
                        commit_fragments: fragments.len() as u64,
                    });
                Ok(fragments)
            }
            Err(error) => {
                self.observation
                    .observe(ConnectorWriteObservation::WriterFinishFailed {
                        writer: self.writer,
                        rows: self.rows,
                        reason: error.to_string(),
                    });
                Err(error)
            }
        }
    }

    async fn prepare_finish(
        &mut self,
    ) -> Result<
        Box<
            dyn novarocks_connector_api::connector::write_stack::ConnectorPreparedWriterFinish + '_,
        >,
        ConnectorError,
    > {
        match self.inner.prepare_finish().await {
            Ok(prepared) => Ok(prepared),
            Err(error) => {
                self.observation
                    .observe(ConnectorWriteObservation::WriterFinishFailed {
                        writer: self.writer,
                        rows: self.rows,
                        reason: error.to_string(),
                    });
                Err(error)
            }
        }
    }

    fn observe_sealed_finish(&self, fragments: usize) {
        self.inner.observe_sealed_finish(fragments);
        self.observation
            .observe(ConnectorWriteObservation::WriterFinished {
                writer: self.writer,
                rows: self.rows,
                commit_fragments: fragments as u64,
            });
    }

    async fn abort(&mut self) -> Result<(), ConnectorError> {
        let result = self.inner.abort().await;
        self.observation
            .observe(ConnectorWriteObservation::WriterAborted {
                writer: self.writer,
                rows: self.rows,
                outcome: if result.is_ok() {
                    ConnectorWriterAbortOutcome::Succeeded
                } else {
                    ConnectorWriterAbortOutcome::Failed
                },
            });
        result
    }
}

/// The owner supplies a live, bounded observation grant; no startup boolean
/// can keep this evidence surface active after its session closes.
#[cfg(novarocks_dev_controls)]
fn emit_writer_marker(
    observer: Option<&dyn novarocks_execution::runtime::exchange::TestEventObserver>,
    marker: &str,
    writer: ConnectorWriterObservation,
    role: &str,
) {
    if let Some(observer) = observer {
        let execution = writer.execution_id();
        let physical = writer.physical();
        let bytes = physical.task_key();
        // The original runtime binding authors these two big-endian halves.
        // Render the same identity as the Task's prepared-DOP observation.
        let high = i64::from_be_bytes(bytes[..8].try_into().expect("fixed identity high half"));
        let low = i64::from_be_bytes(bytes[8..].try_into().expect("fixed identity low half"));
        observer.observe(&format!(
            "{marker} execution_id={}:{}:{} task_key={high:x}:{low:x} plan_node={} write_target={} driver_id={} writer_ordinal={} role={role}",
            execution.query_id().high(),
            execution.query_id().low(),
            execution.attempt_id().get(),
            writer.node_id(),
            writer.target().get(),
            physical.driver_id(),
            physical.writer_ordinal(),
        ));
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::{Duration, Instant};

    use novarocks_connector_api::connector::ConnectorRequestContext;
    use novarocks_connector_api::connector::write_stack::{
        TypedConnectorWriteRuntime, WriteRuntimeAdapter,
    };
    use novarocks_connector_types::WriteTargetOrdinal;
    use novarocks_connector_types::{CatalogName, CatalogVersion, ConnectorName};
    use novarocks_execution_types::{AttemptId, QueryId};
    use novarocks_resource_api::stop::StopSource;

    use super::*;

    fn catalog_handle() -> CatalogHandle {
        CatalogHandle::new(
            CatalogName::try_from_canonical("write_test").expect("canonical catalog name"),
            CatalogVersion::from_bytes([5; 32]),
        )
    }

    #[derive(Debug)]
    struct StubWriteRuntime {
        binding: novarocks_connector_types::ConnectorWriteBinding,
    }

    impl StubWriteRuntime {
        fn new() -> Self {
            let catalog_handle = catalog_handle();
            Self {
                binding: novarocks_connector_types::ConnectorWriteBinding::new(
                    catalog_handle,
                    ConnectorName::parse("iceberg").expect("connector name"),
                ),
            }
        }
    }

    impl TypedConnectorWriteRuntime for StubWriteRuntime {
        type CommitSession = ();
        type WriterHandle = ();
        type CommitFragment = ();

        fn binding(&self) -> &novarocks_connector_types::ConnectorWriteBinding {
            &self.binding
        }
    }

    fn adapter() -> WriteRuntimeAdapter<StubWriteRuntime> {
        WriteRuntimeAdapter::new(Arc::new(StubWriteRuntime::new()))
    }

    fn execution_id() -> QueryExecutionId {
        QueryExecutionId::new(QueryId::new(31, 41), AttemptId::new(2).expect("attempt"))
            .expect("execution id")
    }

    fn target() -> WriteTargetOrdinal {
        WriteTargetOrdinal::try_new(0).expect("bounded ordinal")
    }

    fn request_context() -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(60),
            StopSource::new().view(),
            novarocks_connector_types::OperationIdentity::Statement(
                novarocks_connector_types::ConnectorIdentity::new(
                    "alice",
                    vec!["sales".into(), "staff".into()],
                )
                .unwrap(),
            ),
        )
        .expect("request context")
    }

    struct CountingWriteExecution {
        catalog_handle: CatalogHandle,
        opened: Arc<Mutex<Vec<(u32, u32)>>>,
    }

    struct CountingWriter;

    #[async_trait::async_trait]
    impl ConnectorBatchWriter for CountingWriter {
        async fn append(&mut self, _: RecordBatch) -> Result<(), ConnectorError> {
            Ok(())
        }

        async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
            Ok(Vec::new())
        }

        async fn abort(&mut self) -> Result<(), ConnectorError> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl ConnectorWriteExecution for CountingWriteExecution {
        fn catalog_handle(&self) -> &CatalogHandle {
            &self.catalog_handle
        }

        async fn open_writer(
            &self,
            request: ConnectorOpenWriterRequest,
        ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError> {
            self.opened.lock().expect("opened").push((
                request.physical.driver_id(),
                request.physical.writer_ordinal(),
            ));
            Ok(Box::new(CountingWriter))
        }
    }

    #[derive(Default)]
    struct RecordingObservation(Mutex<Vec<ConnectorWriteObservation>>);

    impl ConnectorWriteObservationPort for RecordingObservation {
        fn observe(&self, observation: ConnectorWriteObservation) {
            self.0.lock().expect("observations").push(observation);
        }
    }

    #[tokio::test]
    async fn the_worker_writer_runtime_observes_the_settled_open_and_finish_facts() {
        let opened = Arc::new(Mutex::new(Vec::new()));
        let inner = Arc::new(CountingWriteExecution {
            catalog_handle: catalog_handle(),
            opened: Arc::clone(&opened),
        });
        let observation = Arc::new(RecordingObservation::default());
        let observed = ObservedConnectorWriteExecution::new(
            inner,
            execution_id(),
            7,
            Arc::clone(&observation) as Arc<dyn ConnectorWriteObservationPort>,
            #[cfg(novarocks_dev_controls)]
            None,
        );
        let physical = ConnectorWriterPhysicalContext::new([1; 16], 2, [3; 16], 4, 5);
        let mut writer = observed
            .open_writer(ConnectorOpenWriterRequest {
                physical_written_bytes: None,
                resources: None,
                prepared:
                    novarocks_connector_api::connector::write_stack::ConnectorPreparedWriter::new(
                        adapter().wrap_writer_handle(()),
                        (),
                    ),
                target: target(),
                expected_schema: Arc::new(arrow::datatypes::Schema::empty()),
                physical,
                context: request_context(),
            })
            .await
            .expect("open writer");
        writer.finish().await.expect("finish writer");

        assert_eq!(*opened.lock().expect("opened"), vec![(4, 5)]);
        assert_eq!(
            *observation.0.lock().expect("observations"),
            vec![
                ConnectorWriteObservation::WriterOpened {
                    writer: ConnectorWriterObservation::new(execution_id(), 7, target(), physical),
                    catalog: catalog_handle(),
                },
                ConnectorWriteObservation::WriterFinished {
                    writer: ConnectorWriterObservation::new(execution_id(), 7, target(), physical),
                    rows: 0,
                    commit_fragments: 0,
                },
            ]
        );
    }
}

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

//! The connector scan source and its scan operation.
//!
//! Responsibilities:
//! - Turns one decoded read descriptor plus one installed typed provider into
//!   an execution `ScanSource`/`ScanOp` pair.
//! - Hands each installed driver a stream over the Task's shared split queue.
//!   One split becomes one provider page stream, whose pages become `Chunk`s
//!   through the execution-owned page converter (see [`stream`]).
//! - Owns terminal cleanup: terminating the scan stops its successor window,
//!   closes its queue and cancels its readers.
//!
//! Key exported interfaces:
//! - Types: `ConnectorScanSource`, `ConnectorScanOp`.
//!
//! Current limitations:
//! - The provider receives the descriptor's complete, unconstrained filter.
//!   Runtime filters apply to rows in the compiled scan source.
//!
//! Connector neutrality: this file holds protocol-validated carriers and trait
//! objects only. It never matches a connector variant and never downcasts, so it
//! compiles with no connector crate in the dependency graph.

use novarocks_execution::runtime::task::connector_failure::{
    ConnectorCallFailure, ConnectorOperation,
};
use novarocks_execution::runtime::task::{ExecutionFailure, ExecutionResult};
use std::sync::Arc;

use crate::ConnectorReadDescriptor;
use crate::ScanStreamHost;
use crate::connector_batch_transform::ConnectorBatchTransform;
use crate::connector_preparation_flow::StreamPreparationFlow;
use crate::read_attempt::ReceivedReadSplit;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_api::connector::read_stack::{
    ConnectorPageSourceProvider, ConnectorSession,
};
use novarocks_execution::connector::SplitQueues;
use novarocks_execution::exec::chunk::{Chunk, ChunkSchemaRef};
use novarocks_execution::exec::node::scan::{ScanOp, ScanSource, ScanStreamSource};
use novarocks_local_program::SlotId;
use novarocks_resource_api::stop::StopSource;

mod stream;

pub use stream::TaskScanCapacity;

type PageSourceProviderFactory =
    Arc<dyn Fn() -> ExecutionResult<Arc<dyn ConnectorPageSourceProvider>> + Send + Sync>;

/// Decode retains only construction work. Admission installs the real tracker
/// before `ScanSource::bind` calls this factory and opens a provider.
enum ReadProvider<P: ?Sized> {
    Ready(Arc<P>),
    Deferred(Arc<dyn Fn() -> ExecutionResult<Arc<P>> + Send + Sync>),
}

impl<P: ?Sized> Clone for ReadProvider<P> {
    fn clone(&self) -> Self {
        match self {
            Self::Ready(provider) => Self::Ready(Arc::clone(provider)),
            Self::Deferred(factory) => Self::Deferred(Arc::clone(factory)),
        }
    }
}

impl<P: ?Sized> ReadProvider<P> {
    fn resolve(&self) -> ExecutionResult<Arc<P>> {
        match self {
            Self::Ready(provider) => Ok(Arc::clone(provider)),
            Self::Deferred(factory) => factory(),
        }
    }
}

/// Everything one connector scan needs, shared by the source, the op, and the
/// stream the op hands out.
#[derive(Clone)]
struct ConnectorScanShared {
    reader_measurement:
        Option<Arc<novarocks_execution::runtime::task_measurements::OperatorMeasurement>>,
    #[cfg(novarocks_dev_controls)]
    reader_close_hold: Option<ReaderCloseHold>,
    /// Immutable SPI facts decoded at the edge. It names the relation,
    /// assignments, and complete dynamic filter without retaining a carrier.
    descriptor: ConnectorReadDescriptor,
    provider: ReadProvider<dyn ConnectorPageSourceProvider>,
    session: ConnectorSession,
    #[cfg(novarocks_dev_controls)]
    test_observation: Option<Arc<dyn novarocks_execution::runtime::exchange::TestEventObserver>>,
    /// Deadline and cancellation: checked before every open and on every
    /// driver turn.
    request: ConnectorRequestContext,
    scan_stop: StopSource,
    plan_node_id: i32,
    /// Ordered read slot ids. `slot_ids[i]` names page channel `i`. These are
    /// the columns the connector itself produces, which is not necessarily the
    /// node's whole output.
    slot_ids: Vec<SlotId>,
    output_schema: ChunkSchemaRef,
    /// Optional transformation from the connector read schema to the frozen
    /// scan output schema. Ordinary scans bind the output in the page converter.
    output_materialization: Option<OutputMaterialization>,
    stream_host: ScanStreamHost,
}

#[cfg(novarocks_dev_controls)]
pub type ReaderCloseHold = Arc<
    dyn Fn(
            i32,
            u64,
        ) -> futures::future::BoxFuture<
            'static,
            Result<(), novarocks_connector_types::ConnectorError>,
        > + Send
        + Sync,
>;

/// How one scan turns the connector's read columns into the node's output.
#[derive(Clone)]
struct OutputMaterialization {
    transform: Arc<dyn ConnectorBatchTransform>,
}

impl ConnectorScanShared {
    /// Turn one read chunk into the node's output chunk.
    ///
    /// Ordinary output was already checked and retagged by its page converter.
    fn materialize_output(
        &self,
        chunk: Chunk,
        factory: &dyn novarocks_execution::exec::pipeline::operator::InputConstructionFactory,
    ) -> ExecutionResult<Chunk> {
        materialize_output(self.output_materialization.as_ref(), chunk, factory)
    }

    /// Fail fast on a cancelled or expired attempt, before any provider call.
    fn check_liveness(&self, operation: ConnectorOperation) -> ExecutionResult<()> {
        use novarocks_connector_api::connector::ConnectorOperationControl;
        self.request
            .check_active()
            .map_err(|cause| ConnectorCallFailure::new(operation, cause).into())
    }
}

/// Turn one read chunk into the node's output chunk.
///
/// Ordinary output was already checked and retagged by its page converter.
fn materialize_output(
    materialization: Option<&OutputMaterialization>,
    chunk: Chunk,
    factory: &dyn novarocks_execution::exec::pipeline::operator::InputConstructionFactory,
) -> ExecutionResult<Chunk> {
    let Some(materialization) = materialization else {
        return Ok(chunk);
    };
    materialization.transform.transform(chunk, factory)
}

/// Emit one connector-reader evidence marker, behind the shared test gate.
///
/// It prints scheduling identity and nothing else: a marker must never carry a
/// credential, a key metadata blob, or any part of a data value.
#[cfg(novarocks_dev_controls)]
fn emit_page_source_marker(
    observation: Option<&dyn novarocks_execution::runtime::exchange::TestEventObserver>,
    marker: &str,
    plan_node_id: i32,
    sequence_id: Option<u64>,
) {
    if let Some(observer) = observation {
        let event = match sequence_id {
            Some(sequence_id) => {
                format!("{marker} plan_node={plan_node_id} sequence={sequence_id}")
            }
            None => format!("{marker} plan_node={plan_node_id}"),
        };
        observer.observe(&event);
    }
}

/// A physical source for one connector scan node of one task attempt.
///
/// The source carries no split: splits arrive at runtime through the task's
/// per-plan-node queue, so binding it never waits for enumeration.
pub struct ConnectorScanSource {
    shared: Arc<ConnectorScanShared>,
    queues: Arc<SplitQueues<ReceivedReadSplit>>,
    group: Option<(usize, Arc<TaskScanCapacity>)>,
}

impl ConnectorScanSource {
    pub fn new(
        descriptor: ConnectorReadDescriptor,
        provider: Arc<dyn ConnectorPageSourceProvider>,
        session: ConnectorSession,
        request: ConnectorRequestContext,
        queues: Arc<SplitQueues<ReceivedReadSplit>>,
        plan_node_id: i32,
        slot_ids: Vec<SlotId>,
        output_schema: ChunkSchemaRef,
        #[cfg(novarocks_dev_controls)] test_observation: Option<
            Arc<dyn novarocks_execution::runtime::exchange::TestEventObserver>,
        >,
        stream_host: ScanStreamHost,
    ) -> Self {
        Self::from_provider(
            descriptor,
            ReadProvider::Ready(provider),
            session,
            request,
            queues,
            plan_node_id,
            slot_ids,
            output_schema,
            #[cfg(novarocks_dev_controls)]
            test_observation,
            stream_host,
        )
    }

    fn from_provider(
        descriptor: ConnectorReadDescriptor,
        provider: ReadProvider<dyn ConnectorPageSourceProvider>,
        session: ConnectorSession,
        request: ConnectorRequestContext,
        queues: Arc<SplitQueues<ReceivedReadSplit>>,
        plan_node_id: i32,
        slot_ids: Vec<SlotId>,
        output_schema: ChunkSchemaRef,
        #[cfg(novarocks_dev_controls)] test_observation: Option<
            Arc<dyn novarocks_execution::runtime::exchange::TestEventObserver>,
        >,
        stream_host: ScanStreamHost,
    ) -> Self {
        let scan_stop = StopSource::new();
        let request = request.with_additional_stop(scan_stop.view());
        Self {
            shared: Arc::new(ConnectorScanShared {
                reader_measurement: None,
                #[cfg(novarocks_dev_controls)]
                reader_close_hold: None,
                descriptor,
                provider,
                session,
                #[cfg(novarocks_dev_controls)]
                test_observation,
                request,
                scan_stop,
                plan_node_id,
                slot_ids,
                output_schema,
                output_materialization: None,
                stream_host,
            }),
            queues,
            group: None,
        }
    }

    pub fn new_deferred(
        descriptor: ConnectorReadDescriptor,
        page_source_provider_factory: PageSourceProviderFactory,
        session: ConnectorSession,
        request: ConnectorRequestContext,
        queues: Arc<SplitQueues<ReceivedReadSplit>>,
        plan_node_id: i32,
        slot_ids: Vec<SlotId>,
        output_schema: ChunkSchemaRef,
        #[cfg(novarocks_dev_controls)] test_observation: Option<
            Arc<dyn novarocks_execution::runtime::exchange::TestEventObserver>,
        >,
        stream_host: ScanStreamHost,
    ) -> Self {
        Self::from_provider(
            descriptor,
            ReadProvider::Deferred(page_source_provider_factory),
            session,
            request,
            queues,
            plan_node_id,
            slot_ids,
            output_schema,
            #[cfg(novarocks_dev_controls)]
            test_observation,
            stream_host,
        )
    }

    /// Install this ordinary scan with the Task's shared admission limit.
    /// Dedicated scans retain their independent, single-driver stream.
    pub fn with_scan_group(mut self, width: usize, capacity: Arc<TaskScanCapacity>) -> Self {
        self.group = Some((width, capacity));
        self
    }

    /// Build the node's output columns from what the connector read.
    ///
    /// The transform consumes the connector read schema and supplies the
    /// frozen output schema.
    pub fn with_output_materialization(
        mut self,
        transform: Arc<dyn ConnectorBatchTransform>,
    ) -> Self {
        let shared = Arc::get_mut(&mut self.shared)
            .expect("connector scan source is not shared before it is bound");
        shared.output_materialization = Some(OutputMaterialization { transform });
        self
    }

    pub fn with_reader_measurement(
        mut self,
        measurement: Option<
            Arc<novarocks_execution::runtime::task_measurements::OperatorMeasurement>,
        >,
    ) -> Self {
        Arc::get_mut(&mut self.shared)
            .expect("unshared scan source configuration")
            .reader_measurement = measurement;
        self
    }

    #[cfg(novarocks_dev_controls)]
    pub fn with_reader_close_hold(mut self, hold: Option<ReaderCloseHold>) -> Self {
        Arc::get_mut(&mut self.shared)
            .expect("unshared scan source configuration")
            .reader_close_hold = hold;
        self
    }
}

impl ScanSource for ConnectorScanSource {
    fn bind(&self) -> ExecutionResult<Arc<dyn ScanOp>> {
        if self.shared.output_materialization.is_none()
            && self.shared.slot_ids.as_slice() != self.shared.output_schema.slot_ids()
        {
            return Err(ConnectorScanBindingFailure::OutputSlots.into());
        }
        self.shared
            .check_liveness(ConnectorOperation::PrepareReader)?;
        let queue = self
            .queues
            .queue(self.shared.plan_node_id)
            .ok_or(ConnectorScanBindingFailure::MissingExecutionSource)?;
        let shared = Arc::new(ConnectorScanShared {
            provider: ReadProvider::Ready(self.shared.provider.resolve()?),
            ..self.shared.as_ref().clone()
        });
        let (width, capacity) = self
            .group
            .clone()
            .unwrap_or_else(|| (1, TaskScanCapacity::new(1)));
        let flow = StreamPreparationFlow::new(
            shared.stream_host.preparation(),
            Arc::clone(shared.stream_host.timer()),
            width,
        );
        let stream = stream::ConnectorScanStreamSource::new(
            shared,
            queue,
            Arc::clone(&flow),
            width,
            capacity,
        );
        Ok(Arc::new(ConnectorScanOp { flow, stream }))
    }

    fn profile_name(&self) -> Option<String> {
        Some("ConnectorScan".to_string())
    }
}

/// One bound connector scan.
pub struct ConnectorScanOp {
    flow: Arc<StreamPreparationFlow>,
    stream: Arc<stream::ConnectorScanStreamSource>,
}

impl ScanOp for ConnectorScanOp {
    fn scan_width(&self) -> usize {
        self.stream.width()
    }

    fn stream_source(&self) -> Arc<dyn ScanStreamSource> {
        Arc::clone(&self.stream) as Arc<dyn ScanStreamSource>
    }

    fn finish_demand(&self) {
        self.stream.stop(true);
    }

    fn on_output_backpressure(&self, paused: bool) {
        self.on_driver_backpressure(0, paused);
    }

    fn on_driver_backpressure(&self, slot: usize, paused: bool) {
        self.flow.on_backpressure(slot, paused);
        #[cfg(novarocks_dev_controls)]
        self.stream.observe_pressure(slot, paused);
    }

    fn on_nonempty_chunk_consumed(&self) {
        self.flow.on_nonempty_chunk_consumed();
    }

    /// Stops all new claims and wakes the drivers to close their streams.
    fn terminate(&self) -> ExecutionResult<()> {
        self.stream.stop(false);
        Ok(())
    }

    fn profile_name(&self) -> Option<String> {
        Some("ConnectorScan".to_string())
    }
}

#[derive(Debug)]
enum ConnectorScanBindingFailure {
    OutputSlots,
    ReclaimedStream,
    MissingExecutionSource,
}
impl std::fmt::Display for ConnectorScanBindingFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::OutputSlots => "connector scan read slots do not match the frozen output slots",
            Self::ReclaimedStream => "connector scan driver index is unavailable",
            Self::MissingExecutionSource => {
                "connector scan requires its exact Task execution source"
            }
        })
    }
}
impl std::error::Error for ConnectorScanBindingFailure {}
impl novarocks_execution_types::failure::FailureProjection for ConnectorScanBindingFailure {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use crate::failure_reason::WorkerFailureReason as R;
        use novarocks_execution_types::failure::{FailureClass, FailureFact};
        let reason = match self {
            Self::OutputSlots => R::ScanOutputSlots,
            Self::ReclaimedStream => R::ScanStreamReclaimed,
            Self::MissingExecutionSource => R::ScanMissingExecutionSource,
        };
        FailureFact::new(FailureClass::Invariant, reason.reason())
    }
}
impl From<ConnectorScanBindingFailure> for ExecutionFailure {
    fn from(cause: ConnectorScanBindingFailure) -> Self {
        Self::from_domain(cause)
    }
}

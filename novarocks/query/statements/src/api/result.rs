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

//! Query-application-owned result delivery contracts.
//!
//! A row result begins with one schema delivery, continues with zero or more
//! exactly sequenced Backend-encoded segment deliveries, and ends only with an explicitly
//! acknowledged success EOF. Every delivery is move-only and reports whether
//! the protocol consumer completed, failed, or dropped it. Each segment keeps
//! its original full-window alias through actual consumption and backing exit.

use std::sync::Arc;

use arrow::{
    array::ArrayRef,
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use novarocks_execution_types::ResultPacketSequence;
use novarocks_execution_types::{QueryExecutionId, QueryId};
use novarocks_result_types::{
    ClientRowProfile, ClientRowStreamCursor, RootOutputKind, ValidatedClientBody,
};
use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};
use tokio::sync::{mpsc, oneshot, watch};

use super::root_delivery::{RetainedRootReply, RootReplyView};
use super::{QueryExecutionError, QueryExecutionErrorKind};

/// One client-visible name and its complete execution value binding.
/// Clones retain the immutable semantic tree, exact layout and creation lifetime.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResultField {
    name: Arc<str>,
    ty: FunctionValueType,
}

impl ResultField {
    pub fn new(name: impl Into<Arc<str>>, ty: FunctionValueType) -> Self {
        Self {
            name: name.into(),
            ty,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn value_type(&self) -> &FunctionValueType {
        &self.ty
    }
    pub fn data_type(&self) -> &DataType {
        self.ty.data_type()
    }
    pub fn nullable(&self) -> bool {
        self.ty.nullable()
    }
    /// A root convenience only; recursive consumers use `value_type()`.
    pub fn logical_type(&self) -> ValueLogicalType {
        self.ty.logical_type()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResultSchema {
    fields: Arc<[ResultField]>,
    client_render: Option<Arc<novarocks_result_types::ClientRenderSchema>>,
}

/// Fully materialized immediate query output owned by the query application.
///
/// Unlike distributed [`QueryResultStream`] delivery, an immediate result has
/// already been produced by a synchronous application command. It retains
/// only Arrow batches and application-visible column metadata: execution
/// chunks and their slot mappings are an execution implementation detail and
/// must not escape into a client-session contract.
#[derive(Clone, Debug)]
pub struct QueryResult {
    pub columns: Vec<ResultField>,
    pub batches: Vec<RecordBatch>,
}

impl QueryResult {
    pub fn row_count(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }

    pub fn into_batches(self) -> Vec<RecordBatch> {
        self.batches
    }

    /// Empty schema, empty batches. Used as the no-op output when an IVM
    /// branch (insert or delete) has zero input files or rows.
    pub fn empty() -> Self {
        Self {
            columns: Vec::new(),
            batches: Vec::new(),
        }
    }
}

/// Projects existing Arrow arrays and application-visible declarations.
pub fn build_arrow_query_result(
    columns: Vec<ResultField>,
    arrays: Vec<ArrayRef>,
) -> Result<QueryResult, String> {
    build_arrow_query_result_unbounded(columns, arrays)
}

pub(super) fn build_arrow_query_result_unbounded(
    columns: Vec<ResultField>,
    arrays: Vec<ArrayRef>,
) -> Result<QueryResult, String> {
    let schema = immediate_result_arrow_schema(&columns);
    build_arrow_query_result_with_schema(columns, arrays, schema)
}

pub(super) fn immediate_result_arrow_schema(
    columns: &[ResultField],
) -> arrow::datatypes::SchemaRef {
    Arc::new(Schema::new(
        columns
            .iter()
            .map(|column| Field::new(column.name(), column.data_type().clone(), column.nullable()))
            .collect::<Vec<_>>(),
    ))
}

pub(super) fn build_arrow_query_result_with_schema(
    columns: Vec<ResultField>,
    arrays: Vec<ArrayRef>,
    schema: arrow::datatypes::SchemaRef,
) -> Result<QueryResult, String> {
    if columns.len() != arrays.len() {
        return Err("immediate result column and array counts must match".to_owned());
    }
    let batch = RecordBatch::try_new(schema, arrays)
        .map_err(|error| format!("build immediate result batch failed: {error}"))?;
    Ok(QueryResult {
        columns,
        batches: vec![batch],
    })
}

/// Builds a plain string result for callers already holding the source values.
/// Governed producers use LocalResultProducer to authorize their storage.
pub fn build_string_query_result(name: &str, rows: Vec<String>) -> Result<QueryResult, String> {
    build_arrow_query_result(
        vec![ResultField::new(
            name,
            FunctionValueType::new(DataType::Utf8, false),
        )],
        vec![Arc::new(arrow::array::StringArray::from(rows))],
    )
}

impl ResultSchema {
    pub fn new(fields: impl Into<Arc<[ResultField]>>) -> Self {
        Self {
            fields: fields.into(),
            client_render: None,
        }
    }

    /// Preserve the completed root's original presentation declaration.
    pub(crate) fn with_client_render(
        mut self,
        schema: novarocks_result_types::ClientRenderSchema,
    ) -> Self {
        self.client_render = Some(Arc::new(schema));
        self
    }

    pub fn client_render(&self) -> Option<&novarocks_result_types::ClientRenderSchema> {
        self.client_render.as_deref()
    }

    pub fn fields(&self) -> &[ResultField] {
        &self.fields
    }

    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }
}

pub enum ExecutionOutput {
    Rows(QueryResultStream),
    /// The product owner finalized its effect without a row stream. Commit and
    /// publication evidence remains inside that product-specific lifecycle.
    Completion,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ResultDeliveryDisposition {
    Completed,
    Failed(Box<QueryExecutionError>),
    Dropped,
}

pub(crate) type ResultDeliveryReceipt = oneshot::Receiver<ResultDeliveryDisposition>;

pub(crate) struct DeliverySignal {
    sender: Option<oneshot::Sender<ResultDeliveryDisposition>>,
}

impl DeliverySignal {
    pub(crate) fn channel() -> (Self, ResultDeliveryReceipt) {
        let (sender, receiver) = oneshot::channel();
        (
            Self {
                sender: Some(sender),
            },
            receiver,
        )
    }

    pub(crate) fn finish(&mut self, disposition: ResultDeliveryDisposition) {
        if let Some(sender) = self.sender.take() {
            let _ = sender.send(disposition);
        }
    }
}

impl Drop for DeliverySignal {
    fn drop(&mut self) {
        self.finish(ResultDeliveryDisposition::Dropped);
    }
}

/// Move-only schema delivery that starts a row result.
/// How the rows of one result stream reach its consumer. It is fixed when the
/// stream is created, before the schema is published, so a protocol writer
/// chooses its framing before it writes any metadata.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResultRowCarrier {
    /// Rows arrive as Backend-encoded root items of this output kind, in
    /// order; ClientRows items carry this frozen row profile.
    Relayed {
        kind: RootOutputKind,
        client_rows: Option<ClientRowProfile>,
    },
}

impl ResultRowCarrier {
    /// A relayed carrier whose row profile matches its output kind.
    pub fn relayed(
        kind: RootOutputKind,
        client_rows: Option<ClientRowProfile>,
    ) -> Result<Self, QueryExecutionError> {
        if client_rows.is_some() != (kind == RootOutputKind::ClientRows) {
            return Err(invalid_result_delivery(
                "a relayed result carrier's row profile must match its output kind",
            ));
        }
        Ok(Self::Relayed { kind, client_rows })
    }
}

pub struct SchemaDelivery {
    query_id: QueryId,
    schema: ResultSchema,
    carrier: ResultRowCarrier,
    signal: DeliverySignal,
}

impl SchemaDelivery {
    pub(crate) fn new(
        query_id: QueryId,
        schema: ResultSchema,
        carrier: ResultRowCarrier,
    ) -> (Self, ResultDeliveryReceipt) {
        let (signal, receipt) = DeliverySignal::channel();
        (
            Self {
                query_id,
                schema,
                carrier,
                signal,
            },
            receipt,
        )
    }

    pub const fn query_id(&self) -> QueryId {
        self.query_id
    }

    pub const fn schema(&self) -> &ResultSchema {
        &self.schema
    }

    /// How this stream's rows will arrive.
    pub const fn row_carrier(&self) -> ResultRowCarrier {
        self.carrier
    }

    pub fn complete(mut self) {
        self.signal.finish(ResultDeliveryDisposition::Completed);
    }

    pub fn fail(mut self, error: QueryExecutionError) {
        self.signal
            .finish(ResultDeliveryDisposition::Failed(Box::new(error)));
    }
}

/// Successful EOF for one exact execution. Only the logical execution actor
/// may construct this after it has irreversibly committed logical success.
/// The consumer disposition settles visible transport only; it cannot revoke
/// or replace that logical conclusion.
pub struct EndDelivery {
    execution_id: QueryExecutionId,
    sequence: ResultPacketSequence,
    root_output_rows: Option<u64>,
    // A handed-off End can outlive both its receipt job and its executor.
    // Keep the failure channel open until the client consumes or drops
    // this End. An explicit failure still interrupts the stream.
    _failure_owner: Option<watch::Sender<Option<QueryExecutionError>>>,
    signal: DeliverySignal,
}

impl EndDelivery {
    pub(crate) fn success_eof(
        execution_id: QueryExecutionId,
        sequence: ResultPacketSequence,
    ) -> (Self, ResultDeliveryReceipt) {
        let (signal, receipt) = DeliverySignal::channel();
        (
            Self {
                execution_id,
                sequence,
                root_output_rows: None,
                _failure_owner: None,
                signal,
            },
            receipt,
        )
    }

    pub(crate) fn success_eof_with_root_rows(
        execution_id: QueryExecutionId,
        sequence: ResultPacketSequence,
        root_output_rows: u64,
        failure_owner: watch::Sender<Option<QueryExecutionError>>,
    ) -> (Self, ResultDeliveryReceipt) {
        let (mut delivery, receipt) = Self::success_eof(execution_id, sequence);
        delivery.root_output_rows = Some(root_output_rows);
        delivery._failure_owner = Some(failure_owner);
        (delivery, receipt)
    }

    /// Checked row count of the original root plan, carried by its locally
    /// consumed V1 End.
    pub const fn root_output_rows(&self) -> Option<u64> {
        self.root_output_rows
    }

    pub const fn execution_id(&self) -> QueryExecutionId {
        self.execution_id
    }

    pub const fn sequence(&self) -> ResultPacketSequence {
        self.sequence
    }

    /// Records successful transport of the actor-authorized EOF.
    pub fn complete(mut self) {
        self.signal.finish(ResultDeliveryDisposition::Completed);
    }

    /// Records failed transport of the actor-authorized EOF. The protocol or
    /// application owner decides its externally visible outcome separately.
    pub fn fail(mut self, error: QueryExecutionError) {
        self.signal
            .finish(ResultDeliveryDisposition::Failed(Box::new(error)));
    }
}

/// Move-only ownership of one validated Backend-encoded root data item and
/// the window alias covering its backing. Completing it is the in-order
/// delivery receipt that lets the relay acknowledge the item. A shared window
/// owner may retain the backing through that receipt handoff for a closing cut;
/// capacity remains held until its last actual owner exits.
pub struct RootSegmentDelivery {
    execution_id: QueryExecutionId,
    sequence: ResultPacketSequence,
    reply: Option<Arc<RetainedRootReply>>,
    client_rows: Option<(ClientRowProfile, ClientRowStreamCursor)>,
    rows: u64,
    resident_window: Option<super::RootRelayResidentWindow>,
    signal: DeliverySignal,
}

impl RootSegmentDelivery {
    pub(crate) fn into_internal_parts(
        mut self,
    ) -> (
        Arc<RetainedRootReply>,
        DeliverySignal,
        Option<super::RootRelayResidentWindow>,
    ) {
        let reply = self
            .reply
            .take()
            .expect("an internal segment owns its original reply");
        let signal = DeliverySignal {
            sender: self.signal.sender.take(),
        };
        (reply, signal, self.resident_window.take())
    }

    /// `reply` must hold Data. ClientRows carries its frozen profile and the
    /// row cursor before this body, against which the body already validated.
    pub(crate) fn try_new(
        execution_id: QueryExecutionId,
        sequence: ResultPacketSequence,
        reply: impl Into<Arc<RetainedRootReply>>,
        client_rows: Option<(ClientRowProfile, ClientRowStreamCursor)>,
        rows: u64,
    ) -> Result<(Self, ResultDeliveryReceipt), QueryExecutionError> {
        let reply = reply.into();
        let body = match reply.outcome() {
            RootReplyView::Data { body, .. } => body,
            _ => {
                return Err(result_protocol_error(
                    "a root segment delivery requires a data item",
                ));
            }
        };
        if client_rows.is_some() != (reply.kind() == RootOutputKind::ClientRows) {
            return Err(result_protocol_error(
                "a root segment's row profile must match its output kind",
            ));
        }
        if let Some((profile, before)) = client_rows {
            let validated = before
                .validate_body(profile, body)
                .map_err(client_body_error)?;
            if validated.after().completed_rows() - before.completed_rows() != rows {
                return Err(result_protocol_error(
                    "a root segment's row count differs from its body",
                ));
            }
        }
        let (signal, receipt) = DeliverySignal::channel();
        Ok((
            Self {
                execution_id,
                sequence,
                reply: Some(reply),
                client_rows,
                rows,
                resident_window: None,
                signal,
            },
            receipt,
        ))
    }

    pub(crate) fn with_resident_window(mut self, window: super::RootRelayResidentWindow) -> Self {
        self.resident_window = Some(window);
        self
    }
    /// Retains the bounded window through between-delivery protocol phases.
    /// This shares ownership and exposes no independently clonable bytes.
    pub fn resident_window(&self) -> Option<super::RootRelayResidentWindow> {
        self.resident_window.clone()
    }

    pub const fn execution_id(&self) -> QueryExecutionId {
        self.execution_id
    }
    pub const fn sequence(&self) -> ResultPacketSequence {
        self.sequence
    }
    /// Completed client rows follow validated payload boundaries.
    /// Internal domains validate their own counts and report zero here.
    pub const fn rows(&self) -> u64 {
        self.rows
    }
    pub fn kind(&self) -> RootOutputKind {
        self.reply().kind()
    }
    fn reply(&self) -> &RetainedRootReply {
        self.reply
            .as_ref()
            .expect("root segment delivery owns its reply before completion")
    }
    /// The item's exact body bytes.
    pub fn body(&self) -> &[u8] {
        match self.reply().outcome() {
            RootReplyView::Data { body, .. } => body,
            _ => unreachable!("a root segment delivery holds a data item"),
        }
    }
    /// ClientRows payload spans, from the row cursor before this body.
    pub fn client_rows(&self) -> Option<ValidatedClientBody<'_>> {
        let (profile, before) = self.client_rows?;
        Some(
            before
                .validate_body(profile, self.body())
                .expect("a root segment validated at construction"),
        )
    }
    /// Complete protocol consumption. The relay then retires its shared owner
    /// before acknowledging this receipt to the Backend.
    pub fn complete(mut self) {
        drop(self.reply.take());
        self.signal.finish(ResultDeliveryDisposition::Completed);
    }
    pub fn fail(mut self, error: QueryExecutionError) {
        drop(self.reply.take());
        self.signal
            .finish(ResultDeliveryDisposition::Failed(Box::new(error)));
    }
}

impl Drop for RootSegmentDelivery {
    fn drop(&mut self) {
        drop(self.reply.take());
        self.signal.finish(ResultDeliveryDisposition::Dropped);
    }
}

pub enum ResultDelivery {
    /// A Backend-encoded root item, relayed without Arrow decode.
    Segment(RootSegmentDelivery),
    End(EndDelivery),
}

impl ResultDelivery {
    pub const fn execution_id(&self) -> QueryExecutionId {
        match self {
            Self::Segment(delivery) => delivery.execution_id(),
            Self::End(delivery) => delivery.execution_id(),
        }
    }
}

type StreamMessage = ResultDelivery;

enum StreamEvent {
    Failure(QueryExecutionError),
    Message(Option<StreamMessage>),
}

/// Cloneable observation of a logical failure that must interrupt any current
/// schema or batch protocol write. The protocol adapter retains one view while
/// it owns a delivery, instead of waiting for the next stream item.
#[derive(Clone, Debug)]
pub struct ResultFailureView {
    receiver: watch::Receiver<Option<QueryExecutionError>>,
}

impl ResultFailureView {
    pub fn current(&self) -> Option<QueryExecutionError> {
        self.receiver.borrow().clone()
    }

    pub async fn wait(&mut self) -> QueryExecutionError {
        loop {
            if let Some(error) = self.current() {
                return error;
            }
            if self.receiver.changed().await.is_err() {
                return ResultOwnerObservation::FailureOwnerClosed.into_error();
            }
        }
    }
}

/// Pure bounded transport for one actor-owned result stream.
///
/// Query identity, attempt eligibility, packet sequencing, schema state, and
/// visibility remain exclusively in the logical execution actor. This value
/// only reserves queue capacity and synchronously transfers an already
/// authorized delivery into that slot.
pub(crate) struct QueryResultTransport<T = ResultDelivery> {
    sender: mpsc::Sender<T>,
}

impl<T> Clone for QueryResultTransport<T> {
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
        }
    }
}

impl<T> std::fmt::Debug for QueryResultTransport<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("QueryResultTransport")
            .field("capacity", &self.sender.capacity())
            .field("closed", &self.sender.is_closed())
            .finish()
    }
}

pub(crate) struct ResultQueuePermit<T = ResultDelivery> {
    permit: mpsc::OwnedPermit<T>,
}

impl<T> QueryResultTransport<T> {
    pub(crate) fn channel(capacity: std::num::NonZeroUsize) -> (Self, mpsc::Receiver<T>) {
        let (sender, receiver) = mpsc::channel(capacity.get());
        (Self { sender }, receiver)
    }

    pub(crate) async fn reserve_owned(&self) -> Result<ResultQueuePermit<T>, QueryExecutionError> {
        self.sender
            .clone()
            .reserve_owned()
            .await
            .map(|permit| ResultQueuePermit { permit })
            .map_err(|_| ResultOwnerObservation::ConsumerClosed.into_error())
    }

    pub(crate) fn enqueue(&self, permit: ResultQueuePermit<T>, delivery: T) {
        permit.permit.send(delivery);
    }

    pub(crate) async fn closed(&self) {
        self.sender.closed().await;
    }
}

pub struct QueryResultStream {
    query_id: QueryId,
    schema: Option<SchemaDelivery>,
    receiver: mpsc::Receiver<StreamMessage>,
    failure: Option<ResultFailureView>,
    terminal_seen: bool,
}

type QueryResultChannel = (
    QueryResultTransport,
    ResultDeliveryReceipt,
    watch::Sender<Option<QueryExecutionError>>,
    QueryResultStream,
);

impl QueryResultStream {
    pub(crate) fn try_channel(
        query_id: QueryId,
        schema: ResultSchema,
        carrier: ResultRowCarrier,
        delivery_capacity: usize,
    ) -> Result<QueryResultChannel, QueryExecutionError> {
        if delivery_capacity == 0 {
            return Err(invalid_result_delivery(
                "result delivery capacity must be nonzero",
            ));
        }
        let (schema_delivery, schema_receipt) =
            SchemaDelivery::new(query_id, schema.clone(), carrier);
        let (sender, receiver) = mpsc::channel(delivery_capacity);
        let (failure_sender, failure) = watch::channel(None);
        Ok((
            QueryResultTransport { sender },
            schema_receipt,
            failure_sender,
            Self {
                query_id,
                schema: Some(schema_delivery),
                receiver,
                failure: Some(ResultFailureView { receiver: failure }),
                terminal_seen: false,
            },
        ))
    }

    pub const fn query_id(&self) -> QueryId {
        self.query_id
    }

    pub fn begin_schema(&mut self) -> Option<SchemaDelivery> {
        self.schema.take()
    }

    pub fn failure_view(&self) -> Option<ResultFailureView> {
        self.failure.clone()
    }

    pub async fn next(&mut self) -> Result<Option<ResultDelivery>, QueryExecutionError> {
        if self.schema.is_some() {
            return Err(result_protocol_error(
                "result schema must begin before reading result batches",
            ));
        }
        if self.terminal_seen {
            return Ok(None);
        }
        let event = if let Some(failure) = self.failure.as_mut() {
            tokio::select! {
                biased;
                failure = failure.wait() => StreamEvent::Failure(failure),
                message = self.receiver.recv() => StreamEvent::Message(message),
            }
        } else {
            StreamEvent::Message(self.receiver.recv().await)
        };
        let message = match event {
            StreamEvent::Failure(error) => {
                self.failure.take();
                self.receiver.close();
                while let Ok(delivery) = self.receiver.try_recv() {
                    drop(delivery);
                }
                self.terminal_seen = true;
                return Err(error);
            }
            StreamEvent::Message(message) => message,
        };
        match message {
            Some(delivery @ ResultDelivery::Segment(_)) => Ok(Some(delivery)),
            Some(delivery @ ResultDelivery::End(_)) => {
                self.terminal_seen = true;
                Ok(Some(delivery))
            }
            None => {
                self.terminal_seen = true;
                Err(ResultOwnerObservation::QueueClosedBeforeEnd.into_error())
            }
        }
    }
}

fn invalid_result_delivery(message: impl Into<Arc<str>>) -> QueryExecutionError {
    QueryExecutionError::new(QueryExecutionErrorKind::InvalidRequest, message)
}

fn result_protocol_error(message: &'static str) -> QueryExecutionError {
    use crate::execution_error::{ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason};
    use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        QueryFailureReason::ResultProtocol.failure_fact(),
        SafeDetail::truncating(message),
        ExecutionFailureSite::Coordinator,
    ))
}

fn client_body_error(error: novarocks_result_types::ClientBodyError) -> QueryExecutionError {
    use crate::execution_error::{ExecutionFailureInput, ExecutionFailureSite};
    use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        error.failure_fact(),
        SafeDetail::truncating(error.safe_detail()),
        ExecutionFailureSite::Coordinator,
    ))
}

/// These local channel observations grant no Task, Backend or physical-exit proof.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ResultOwnerObservation {
    FailureOwnerClosed,
    ConsumerClosed,
    QueueClosedBeforeEnd,
}
impl novarocks_execution_types::failure::FailureProjection for ResultOwnerObservation {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::{FailureFact, FailureReason, domain};
        let code = match self {
            Self::FailureOwnerClosed => 161,
            Self::ConsumerClosed => 162,
            Self::QueueClosedBeforeEnd => 163,
        };
        FailureFact::stop_observation(FailureReason::new(
            domain::QUERY,
            std::num::NonZeroU16::new(code).unwrap(),
        ))
    }
}
impl ResultOwnerObservation {
    pub(crate) fn into_error(self) -> QueryExecutionError {
        use crate::execution_error::{ExecutionFailureInput, ExecutionFailureSite};
        use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
        let detail = match self {
            Self::FailureOwnerClosed => "logical result failure owner closed before success EOF",
            Self::ConsumerClosed => "result stream consumer closed",
            Self::QueueClosedBeforeEnd => "result queue closed before success EOF",
        };
        QueryExecutionError::from_execution(ExecutionFailureInput::new(
            self.failure_fact(),
            SafeDetail::truncating(detail),
            ExecutionFailureSite::Coordinator,
        ))
    }
}

#[cfg(test)]
mod tests;

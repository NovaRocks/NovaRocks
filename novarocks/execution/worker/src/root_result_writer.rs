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

//! Encodes Root rows on the producing driver and hands segments to the channel.
//! The writer holds one batch and one unpublished segment. The channel owns
//! everything readers can see.

use std::sync::Arc;

use crate::root_result_channel::{RootChannelError, RootResultChannel};
use novarocks_execution::exec::chunk::{Chunk, validate_root_chunk};
#[cfg(novarocks_dev_controls)]
use novarocks_execution::runtime::exchange::TestEventObserver;
#[cfg(novarocks_dev_controls)]
use novarocks_execution::runtime::memory_test_control::RootInputObservation;
use novarocks_execution::runtime::node_memory::NodeMemory;
use novarocks_execution::runtime::observable::Observable;
use novarocks_execution::runtime::task::io::buffer_pressure::TaskInputWait;
use novarocks_execution::runtime::task::io::{RootInputGate, RootResultWriter, RootWriterStep};
use novarocks_execution::runtime::task::{ExecutionFailure, ExecutionResult};
use novarocks_result_render::{
    BoundedClientRowEncoder, ClientRowEncoder, RenderTurn, RenderTurnStatus, ValidatedClientInput,
};
use novarocks_result_types::{
    DeleteVerificationCounts, FrozenRootOutput, InternalResultDomain, RootContractError,
    RootOutputContract, RootOutputKind, RootProfileV1,
};
use novarocks_rpc_codec::root_statistics_codec::StatisticsCodecTotals;
use novarocks_rpc_codec::root_write_commit_codec::WriteCommitTotals;

use crate::root_statistics_codec::{StatisticsArtifactEncoder, StatisticsCodecStatus};
use crate::root_write_commit_codec::WriteCommitEncoder;

pub(crate) enum InputEncoder {
    Client(Box<ClientRowEncoder>),
    Statistics(Box<StatisticsArtifactEncoder>),
    WriteCommit(Box<WriteCommitEncoder>),
    DeleteVerification([u8; DeleteVerificationCounts::RECEIPT_BYTES]),
}
impl InputEncoder {
    pub(crate) fn step(&mut self, output: &mut [u8]) -> ExecutionResult<RenderTurn> {
        match self {
            Self::Client(encoder) => encoder.step(output).map_err(ExecutionFailure::from_domain),
            Self::WriteCommit(encoder) => {
                encoder.step(output).map_err(ExecutionFailure::from_domain)
            }
            Self::DeleteVerification(record) => {
                let target = output.get_mut(..record.len()).ok_or_else(|| {
                    ExecutionFailure::from_domain(RootContractError::InvalidPayload)
                })?;
                target.copy_from_slice(record);
                Ok(RenderTurn {
                    emitted_bytes: record.len(),
                    examined_bytes: record.len(),
                    visited_cells: 4,
                    completed_rows: 1,
                    status: RenderTurnStatus::InputComplete,
                })
            }
            Self::Statistics(encoder) => encoder
                .step(output)
                .map(|turn| RenderTurn {
                    emitted_bytes: turn.emitted_bytes,
                    examined_bytes: turn.examined_bytes,
                    visited_cells: turn.work,
                    completed_rows: turn.completed_rows,
                    status: match turn.status {
                        StatisticsCodecStatus::Yielded => RenderTurnStatus::Yielded,
                        StatisticsCodecStatus::NeedsOutput => RenderTurnStatus::NeedsOutput,
                        StatisticsCodecStatus::InputComplete => RenderTurnStatus::InputComplete,
                    },
                })
                .map_err(ExecutionFailure::from_domain),
        }
    }
}

fn deletion_verification_receipt(
    chunk: &Chunk,
) -> Result<[u8; DeleteVerificationCounts::RECEIPT_BYTES], RootContractError> {
    use arrow::array::{Array, ArrayRef, FixedSizeBinaryArray, Int64Array};
    let invalid = RootContractError::InvalidPayload;
    let [requested, matched, insufficient, fingerprint] = chunk.columns() else {
        return Err(invalid);
    };
    if chunk.len() != 1 {
        return Err(invalid);
    }
    let count = |column: &ArrayRef| {
        column
            .as_any()
            .downcast_ref::<Int64Array>()
            .filter(|column| column.null_count() == 0)
            .map(|column| column.value(0))
            .ok_or(invalid)
    };
    let fingerprint = fingerprint
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .filter(|column| column.value_length() == 16 && column.null_count() == 0)
        .ok_or(invalid)?;
    DeleteVerificationCounts::try_from_wire(
        count(requested)?,
        count(matched)?,
        count(insufficient)?,
        fingerprint.value(0).try_into().map_err(|_| invalid)?,
    )
    .map(DeleteVerificationCounts::encode_receipt)
    .map_err(|_| invalid)
}

/// Facts that span the batches of one Root.
#[derive(Default)]
pub(crate) struct RootEncoding {
    /// Reused while batches share one typed schema owner. It keeps no rows.
    client_types: Option<ValidatedClientInput>,
    statistics: StatisticsCodecTotals,
    write_commit: WriteCommitTotals,
    deletion_receipts: u8,
}
impl RootEncoding {
    /// One cursor for one batch, chosen by the frozen Root contract.
    pub(crate) fn begin(
        &mut self,
        contract: &Arc<RootOutputContract>,
        input: &Chunk,
    ) -> ExecutionResult<InputEncoder> {
        match contract.output() {
            FrozenRootOutput::InternalFacts(InternalResultDomain::StatisticsArtifactV1) => {
                StatisticsArtifactEncoder::try_new(input.record_batch().clone(), self.statistics)
                    .map(|encoder| InputEncoder::Statistics(Box::new(encoder)))
                    .map_err(ExecutionFailure::from_domain)
            }
            FrozenRootOutput::InternalFacts(InternalResultDomain::PreparedWriteCommitV1) => {
                WriteCommitEncoder::try_new(input.record_batch().clone(), self.write_commit)
                    .map(|encoder| InputEncoder::WriteCommit(Box::new(encoder)))
                    .map_err(ExecutionFailure::from_domain)
            }
            FrozenRootOutput::InternalFacts(InternalResultDomain::DeleteVerificationV1) => {
                if self.deletion_receipts != 0 {
                    return Err(ExecutionFailure::from_domain(
                        RootContractError::InvalidPayload,
                    ));
                }
                let receipt =
                    deletion_verification_receipt(input).map_err(ExecutionFailure::from_domain)?;
                self.deletion_receipts = 1;
                Ok(InputEncoder::DeleteVerification(receipt))
            }
            FrozenRootOutput::ClientRows(_) => {
                let types = self.client_types(contract, input)?;
                ClientRowEncoder::try_new_typed_root(types, input.record_batch().clone())
                    .map(|encoder| InputEncoder::Client(Box::new(encoder)))
                    .map_err(ExecutionFailure::from_domain)
            }
            FrozenRootOutput::CountOnly => Err(RootWriterFailure::NoInputCursor.into()),
        }
    }

    fn client_types(
        &mut self,
        contract: &Arc<RootOutputContract>,
        input: &Chunk,
    ) -> ExecutionResult<ValidatedClientInput> {
        let types: Arc<dyn novarocks_scalar_types::ClientInputTypeBindings> =
            input.chunk_schema_ref();
        if let Some(proof) = &self.client_types
            && proof.is_for(contract, &types)
        {
            return Ok(proof.clone());
        }
        let shared = self
            .client_types
            .as_ref()
            .and_then(|proof| proof.rebind_shared(types.clone()));
        let proof = match shared {
            Some(proof) => proof,
            None => {
                let types = novarocks_scalar_types::ValidatedClientInputTypes::try_new(
                    Arc::clone(contract),
                    types,
                )
                .map_err(ExecutionFailure::from_domain)?;
                match &self.client_types {
                    // Another type owner under the same frozen contract.
                    Some(proof) => proof.admit_types(types),
                    None => ValidatedClientInput::try_new(types),
                }
                .map_err(ExecutionFailure::from_domain)?
            }
        };
        self.client_types = Some(proof.clone());
        Ok(proof)
    }

    pub(crate) fn complete(&mut self, encoder: &InputEncoder) {
        match encoder {
            InputEncoder::Statistics(encoder) => self.statistics = encoder.totals(),
            InputEncoder::WriteCommit(encoder) => self.write_commit = encoder.totals(),
            InputEncoder::Client(_) | InputEncoder::DeleteVerification(_) => {}
        }
    }

    /// Facts a successful End must already hold. A write Root without its
    /// summary fails instead of publishing End.
    pub(crate) fn check_complete(&self, kind: RootOutputKind) -> ExecutionResult<()> {
        match kind {
            RootOutputKind::InternalFacts(InternalResultDomain::PreparedWriteCommitV1) => {
                self.write_commit
                    .finish()
                    .map_err(ExecutionFailure::from_domain)?;
            }
            RootOutputKind::InternalFacts(InternalResultDomain::DeleteVerificationV1)
                if self.deletion_receipts != 1 =>
            {
                return Err(ExecutionFailure::from_domain(
                    RootContractError::InvalidPayload,
                ));
            }
            _ => {}
        }
        Ok(())
    }
}

#[derive(Debug)]
enum RootWriterFailure {
    NoInputCursor,
    InputNotAccepting,
}
impl std::fmt::Display for RootWriterFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NoInputCursor => "root purpose has no input cursor",
            Self::InputNotAccepting => "root writer already holds a batch or has finished",
        })
    }
}
impl std::error::Error for RootWriterFailure {}
impl novarocks_execution_types::failure::FailureProjection for RootWriterFailure {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        let code = match self {
            Self::NoInputCursor => 505,
            Self::InputNotAccepting => 514,
        };
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}
impl From<RootWriterFailure> for ExecutionFailure {
    fn from(cause: RootWriterFailure) -> Self {
        Self::from_domain(cause)
    }
}

/// The unpublished segment. `bytes` can be longer than `used`, so one window
/// is zeroed once even when several encoding steps share it.
#[derive(Default)]
struct Segment {
    bytes: Vec<u8>,
    used: usize,
}
impl Segment {
    /// The next step's output space, bounded by one emission quantum and the
    /// segment size.
    fn window(&mut self) -> ExecutionResult<&mut [u8]> {
        let end =
            (self.used + RootProfileV1::EMIT_BYTES_PER_TURN).min(RootProfileV1::SEGMENT_BYTES);
        if self.bytes.len() < end {
            self.bytes
                .try_reserve(end - self.bytes.len())
                .map_err(|source| {
                    RootChannelError::segment_backing(end, source).into_execution()
                })?;
            self.bytes.resize(end, 0);
        }
        Ok(&mut self.bytes[self.used..end])
    }

    /// The window reached the segment size, so no step can offer more space.
    fn at_bound(&self) -> bool {
        self.used + RootProfileV1::EMIT_BYTES_PER_TURN >= RootProfileV1::SEGMENT_BYTES
    }
}

/// Encodes one Root's batches into segments. See `RootResultWriter`.
pub struct RootSegmentWriter {
    channel: Arc<RootResultChannel>,
    node: Arc<NodeMemory>,
    encoding: RootEncoding,
    input: Option<InputEncoder>,
    segment: Segment,
    /// The held batch has not published a segment yet. Its first one was
    /// admitted by `gate` together with the batch.
    first: bool,
    rows: u64,
    pool_wait: Option<TaskInputWait>,
    finishing: bool,
    /// The driver ran, so its end is a Task result terminal.
    started: bool,
    terminated: bool,
    #[cfg(novarocks_dev_controls)]
    completion_observer: Option<Arc<dyn TestEventObserver>>,
    #[cfg(novarocks_dev_controls)]
    input_observation: Option<Arc<dyn RootInputObservation>>,
}

impl RootSegmentWriter {
    pub fn new(channel: Arc<RootResultChannel>, node: Arc<NodeMemory>) -> Self {
        Self {
            channel,
            node,
            encoding: RootEncoding::default(),
            input: None,
            segment: Segment::default(),
            first: true,
            rows: 0,
            pool_wait: None,
            finishing: false,
            started: false,
            terminated: false,
            #[cfg(novarocks_dev_controls)]
            completion_observer: None,
            #[cfg(novarocks_dev_controls)]
            input_observation: None,
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub fn observe_completion(&mut self, observer: Arc<dyn TestEventObserver>) {
        self.completion_observer = Some(observer);
    }

    /// Register once per restricted interval. The caller already sampled the
    /// signal's generation, so a racing recovery cannot be missed.
    fn pool_restricted(&mut self) -> bool {
        let Some(task) = self.channel.memory_context() else {
            return false;
        };
        if !task.is_task_restricted() {
            self.pool_wait = None;
        } else if self.pool_wait.is_none() {
            let writable = self.channel.writable_observable();
            self.pool_wait =
                TaskInputWait::register(&self.node, task, move || writable.notify_observers());
        }
        let restricted = self.pool_wait.is_some();
        self.channel.observe_pool_wait(restricted);
        restricted
    }

    fn count_rows(&mut self, rows: u64) -> ExecutionResult<()> {
        self.rows = self
            .rows
            .checked_add(rows)
            .ok_or_else(|| RootChannelError::row_count(self.rows, rows).into_execution())?;
        Ok(())
    }

    /// Hand over the segment, together with End when nothing follows.
    fn publish(&mut self, end: bool) -> ExecutionResult<()> {
        if end {
            self.encoding
                .check_complete(self.channel.spec().contract.kind())?;
        }
        self.segment.bytes.truncate(self.segment.used);
        self.segment.used = 0;
        if self.segment.bytes.is_empty() && !end {
            return Ok(());
        }
        let terminal = end.then_some(self.rows);
        #[cfg(novarocks_dev_controls)]
        let result = match self.input_observation.take() {
            Some(observer) => self.channel.publish_observed(
                &mut self.segment.bytes,
                terminal,
                self.input.is_some(),
                observer.as_ref(),
            ),
            None => self.channel.publish(&mut self.segment.bytes, terminal),
        };
        #[cfg(not(novarocks_dev_controls))]
        let result = self.channel.publish(&mut self.segment.bytes, terminal);
        result.map_err(RootChannelError::into_execution)?;
        self.first = false;
        if end {
            self.observe_end();
        }
        Ok(())
    }

    fn observe_end(&mut self) {
        self.pool_wait = None;
        self.terminated = true;
        crate::execution_metrics::record_task_result_terminal("finished");
        #[cfg(novarocks_dev_controls)]
        self.record_completion();
    }

    /// Accounting at the point where every row is published. The driver holds
    /// no batch, so what remains charged belongs to the retained segments.
    #[cfg(novarocks_dev_controls)]
    fn record_completion(&self) {
        let (Some(observer), Some(memory)) =
            (&self.completion_observer, self.channel.memory_context())
        else {
            return;
        };
        if !observer.is_active() {
            return;
        }
        // This turn's own allocations may still be pending on this thread.
        novarocks_memory::attribution::binding::flush_current();
        let (stream, queued) = self.channel.queue_snapshot();
        let query = memory.query();
        let task = self.channel.spec().task;
        let execution = task.query_execution_id();
        observer.observe(&format!(
            "{} execution_id={}:{}:{} stage={} task={} backend={} query_generation={} limit={} accounted={} queued={queued} produced={} consumed={} end_sequence={}",
            novarocks_observation_markers::ROOT_OUTPUT_COMPLETED,
            execution.query_id().high(),
            execution.query_id().low(),
            execution.attempt_id().get(),
            task.stage_id().get(),
            task.task_id().get(),
            task.worker_process_id(),
            query.generation(),
            query.limit_bytes(),
            query.accounted_bytes(),
            stream.produced_through,
            stream.consumed_through,
            stream.end_sequence.unwrap_or_default(),
        ));
    }
}

impl RootResultWriter for RootSegmentWriter {
    fn start(&mut self) {
        self.started = true;
    }

    fn gate(&mut self) -> ExecutionResult<RootInputGate> {
        let generation = self.channel.writable_observable().generation();
        if self.channel.is_closed() {
            return Ok(RootInputGate::Closed);
        }
        if !self.channel.below_watermark() {
            return Ok(RootInputGate::Full(generation));
        }
        if self.pool_restricted() {
            return Ok(RootInputGate::Restricted(generation));
        }
        Ok(RootInputGate::Open)
    }

    fn accept(&mut self, input: Chunk) -> ExecutionResult<()> {
        if self.input.is_some() || self.finishing {
            return Err(RootWriterFailure::InputNotAccepting.into());
        }
        let contract = Arc::clone(&self.channel.spec().contract);
        validate_root_chunk(contract.kind(), &input).map_err(ExecutionFailure::from_domain)?;
        if contract.kind() == RootOutputKind::CountOnly {
            return self.count_rows(input.len() as u64);
        }
        self.input = Some(self.encoding.begin(&contract, &input)?);
        self.first = true;
        Ok(())
    }

    #[cfg(novarocks_dev_controls)]
    fn observe_input(&mut self, observation: Arc<dyn RootInputObservation>) {
        self.input_observation = Some(observation);
    }

    fn advance(&mut self) -> ExecutionResult<RootWriterStep> {
        if self.channel.is_closed() {
            return Ok(RootWriterStep::Closed);
        }
        let Some(encoder) = &mut self.input else {
            if !self.finishing {
                return Ok(RootWriterStep::InputDone);
            }
            self.publish(true)?;
            return Ok(RootWriterStep::Complete);
        };
        if self.segment.used == 0 && !self.first {
            let generation = self.channel.writable_observable().generation();
            if !self.channel.below_watermark() {
                return Ok(RootWriterStep::Full(generation));
            }
        }
        let bounded = self.segment.at_bound();
        #[cfg(novarocks_dev_controls)]
        let observation = self
            .input_observation
            .as_ref()
            .filter(|_| self.segment.bytes.is_empty());
        #[cfg(novarocks_dev_controls)]
        if let Some(observer) = observation {
            observer.advancing();
        }
        let turn = encoder.step(self.segment.window()?)?;
        #[cfg(novarocks_dev_controls)]
        if let Some(observer) = observation {
            observer.advanced()?;
        }
        self.segment.used += turn.emitted_bytes;
        let done = turn.status == RenderTurnStatus::InputComplete;
        if done {
            self.encoding.complete(encoder);
            // Release the batch before the driver asks for the next one.
            self.input = None;
        }
        self.count_rows(turn.completed_rows)?;
        let end = done && self.finishing;
        if done
            || self.segment.used == RootProfileV1::SEGMENT_BYTES
            || (turn.status == RenderTurnStatus::NeedsOutput && bounded)
        {
            self.publish(end)?;
        }
        Ok(if end {
            RootWriterStep::Complete
        } else if done {
            RootWriterStep::InputDone
        } else {
            RootWriterStep::Progress
        })
    }

    fn finish(&mut self) {
        self.finishing = true;
        self.pool_wait = None;
        self.channel.observe_pool_wait(false);
    }

    fn stop(&mut self) {
        self.channel.stop_production();
        if self.started && !self.terminated {
            crate::execution_metrics::record_task_result_terminal("aborted");
        }
        self.terminated = true;
        self.pool_wait = None;
        self.segment = Segment::default();
        // Last: destroying a foreign batch may panic.
        self.input = None;
    }

    fn writable(&self) -> Arc<Observable> {
        self.channel.writable_observable()
    }
}

impl Drop for RootSegmentWriter {
    fn drop(&mut self) {
        self.stop();
    }
}

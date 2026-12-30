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
//! The source operators' side of one receive endpoint: claim, decode, hand
//! off and settle.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use novarocks_execution_types::exchange_stream::ExchangeUnitSequence;
use novarocks_execution_types::failure::FailureProjection;
use novarocks_execution_types::{
    ExchangeDeliveryRequirement, ExchangeInputOrder, ExchangeSource, ExchangeStreamIdentity,
    FragmentNodeId,
};
use tracing::debug;

use super::{DetachedInput, EndpointClose, ExchangeReceiveEndpoint, Gate, Intake, MergeHead};
use crate::exec::chunk::Chunk;
use crate::exec::pipeline::operator::InputConstructionFactory;
use crate::runtime::exchange::{
    ExchangeFailure, ExchangePopResult, ExchangeRecvStats, InputDrain, SourcedExchangeChunk,
    SourcedExchangePopResult, exchange_contract, exchange_stopped, online_unit,
    should_log_exchange_not_ready, should_log_exchange_ready,
};
use crate::runtime::exchange_slots::ClaimedUnit;
use crate::runtime::observable::Observable;
use crate::runtime::runtime_state::RuntimeErrorState;
use crate::runtime::task::ExecutionFailure;

pub(crate) struct ExchangeInputUnit {
    pub(crate) stream: ExchangeStreamIdentity,
    pub(crate) sequence: ExchangeUnitSequence,
    pub(crate) chunk: Chunk,
}

pub(crate) enum ExchangeUnitPoll {
    Unit(ExchangeInputUnit),
    Finished(ExchangeRecvStats),
    Pending,
}

/// The driver holds this with the candidate until the execution edge accepts
/// the data. Dropping an unaccepted candidate never advances a stream.
#[must_use]
pub(crate) struct ExchangeInputHandoff {
    endpoint: Arc<ExchangeReceiveEndpoint>,
    consumer: u64,
    through: Vec<(ExchangeStreamIdentity, ExchangeUnitSequence)>,
    final_retirement: Option<Arc<OnceLock<DetachedInput>>>,
    #[cfg(novarocks_dev_controls)]
    observe: Option<Box<dyn FnOnce() + Send>>,
}

impl std::fmt::Debug for ExchangeInputHandoff {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExchangeInputHandoff")
            .field("through", &self.through)
            .field("final_page", &self.final_retirement.is_some())
            .finish_non_exhaustive()
    }
}

impl ExchangeInputHandoff {
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn with_observation(mut self, observe: impl FnOnce() + Send + 'static) -> Self {
        self.observe = Some(Box::new(observe));
        self
    }

    pub(crate) fn publish(self) -> crate::runtime::task::ExecutionResult<()> {
        if let Some(retirement) = self.final_retirement {
            let receiver = ExchangeReceiverPin {
                endpoint: self.endpoint,
                consumer: self.consumer,
                retirement: Some(retirement),
            };
            receiver.settle_merge(Some(&self.through))?;
        } else {
            self.endpoint
                .publish_handoffs(self.consumer, &self.through)?;
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(observe) = self.observe {
            observe();
        }
        Ok(())
    }
}

struct ReceiverControl<'a>(&'a RuntimeErrorState);
impl novarocks_functions::KernelEvaluationControl for ReceiverControl<'_> {
    fn checkpoint(&self, _: u32) -> Result<(), novarocks_functions::KernelFailure> {
        if self.0.is_stopped() {
            Err(novarocks_functions::KernelFailure::Cancelled)
        } else {
            Ok(())
        }
    }
    fn wait(&self, duration: Duration) -> Result<(), novarocks_functions::KernelFailure> {
        if self.0.wait_until_stopped(duration) {
            Err(novarocks_functions::KernelFailure::Cancelled)
        } else {
            Ok(())
        }
    }
}

enum UnitClaim {
    Service,
    DataStep { first_poll: bool },
}

struct ActiveDecode<'a>(&'a AtomicUsize);

impl Drop for ActiveDecode<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

/// One consumer of a receive endpoint. Consumers of one input share its queue
/// and differ only in which claims they still owe a handoff.
pub struct ExchangeReceiverPin {
    endpoint: Arc<ExchangeReceiveEndpoint>,
    consumer: u64,
    // A final handoff may transfer the queue after the last source pull.
    // Only the merging consumer and that handoff share this one-shot slot.
    retirement: Option<Arc<OnceLock<DetachedInput>>>,
}

impl ExchangeReceiveEndpoint {
    pub fn consumer(self: &Arc<Self>) -> Result<ExchangeReceiverPin, ExchangeFailure> {
        if self.state().gate != Gate::Open {
            return Err(exchange_stopped());
        }
        let consumer = self
            .next_consumer
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| exchange_contract("exchange consumer identity space exhausted"))?;
        Ok(ExchangeReceiverPin {
            endpoint: Arc::clone(self),
            consumer,
            retirement: self.policy.merging().then(|| Arc::new(OnceLock::new())),
        })
    }

    fn consumer_intake(&self) -> Result<Arc<Intake>, ExchangeFailure> {
        self.state().open_intake().ok_or_else(exchange_stopped)
    }
}

impl ExchangeReceiverPin {
    pub fn endpoint(&self) -> &Arc<ExchangeReceiveEndpoint> {
        &self.endpoint
    }

    pub fn observable(&self) -> Arc<Observable> {
        self.endpoint.observable()
    }

    pub(crate) fn construction_factory(
        &self,
    ) -> Result<Arc<dyn InputConstructionFactory>, ExchangeFailure> {
        Ok(Arc::clone(
            &self.endpoint.consumer_intake()?.creation_factory,
        ))
    }

    pub(crate) fn local_schema(
        &self,
    ) -> Result<crate::exec::chunk::ChunkSchemaRef, ExchangeFailure> {
        Ok(Arc::clone(&self.endpoint.consumer_intake()?.local_schema))
    }

    pub(crate) fn poll_unit(
        &self,
        source: Option<ExchangeSource>,
        control: &dyn novarocks_functions::KernelEvaluationControl,
    ) -> Result<ExchangeUnitPoll, ExchangeFailure> {
        let intake = self.endpoint.consumer_intake()?;
        self.poll_with_intake(&intake, source, control, UnitClaim::Service)
            .map(|(poll, _)| poll)
    }

    pub(crate) fn poll_data_step_unit(
        &self,
        source: Option<ExchangeSource>,
        control: &dyn novarocks_functions::KernelEvaluationControl,
        first_poll: bool,
    ) -> Result<(ExchangeUnitPoll, bool), ExchangeFailure> {
        let intake = self.endpoint.consumer_intake()?;
        self.poll_with_intake(&intake, source, control, UnitClaim::DataStep { first_poll })
    }

    pub(crate) fn poll_drained_unit_eof(
        &self,
        control: &dyn novarocks_functions::KernelEvaluationControl,
    ) -> Result<Option<ExchangeRecvStats>, ExchangeFailure> {
        let intake = self.endpoint.consumer_intake()?;
        check_control(&intake, control)?;
        self.poll_eof(&intake)
    }

    pub(crate) fn handoff(
        &self,
        through: Vec<(ExchangeStreamIdentity, ExchangeUnitSequence)>,
    ) -> ExchangeInputHandoff {
        ExchangeInputHandoff {
            endpoint: Arc::clone(&self.endpoint),
            consumer: self.consumer,
            through,
            final_retirement: None,
            #[cfg(novarocks_dev_controls)]
            observe: None,
        }
    }

    /// Observe only the stream whose cursor is missing. Subscribe to the
    /// endpoint observable and recheck before sleeping, as for normal intake.
    pub(crate) fn merge_head(&self, source: ExchangeSource) -> Result<MergeHead, ExchangeFailure> {
        let key = self.endpoint.key();
        let stream =
            ExchangeStreamIdentity::try_new(source, key.task, FragmentNodeId::new(key.node_id))
                .map_err(exchange_contract)?;
        let state = self.endpoint.state();
        state.check_consumer()?;
        state.window.merge_head(self.consumer, stream)
    }

    pub(crate) fn record_merge(&self, merged: u64, skipped: u64) {
        if let Some(measurement) = &self.endpoint.measurement {
            measurement.merge_rows(merged, skipped);
        }
        #[cfg(novarocks_dev_controls)]
        self.endpoint.observe_merge(
            if merged == 0 { "open" } else { "confirm" },
            merged,
            skipped,
        );
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn observe_merge_restriction(&self) {
        if let Ok(intake) = self.endpoint.consumer_intake()
            && intake
                .memory_context()
                .is_some_and(|memory| memory.is_task_restricted())
        {
            self.endpoint.observe_merge("restricted", 0, 0);
        }
    }

    pub(crate) fn received_bytes(&self) -> u128 {
        self.endpoint.state().stats.bytes_received
    }

    pub(crate) fn merge_refill_pending(&self) -> bool {
        self.endpoint.state().window.refill_pending()
    }

    /// A grant continuation is runnable without claiming or decoding a Unit.
    /// True means that the current data step must yield.
    pub(crate) fn resume_merge_refill(&self) -> Result<bool, ExchangeFailure> {
        self.endpoint.resume_merge_refill()
    }

    /// Even an empty list carries the final action when the last requested
    /// row is in the middle of a Unit.
    pub(crate) fn final_handoff(
        &self,
        through: Vec<(ExchangeStreamIdentity, ExchangeUnitSequence)>,
    ) -> ExchangeInputHandoff {
        let mut handoff = self.handoff(through);
        handoff.final_retirement = Some(Arc::clone(
            self.retirement
                .as_ref()
                .expect("final handoff requires a merge consumer"),
        ));
        handoff
    }

    /// A parent ended its demand for this exclusive merge input. Its
    /// unaccepted page supplies no new handoff evidence.
    pub fn end_merge_demand(&self) -> Result<(), ExchangeFailure> {
        self.settle_merge(None)
    }

    fn settle_merge(
        &self,
        through: Option<&[(ExchangeStreamIdentity, ExchangeUnitSequence)]>,
    ) -> Result<(), ExchangeFailure> {
        let mut state = self.endpoint.state();
        if state.gate == Gate::Closed {
            return Ok(());
        }
        state.check_consumer()?;
        let retirement = self
            .retirement
            .as_ref()
            .ok_or_else(|| exchange_contract("only a merge input can end local merge demand"))?;
        if self.endpoint.delivery() != ExchangeDeliveryRequirement::DemandDriven {
            return Err(exchange_contract(
                "a strict exchange input must drain to End",
            ));
        }
        if let Some(through) = through {
            state.window.retire_handoffs(
                self.consumer,
                ExchangeInputOrder::MergeSorted,
                through,
            )?;
            if state.window.drained_streams() == self.endpoint.expected_senders() {
                let intake = state.open_intake().expect("an open endpoint has intake");
                drop(state);
                self.endpoint.observable.defer_notify().arm();
                // EOF includes the real Task memory check. A failure here
                // must not be turned into a successful local withdrawal.
                self.poll_drained_unit_eof(&ReceiverControl(&intake.control))?
                    .ok_or_else(|| exchange_contract("final exchange handoff lost its End"))?;
                self.complete_input_consumption()?;
                #[cfg(novarocks_dev_controls)]
                self.endpoint.observe_merge("consumed", 0, 0);
                return Ok(());
            }
        }
        let closed = self
            .endpoint
            .detach(&mut state, EndpointClose::Normal)
            .expect("an open endpoint owns its queue");
        drop(state);
        let retired = self.endpoint.publish_close(closed);
        #[cfg(novarocks_dev_controls)]
        self.endpoint.observe_merge(
            if through.is_some() {
                "withdrawn"
            } else {
                "parent_stop"
            },
            0,
            0,
        );
        retirement
            .set(retired)
            .map_err(|_| exchange_contract("merge input retired twice"))
    }

    /// Release at most one detached Unit per source exit step. Publication
    /// has returned (or the rejected handoff was discarded) before this runs.
    pub fn release_retired(&mut self) -> bool {
        let Some(slot) = &mut self.retirement else {
            return true;
        };
        let Some(slot) = Arc::get_mut(slot) else {
            return false;
        };
        if let Some(retired) = slot.get_mut()
            && !retired.queue.release_one()
        {
            return false;
        }
        self.retirement = None;
        true
    }

    fn poll_with_intake(
        &self,
        intake: &Intake,
        source: Option<ExchangeSource>,
        control: &dyn novarocks_functions::KernelEvaluationControl,
        claim: UnitClaim,
    ) -> Result<(ExchangeUnitPoll, bool), ExchangeFailure> {
        check_control(intake, control)?;
        let claimed = match claim {
            UnitClaim::DataStep { first_poll } => {
                self.endpoint
                    .claim_for_data_step(self.consumer, source, first_poll)
            }
            UnitClaim::Service => self
                .endpoint
                .claim(self.consumer, source)
                .map(|unit| (unit, false)),
        };
        if let Err(ExchangeFailure::Execution(failure)) = &claimed {
            intake.control.set_error(failure.clone());
        }
        let (unit, end_data_step) = claimed?;
        let Some(ClaimedUnit {
            stream,
            sequence,
            payload,
        }) = unit
        else {
            if end_data_step {
                return Ok((ExchangeUnitPoll::Pending, true));
            }
            return self.poll_eof(intake).map(|end| {
                (
                    end.map_or(ExchangeUnitPoll::Pending, ExchangeUnitPoll::Finished),
                    false,
                )
            });
        };
        self.endpoint.decoding.fetch_add(1, Ordering::Release);
        let actual_decode = ActiveDecode(&self.endpoint.decoding);
        #[cfg(novarocks_dev_controls)]
        self.endpoint.observe_unit(
            novarocks_observation_markers::EXCHANGE_DECODE_BEGIN,
            stream,
            sequence,
            || format!(" wire_bytes={}", payload.as_slice().len()),
        );
        let started = Instant::now();
        let decode = || {
            online_unit::decode_aligned(
                &intake.recipe,
                &payload,
                &intake.local_schema,
                intake.creation_factory.as_ref(),
                control,
            )
        };
        let decoded = intake.in_task_memory(decode).and_then(|result| result);
        let decode_ns = started.elapsed().as_nanos();
        drop(payload);
        drop(actual_decode);
        #[cfg(novarocks_dev_controls)]
        self.endpoint.observe_unit(
            novarocks_observation_markers::EXCHANGE_DECODE_EXITED,
            stream,
            sequence,
            || match &decoded {
                Ok(unit) => format!(
                    " rows={} decode_ns={decode_ns} codec_body_copied_bytes={}",
                    unit.chunk.len(),
                    unit.body_copied_bytes
                ),
                Err(_) => format!(" decode_ns={decode_ns} outcome=failed"),
            },
        );
        let decoded = match decoded {
            Ok(unit) => unit,
            Err(failure) => {
                let original = intake
                    .control
                    .error()
                    .unwrap_or_else(|| failure.into_execution());
                #[cfg(novarocks_dev_controls)]
                if let Some(scope) = intake.memory_context() {
                    use novarocks_execution_types::local_memory::LocalMemoryLimitFacts;
                    let fact = original.failure_fact();
                    let detail = original.safe_detail_for_fact(fact);
                    if let Some(limit) = LocalMemoryLimitFacts::from_failure(fact, detail.as_str())
                    {
                        self.endpoint.observe_unit(
                            novarocks_observation_markers::EXCHANGE_QUERY_MEMORY_REFUSED,
                            stream,
                            sequence,
                            || {
                                let mut detail = format!(
                                    " query_generation={} query_memory_limit_per_node={} allocated={} requested={}",
                                    scope.query().generation(),
                                    limit.limit_bytes,
                                    limit.allocated_bytes,
                                    fact.resource().and_then(|facts| facts.requested).expect("decoded memory request"),
                                );
                                if let Some(growth) = fact.resource().and_then(|facts| facts.required_growth) {
                                    use std::fmt::Write;
                                    write!(&mut detail, " required_growth={growth}").expect("format numeric growth");
                                }
                                detail
                            },
                        );
                    }
                }
                intake.control.set_error(original.clone());
                self.endpoint.observable.defer_notify().arm();
                return Err(ExchangeFailure::Execution(original));
            }
        };
        let mut state = self.endpoint.state();
        if state.gate != Gate::Open {
            return Err(exchange_stopped());
        }
        state.stats.deserialize_ns += decode_ns;
        state.stats.chunks_received += 1;
        state.stats.rows_received += decoded.chunk.len() as u128;
        drop(state);
        if let Some(measurement) = &self.endpoint.measurement {
            measurement.received_rows(decoded.chunk.len() as u64);
        }
        if let Some(measurements) = intake.control.execution_measurements() {
            measurements.record_exchange_rows(decoded.chunk.len() as u64);
        }
        Ok((
            ExchangeUnitPoll::Unit(ExchangeInputUnit {
                stream,
                sequence,
                chunk: decoded.chunk,
            }),
            end_data_step,
        ))
    }

    fn poll_eof(&self, intake: &Intake) -> Result<Option<ExchangeRecvStats>, ExchangeFailure> {
        let stats = {
            let state = self.endpoint.state();
            if state.gate != Gate::Open {
                return Err(exchange_stopped());
            }
            if state.window.drained_streams() != self.endpoint.expected_senders() {
                return Ok(None);
            }
            state.stats.clone()
        };
        let eof = self.endpoint.local_eof.get_or_init(|| {
            if let Some(scope) = intake.memory_context() {
                return scope
                    .check_limit()
                    .map_err(|cause| ExecutionFailure::task_memory_limit(scope, cause));
            }
            Ok(())
        });
        if let Err(failure) = eof {
            intake.control.set_error(failure.clone());
            return Err(ExchangeFailure::Execution(failure.clone()));
        }
        Ok(Some(stats))
    }

    /// Exercises one real receive and publication in a caller-owned fixture.
    #[doc(hidden)]
    pub fn consume_unit_for_fixture(&self) -> Result<Option<ExchangePopResult>, ExchangeFailure> {
        Ok(self
            .consume_sourced_unit_for_fixture()?
            .map(|item| match item {
                SourcedExchangePopResult::Chunk(item) => ExchangePopResult::Chunk(item.chunk),
                SourcedExchangePopResult::Finished(stats) => ExchangePopResult::Finished(stats),
            }))
    }

    pub(in crate::runtime) fn consume_sourced_unit_for_fixture(
        &self,
    ) -> Result<Option<SourcedExchangePopResult>, ExchangeFailure> {
        let intake = self.endpoint.consumer_intake()?;
        match self
            .poll_with_intake(
                &intake,
                None,
                &ReceiverControl(&intake.control),
                UnitClaim::Service,
            )?
            .0
        {
            ExchangeUnitPoll::Unit(unit) => {
                self.handoff(vec![(unit.stream, unit.sequence)])
                    .publish()
                    .map_err(ExchangeFailure::Execution)?;
                Ok(Some(SourcedExchangePopResult::Chunk(
                    SourcedExchangeChunk {
                        source: Some(unit.stream.source()),
                        chunk: unit.chunk,
                    },
                )))
            }
            ExchangeUnitPoll::Finished(stats) => {
                Ok(Some(SourcedExchangePopResult::Finished(stats)))
            }
            ExchangeUnitPoll::Pending => Ok(None),
        }
    }

    pub(crate) fn observe_input_drain(&self) -> Result<InputDrain, ExchangeFailure> {
        let state = self.endpoint.state();
        if state.gate != Gate::Open {
            return Err(exchange_stopped());
        }
        Ok(if state.window.ready_units() != 0 {
            InputDrain::Intake
        } else if state.window.drained_streams() == self.endpoint.expected_senders() {
            InputDrain::Finished
        } else {
            InputDrain::Pending
        })
    }

    /// Called by the input owner only after its real source has exhausted
    /// data and End. ACK, Task outcome and readiness peeks do not call this.
    pub fn complete_input_consumption(&self) -> Result<(), ExchangeFailure> {
        if !matches!(self.endpoint.local_eof.get(), Some(Ok(()))) {
            return Err(exchange_contract(
                "exchange input has not returned EOF for its exact End prefix",
            ));
        }
        self.endpoint.settle_consumed()
    }

    pub fn has_output_or_finished(&self) -> bool {
        let (queued_units, finished, ready, terminal) = self.endpoint.status(self.consumer);
        let expected = self.endpoint.expected_senders();
        // A stopped input is immediately runnable: the driver must see why.
        let stopped = terminal
            || self
                .endpoint
                .consumer_intake()
                .map_or(true, |intake| intake.control.error().is_some());
        let finished_ready = finished == expected;
        let runnable = stopped || ready || finished_ready;
        let key = self.endpoint.key();
        if runnable && should_log_exchange_ready() {
            debug!(
                "exchange ready: task={} node_id={} expected_senders={expected} finished_senders={finished} queued_units={queued_units} canceled={stopped} ready_chunks={ready} ready_finished={finished_ready}",
                key.task, key.node_id,
            );
        } else if !runnable && should_log_exchange_not_ready() {
            debug!(
                "exchange not ready: task={} node_id={} expected_senders={expected} finished_senders={finished} queued_units={queued_units}",
                key.task, key.node_id,
            );
        }
        runnable
    }
}

fn check_control(
    intake: &Intake,
    control: &dyn novarocks_functions::KernelEvaluationControl,
) -> Result<(), ExchangeFailure> {
    if let Some(original) = intake.control.error() {
        return Err(ExchangeFailure::Execution(original));
    }
    control.checkpoint(0).map_err(|error| {
        ExchangeFailure::Execution(intake.control.error().unwrap_or_else(|| error.into()))
    })
}

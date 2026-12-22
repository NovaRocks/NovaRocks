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
//! Sink side of local in-process exchange.
//!
//! Responsibilities:
//! - Pushes chunks into local exchange channels according to partitioning policy.
//! - Coordinates producer completion and wake-up notifications for source operators.
//!
//! Key exported interfaces:
//! - Types: `LocalExchangeSinkOperatorFactory`.
//!
//! Current limitations:
//! - Implements only the execution semantics currently wired by novarocks plan lowering and pipeline builder.
//! - Unsupported states should be surfaced as explicit runtime errors instead of fallback behavior.

use crate::exec::operators::local_exchange::LocalExchange;
use crate::exec::pipeline::operator::OperatorLifecycle;
use crate::exec::pipeline::{
    driver_step::DriverStep,
    input::PreparedInput,
    operator::{InputEncodingPolicy, Operator},
    operator_factory::OperatorFactory,
    schedule::observer::Observable,
    shape::{ControlStep, SinkKernel, SinkStep, Transform},
    step::{NextStep, WaitFact, WaitReason},
};
use crate::runtime::task::ExecutionResult;
use std::sync::Arc;
use tracing::debug;

/// Factory for local-exchange sink operators that partition and enqueue chunks locally.
pub struct LocalExchangeSinkOperatorFactory {
    name: String,
    owner_node_id: i32,
    local_exchange: Arc<LocalExchange>,
}
impl LocalExchangeSinkOperatorFactory {
    pub(crate) fn new(owner_node_id: i32, local_exchange: Arc<LocalExchange>) -> Self {
        let name = if owner_node_id >= 0 {
            format!("LOCAL_EXCHANGE_SINK (id={owner_node_id})")
        } else {
            "LOCAL_EXCHANGE_SINK".to_string()
        };
        Self {
            name,
            owner_node_id,
            local_exchange,
        }
    }
}
impl OperatorFactory for LocalExchangeSinkOperatorFactory {
    fn name(&self) -> &str {
        &self.name
    }
    fn create(&self, _dop: i32, driver_id: i32) -> Box<dyn Operator> {
        Box::new(Transform::hydrating(LocalExchangeSinkOperator {
            name: self.name.clone(),
            owner_node_id: self.owner_node_id,
            driver_id,
            local_exchange: self.local_exchange.clone(),
            producer_finished: false,
            bypass_cursor: 0,
            logged_first_input: false,

            construction: None,
        }))
    }
    fn is_sink(&self) -> bool {
        true
    }
}
struct LocalExchangeSinkOperator {
    construction: Option<Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>>,
    name: String,
    owner_node_id: i32,
    driver_id: i32,
    local_exchange: Arc<LocalExchange>,
    producer_finished: bool,
    bypass_cursor: usize,
    logged_first_input: bool,
    // Outer Option records installation, including an explicitly untracked
    // kernel-only fixture. Production binding supplies its query owner.
}
impl LocalExchangeSinkOperator {
    fn finish_producer(&mut self) {
        if !self.producer_finished {
            self.producer_finished = true;
            self.local_exchange.finish_producer();
        }
    }
}
impl OperatorLifecycle for LocalExchangeSinkOperator {
    fn creates_typed_storage(&self) -> bool {
        true
    }
    fn set_construction_factory(
        &mut self,
        factory: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
    ) {
        self.construction = Some(factory);
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn begin_exit(&mut self) -> ExecutionResult<()> {
        self.finish_producer();
        Ok(())
    }
    fn close(&mut self) -> ExecutionResult<()> {
        self.begin_exit()
    }
    fn cancel(&mut self) {
        self.finish_producer();
    }
}
impl InputEncodingPolicy for LocalExchangeSinkOperator {
    fn retains_encoded_path(
        &self,
        _: crate::exec::pipeline::operator::EncodedValueOccurrence<'_>,
    ) -> bool {
        self.local_exchange.retains_encoded_partition_input()
    }
}
impl SinkKernel for LocalExchangeSinkOperator {
    fn poll_control(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
        if self.local_exchange.all_consumers_closed() {
            self.finish_producer();
            Ok(ControlStep::Withdrawn)
        } else {
            Ok(ControlStep::Active)
        }
    }
    fn control_observable(&self) -> Option<Arc<Observable>> {
        Some(self.local_exchange.closed_observable())
    }
    fn upstream_wait(&self) -> ExecutionResult<Option<WaitFact>> {
        let observable = self.local_exchange.sink_observable();
        let observed_generation = observable.generation();
        if !self.local_exchange.need_input() && !self.local_exchange.all_consumers_closed() {
            Ok(Some(WaitFact {
                reason: WaitReason::Output,
                observable,
                observed_generation,
                deadline: None,
            }))
        } else {
            Ok(None)
        }
    }
    fn consume(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<SinkStep> {
        let chunk = input.into_uncovered_chunk()?;
        if self.local_exchange.all_consumers_closed() {
            drop(chunk);
            self.finish_producer();
            return Ok(SinkStep::new(NextStep::Finished, 0));
        }
        let rows = u64::try_from(chunk.len()).expect("supported row count fits u64");
        if !self.logged_first_input && !chunk.is_empty() {
            self.logged_first_input = true;
            debug!(
                "LocalExchangeSink first chunk: exchange_id={} owner_node_id={} driver_id={} rows={}",
                self.local_exchange.exchange_id(),
                self.owner_node_id,
                self.driver_id,
                rows
            );
        }

        let factory = self
            .construction
            .as_deref()
            .ok_or(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner)?;
        self.local_exchange
            .accept_created(chunk, factory, ctx, &mut self.bypass_cursor)?;
        Ok(SinkStep::new(NextStep::NeedInput, rows))
    }
    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
        if !self.producer_finished && !self.local_exchange.all_consumers_closed() {
            ctx.check_publication()?;
        }
        self.finish_producer();
        Ok(SinkStep::new(NextStep::Finished, 0))
    }
}
#[cfg(test)]
mod tests;

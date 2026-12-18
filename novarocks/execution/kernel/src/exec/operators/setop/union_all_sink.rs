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
//! UNION ALL sink branch operator.
//!
//! Responsibilities:
//! - Pushes branch chunks into shared UNION ALL queues without deduplication.
//! - Marks branch completion for source-side termination detection.
//!
//! Key exported interfaces:
//! - Types: `UnionAllSinkOperatorFactory`.
//!
//! Current limitations:
//! - Implements only the execution semantics currently wired by novarocks plan lowering and pipeline builder.
//! - Unsupported states should be surfaced as explicit runtime errors instead of fallback behavior.

use crate::exec::pipeline::operator::OperatorLifecycle;
use crate::runtime::task::ExecutionResult;

use crate::exec::pipeline::operator::{InputEncodingPolicy, Operator};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::{
    driver_step::DriverStep,
    input::{PreparedInput, RawInput},
    shape::{ControlStep, SinkKernel, SinkStep, Transform},
    step::{AdmissionNext, NextStep, WaitFact, WaitReason},
};
use std::sync::Arc;

use super::union_all_shared::UnionAllSharedState;
use crate::runtime::runtime_state::RuntimeState;

/// Factory for UNION ALL sink branches that enqueue branch chunks into shared state.
pub struct UnionAllSinkOperatorFactory {
    name: String,
    state: UnionAllSharedState,
}

impl UnionAllSinkOperatorFactory {
    pub(crate) fn new(state: UnionAllSharedState, node_id: i32) -> Self {
        let name = if node_id >= 0 {
            format!("UnionAllSink (id={node_id})")
        } else {
            "UnionAllSink".to_string()
        };
        Self { name, state }
    }
}

impl OperatorFactory for UnionAllSinkOperatorFactory {
    fn name(&self) -> &str {
        &self.name
    }

    fn create(&self, _dop: i32, _driver_id: i32) -> Box<dyn Operator> {
        Box::new(Transform::hydrating(UnionAllSinkOperator {
            name: self.name.clone(),
            state: self.state.clone(),
            runtime_bound: false,
            producer_finished: false,
        }))
    }

    fn is_sink(&self) -> bool {
        true
    }
}

struct UnionAllSinkOperator {
    name: String,
    state: UnionAllSharedState,
    runtime_bound: bool,
    producer_finished: bool,
}

impl UnionAllSinkOperator {
    fn abandon_producer(&mut self) {
        if !self.producer_finished {
            self.producer_finished = true;
            self.state.producer_abandoned();
        }
    }
}
impl OperatorLifecycle for UnionAllSinkOperator {
    fn begin_exit(&mut self) -> ExecutionResult<()> {
        self.abandon_producer();
        Ok(())
    }
    fn close(&mut self) -> ExecutionResult<()> {
        self.abandon_producer();
        Ok(())
    }
    fn cancel(&mut self) {
        self.abandon_producer();
    }

    fn name(&self) -> &str {
        &self.name
    }
    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.state.bind_runtime(state)?;
        self.runtime_bound = true;
        Ok(())
    }
}
impl InputEncodingPolicy for UnionAllSinkOperator {}
impl SinkKernel for UnionAllSinkOperator {
    fn poll_control(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
        if self.state.consumer_closed() {
            self.abandon_producer();
            Ok(ControlStep::Withdrawn)
        } else {
            Ok(ControlStep::Active)
        }
    }
    fn control_observable(
        &self,
    ) -> Option<Arc<crate::exec::pipeline::schedule::observer::Observable>> {
        Some(self.state.observable())
    }
    fn admission(
        &self,
        _: &mut DriverStep<'_>,
        _: &RawInput,
    ) -> ExecutionResult<Option<AdmissionNext>> {
        let observable = self.state.observable();
        let observed_generation = observable.generation();
        if !self.state.need_input() && !self.state.consumer_closed() {
            Ok(Some(AdmissionNext::Wait(WaitFact {
                reason: WaitReason::Output,
                observable,
                observed_generation,
                deadline: None,
            })))
        } else {
            Ok(None)
        }
    }

    fn consume(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<SinkStep> {
        self.runtime_bound.then_some(()).ok_or_else(|| {
            novarocks_functions::KernelFailure::InvalidProgram(
                novarocks_functions::KernelDiagnostic::new(
                    "union input runtime binding is missing",
                ),
            )
        })?;
        let chunk = input.into_uncovered_chunk()?;
        let rows = u64::try_from(chunk.len()).expect("supported row count fits u64");
        if !chunk.is_empty() {
            self.state.publish_chunk(chunk, Some(ctx))?;
        }
        Ok(SinkStep::new(NextStep::NeedInput, rows))
    }
    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
        if !self.producer_finished {
            self.state.publish_producer_finished(Some(ctx))?;
            self.producer_finished = true;
        }
        Ok(SinkStep::new(NextStep::Finished, 0))
    }
}

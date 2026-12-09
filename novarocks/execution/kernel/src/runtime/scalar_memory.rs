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

//! Runtime scalar calls execute in the driver's original Work scope.

use super::query_memory::QueryMemoryBinding;
use crate::exec::operators::compiled_expression::RuntimeKernelControl;
use novarocks_expression::{
    ScalarCallFailure, ScalarCallHost, ScalarCallPhase, ScalarCallRequestFacts,
    ScalarRetentionAllocator,
};
use novarocks_functions::{
    AggregateStateAllocator, KernelDiagnostic, KernelEvaluationControl, KernelFailure,
    ScalarResourceError,
};
use std::convert::Infallible;
use std::sync::Arc;

type ScalarMemoryCallFailure = ScalarCallFailure<Infallible>;

/// The operator lends its original frame allocation host for source checks.
/// The driver's Work scope accounts for allocations made by the body.
pub(crate) struct RuntimeScalarMemoryScope<'a> {
    control: &'a RuntimeKernelControl,
}

impl<'a> RuntimeScalarMemoryScope<'a> {
    pub(crate) fn new(control: &'a RuntimeKernelControl) -> Self {
        Self { control }
    }
}

impl ScalarCallHost for RuntimeScalarMemoryScope<'_> {
    type Refusal = Infallible;

    fn begin_call(&mut self) {}

    fn open_retention(
        &mut self,
    ) -> Result<Option<Arc<dyn ScalarRetentionAllocator>>, ScalarMemoryCallFailure> {
        self.control.checkpoint(0)?;
        if let Some(scope) = self
            .control
            .query_memory()
            .and_then(QueryMemoryBinding::memory_scope)
        {
            return Ok(Some(Arc::new(
                super::tracked_state_allocator::PooledRetainedScalarAllocator::new(scope.clone()),
            )));
        }
        let Some(work) = self
            .control
            .query_memory()
            .and_then(QueryMemoryBinding::delivery_account)
        else {
            return Ok(None);
        };
        Ok(Some(Arc::new(
            super::tracked_state_allocator::RetainedScalarAllocator::new(work.clone()),
        )))
    }

    fn run_admitted(
        &mut self,
        _: ScalarCallPhase,
        _: ScalarCallRequestFacts,
        body: &mut dyn FnMut() -> Result<(), ScalarMemoryCallFailure>,
    ) -> Result<(), ScalarMemoryCallFailure> {
        self.control.checkpoint(0)?;
        body()
    }

    fn validate_frame_allocator(
        &self,
        allocator: Option<&Arc<dyn AggregateStateAllocator>>,
    ) -> Result<(), KernelFailure> {
        self.control
            .invocation_host(allocator)
            .map(|_| ())
            .map_err(|_| {
                KernelFailure::InvalidProgram(KernelDiagnostic::new(
                    "Task comparison requires its original frame allocation owner",
                ))
            })
    }

    fn json_path_allocator(
        &self,
        original: &Arc<dyn AggregateStateAllocator>,
    ) -> Result<Arc<dyn AggregateStateAllocator>, KernelFailure> {
        self.validate_frame_allocator(Some(original))?;
        Ok(super::tracked_state_allocator::json_path_allocation_host())
    }

    fn callback_request_facts(
        &mut self,
        allocator: Option<&Arc<dyn AggregateStateAllocator>>,
    ) -> Result<ScalarCallRequestFacts, ScalarMemoryCallFailure> {
        use novarocks_type_contract::{CompileControlError, ControlResourceError};
        let host = self
            .control
            .invocation_host(allocator)
            .map_err(ScalarCallFailure::Source)?;
        let facts = host.limit_failure_request_facts().map_err(|cause| {
            ScalarCallFailure::Source(match cause {
                ControlResourceError::SourceModel(detail) => {
                    ScalarResourceError::SourceModel(detail)
                }
                ControlResourceError::Control(CompileControlError::ResourceExhausted) => {
                    ScalarResourceError::Arithmetic
                }
                ControlResourceError::Control(_) => ScalarResourceError::Invariant(
                    "whole-invocation host numerical source returned a control refusal",
                ),
            })
        })?;
        Ok(ScalarCallRequestFacts::new(
            facts.requested_bytes,
            facts.requests,
        ))
    }
}

#[cfg(test)]
mod tests;

/// Original owner seams for isolated Server allocator integration tests.
#[cfg(novarocks_dev_controls)]
pub mod test_support {
    pub use crate::exec::operators::compiled_expression::runtime_scalar_memory_test_support::{
        RuntimeScalarFrameForTest, RuntimeScalarWrapperForTest,
    };
}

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
        Ok(self
            .control
            .query_memory()
            .and_then(QueryMemoryBinding::operator_memory_context)
            .map(|memory| {
                Arc::new(
                    super::tracked_state_allocator::RetainedScalarAllocator::new(Arc::clone(
                        memory,
                    )),
                ) as Arc<dyn ScalarRetentionAllocator>
            }))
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
        self.control
            .invocation_host(allocator)
            .map_err(ScalarCallFailure::Source)?;
        // Capacity refusals are nominal. Reporting one needs no text buffer.
        Ok(ScalarCallRequestFacts::new(0, 0))
    }
}

#[cfg(test)]
mod tests;

/// Development access to the original execution hosts and query bindings.
#[cfg(novarocks_dev_controls)]
pub mod test_support {
    use super::QueryMemoryBinding;
    pub use crate::exec::operators::compiled_expression::runtime_scalar_memory_test_support::{
        RuntimeScalarControlForTest, RuntimeScalarFrameForTest, RuntimeScalarWrapperForTest,
        task_state as task_state_for_test,
    };
    use crate::runtime::{
        ExecutionRuntime,
        execution_runtime::{component_worker_with_memory, test_memory_manager},
        function_set::SealedExecutionFunctionSet,
        node_memory::PoolNotificationPump,
        query_memory::test_query_memory_binding,
        runtime_state::RuntimeState,
    };
    use novarocks_execution_types::QueryExecutionId;
    use std::sync::Arc;

    pub fn query_memory_for_test(execution: QueryExecutionId) -> QueryMemoryBinding {
        test_query_memory_binding(execution, test_memory_manager())
    }

    pub fn runtime_state_for_test(memory: QueryMemoryBinding) -> RuntimeState {
        RuntimeState::default().with_query_memory(Some(memory))
    }

    /// Keep the notification pump alive for the same worker pool as the Task.
    pub fn worker_memory_for_test(
        functions: Arc<SealedExecutionFunctionSet>,
        execution: QueryExecutionId,
    ) -> (
        Arc<ExecutionRuntime>,
        QueryMemoryBinding,
        PoolNotificationPump,
    ) {
        let (runtime, memory, pump) =
            component_worker_with_memory(functions, test_memory_manager());
        (runtime, test_query_memory_binding(execution, memory), pump)
    }
}

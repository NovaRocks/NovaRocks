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

//! Original task construction and synchronous scalar owners for GLOBAL tests.
//! The Frame entry and the complete-wrapper contract are distinct witnesses.

use super::{RuntimeKernelControl, evaluate_all};
use crate::runtime::{
    execution_runtime::ExecutionRuntime,
    query_memory::QueryMemoryBinding,
    runtime_state::RuntimeState,
    scalar_memory::RuntimeScalarMemoryScope,
    task::{
        ExecutionResult,
        runtime_state::{RuntimeStateInputs, build_runtime_state},
    },
};
use arrow::{array::ArrayRef, record_batch::RecordBatch};
use novarocks_execution_types::TaskIdentity;
use novarocks_expression::CompiledExpressionInstance;
use novarocks_expression::ScalarCallFailure;
use novarocks_expression::evaluator_view::{UnitStateTemplate, state_template};
use novarocks_expression::testkit::call_scalar;
use novarocks_functions::{EvaluatedArgument, ScalarEvaluationInstance, SelectedValues, Selection};
use novarocks_local_program::{LocalProgram, ProgramRootRef};
use std::{convert::Infallible, sync::Arc};

pub fn task_state(
    runtime: Arc<ExecutionRuntime>,
    task: TaskIdentity,
    memory: Option<QueryMemoryBinding>,
) -> ExecutionResult<Arc<RuntimeState>> {
    build_runtime_state(RuntimeStateInputs {
        query_options: None,
        query_id: Some(task.query_execution_id().query_id()),
        task_key: None,
        instance_ordinal: None,

        runtime_filter_session: None,
        execution_runtime: Some(runtime),
        query_memory: memory,
        task_identity: Some(task),
        task_control: Some(crate::runtime::task_control::test_support::control_for(
            task,
        )),
        #[cfg(novarocks_dev_controls)]
        exchange_test_observer: None,
    })
}
fn control(state: &RuntimeState) -> RuntimeKernelControl {
    let mut control = RuntimeKernelControl::new(state.error_state());
    control.bind_runtime_memory(state);
    control
}

/// Borrow the actual evaluation control and host independently of the
/// caller's frame. Reusing a frame must preserve its original allocator.
pub struct RuntimeScalarControlForTest(RuntimeKernelControl);

impl RuntimeScalarControlForTest {
    pub fn new(
        memory: Option<QueryMemoryBinding>,
        probe: Option<Arc<crate::runtime::layout_probe::LayoutProbe>>,
    ) -> Self {
        let state = RuntimeState::default().with_query_memory(memory);
        let mut control = control(&state);
        if let Some(probe) = probe {
            control.observe_allocations(probe);
        }
        Self(control)
    }

    pub fn control(&self) -> &dyn novarocks_functions::KernelEvaluationControl {
        &self.0
    }

    pub fn allocator(&self) -> Option<Arc<dyn novarocks_functions::AggregateStateAllocator>> {
        self.0.allocator()
    }

    pub fn scope(&self) -> impl novarocks_expression::ScalarCallHost<Refusal = Infallible> + '_ {
        RuntimeScalarMemoryScope::new(&self.0)
    }

    pub fn evaluate_all(
        &self,
        instance: &mut CompiledExpressionInstance,
        site: ProgramRootRef,
        input: &RecordBatch,
    ) -> ExecutionResult<ArrayRef> {
        evaluate_all(instance, site, input, &self.0)
    }
}

/// Executes the original production common helper and its single Frame.
pub struct RuntimeScalarFrameForTest {
    instance: CompiledExpressionInstance,
    site: ProgramRootRef,
    control: RuntimeKernelControl,
    _state: Arc<RuntimeState>,
}
impl RuntimeScalarFrameForTest {
    /// Create the allocation host once on this Task. The
    /// original Frame caches the same host Arc used for instance birth.
    pub fn try_new_with_allocation_host(
        program: Arc<LocalProgram>,
        site: ProgramRootRef,
        runtime: Arc<ExecutionRuntime>,
        task: TaskIdentity,
        memory: Option<QueryMemoryBinding>,
    ) -> ExecutionResult<Self> {
        let state = task_state(runtime, task, memory)?;
        let control = control(&state);
        let unit = program.unit(site.unit).ok_or_else(|| {
            fixture_failure("frame fixture has no actual compiled expression unit")
        })?;
        let instance = CompiledExpressionInstance::try_new_with_allocator(
            unit.clone(),
            site.root,
            &control,
            control.allocator(),
        )?;
        Ok(Self {
            instance,
            site,
            control,
            _state: state,
        })
    }
    pub fn try_new(
        program: Arc<LocalProgram>,
        site: ProgramRootRef,
        runtime: Arc<ExecutionRuntime>,
        task: TaskIdentity,
        memory: Option<QueryMemoryBinding>,
    ) -> ExecutionResult<Self> {
        let state = task_state(runtime, task, memory)?;
        let control = control(&state);
        let unit = program.unit(site.unit).ok_or_else(|| {
            fixture_failure("frame fixture has no actual compiled expression unit")
        })?;
        let instance = CompiledExpressionInstance::try_new(unit.clone(), site.root, &control)?;
        Ok(Self {
            instance,
            site,
            control,
            _state: state,
        })
    }
    pub fn evaluate(&mut self, input: &RecordBatch) -> ExecutionResult<ArrayRef> {
        evaluate_all(&mut self.instance, self.site, input, &self.control)
    }
}

/// The original prepared ScalarV1 and concrete task host, without Frame's
/// strict-NULL pruning. This is a complete-wrapper contract witness, not a
/// production Frame bitmap witness or an alternate expression evaluator.
pub struct RuntimeScalarWrapperForTest {
    instance: ScalarEvaluationInstance,
    control: RuntimeKernelControl,
    _state: Arc<RuntimeState>,
}
impl RuntimeScalarWrapperForTest {
    pub fn try_new(
        program: &LocalProgram,
        site: ProgramRootRef,
        runtime: Arc<ExecutionRuntime>,
        task: TaskIdentity,
        memory: Option<QueryMemoryBinding>,
    ) -> ExecutionResult<Self> {
        Self::build(program, site, runtime, task, memory, false)
    }

    pub fn try_new_with_allocation_host(
        program: &LocalProgram,
        site: ProgramRootRef,
        runtime: Arc<ExecutionRuntime>,
        task: TaskIdentity,
        memory: Option<QueryMemoryBinding>,
    ) -> ExecutionResult<Self> {
        Self::build(program, site, runtime, task, memory, true)
    }

    fn build(
        program: &LocalProgram,
        site: ProgramRootRef,
        runtime: Arc<ExecutionRuntime>,
        task: TaskIdentity,
        memory: Option<QueryMemoryBinding>,
        use_allocation_host: bool,
    ) -> ExecutionResult<Self> {
        let state = task_state(runtime, task, memory)?;
        let control = control(&state);
        let unit = program
            .unit(site.unit)
            .ok_or_else(|| fixture_failure("wrapper fixture has no scalar occurrence"))?;
        let mut selected = None;
        for &occurrence in unit.calls().keys() {
            if let Some(UnitStateTemplate::Scalar { scope, kernel }) =
                state_template(unit, occurrence)
                && scope.root == site.root
                && selected.replace(Arc::clone(kernel)).is_some()
            {
                return Err(fixture_failure(
                    "wrapper fixture requires one exact scalar occurrence",
                ));
            }
        }
        let prepared =
            selected.ok_or_else(|| fixture_failure("wrapper fixture has no scalar occurrence"))?;
        if !use_allocation_host && prepared.invocation_resource_profile().is_none() {
            return Err(fixture_failure(
                "wrapper fixture scalar source is uncovered",
            ));
        }
        let instance = ScalarEvaluationInstance::instantiate_with_allocator(
            prepared,
            if use_allocation_host {
                control.allocator()
            } else {
                None
            },
        )?;
        Ok(Self {
            instance,
            control,
            _state: state,
        })
    }
    pub fn evaluate<'a>(
        &mut self,
        selection: Selection<'a>,
        arguments: &'a [EvaluatedArgument<'a>],
    ) -> Result<SelectedValues<'a>, ScalarCallFailure<Infallible>> {
        call_scalar(
            &mut RuntimeScalarMemoryScope::new(&self.control),
            &mut self.instance,
            selection,
            arguments,
            &self.control,
        )
    }
}

fn fixture_failure(detail: &str) -> crate::runtime::task::ExecutionFailure {
    novarocks_functions::KernelFailure::InvalidProgram(novarocks_functions::KernelDiagnostic::new(
        detail,
    ))
    .into()
}

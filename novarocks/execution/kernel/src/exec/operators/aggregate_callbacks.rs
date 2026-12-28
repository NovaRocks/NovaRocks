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

//! Driver-local expression instances borrowed for one update batch or
//! window row advance. Failure projection stays with the expression owner.
use super::compiled_expression::{RuntimeKernelControl, instances};
use crate::runtime::task::{ExecutionFailure, ExecutionResult};
use arrow::array::ArrayRef;
use novarocks_expression::{CompiledExpressionInstance, RequiredExpressionRowError};
use novarocks_functions::{KernelEvaluationControl, KernelFailure, LambdaBodyBatchBuilder};
use novarocks_local_program::{LocalProgram, ProgramRootRef};
use std::sync::{Arc, Mutex, OnceLock};

#[cfg(any(test, novarocks_dev_controls))]
thread_local! {
    pub(super) static COUNTS: std::cell::Cell<[usize;2]> = const { std::cell::Cell::new([0;2]) };
}

struct Callbacks<'a> {
    control: &'a RuntimeKernelControl,
    sites: &'a [ProgramRootRef],
    bodies: Mutex<&'a mut [CompiledExpressionInstance]>,
    failure: OnceLock<ExecutionFailure>,
}

pub(super) fn with_callbacks<T>(
    program: &Arc<LocalProgram>,
    sites: &[ProgramRootRef],
    control: &RuntimeKernelControl,
    run: impl FnOnce(&dyn KernelEvaluationControl) -> ExecutionResult<T>,
) -> ExecutionResult<T> {
    with_instances(&mut None, program, sites, control, run)
}

/// The caller owns the callback instances across suspensions and partitions.
/// Ordinary grouped aggregation still borrows fresh bodies for one batch.
pub(super) fn with_instances<T>(
    bodies: &mut Option<Vec<CompiledExpressionInstance>>,
    program: &Arc<LocalProgram>,
    sites: &[ProgramRootRef],
    control: &RuntimeKernelControl,
    run: impl FnOnce(&dyn KernelEvaluationControl) -> ExecutionResult<T>,
) -> ExecutionResult<T> {
    if sites.is_empty() {
        return run(control);
    }
    instances(bodies, program, sites, control)?;
    let callbacks = Callbacks {
        control,
        sites,
        bodies: Mutex::new(bodies.as_deref_mut().expect("created callback instances")),
        failure: OnceLock::new(),
    };
    let result = run(&callbacks);
    match callbacks.failure.into_inner() {
        Some(cause) => Err(cause),
        None => result,
    }
}

impl KernelEvaluationControl for Callbacks<'_> {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        self.control.checkpoint(units)
    }
    fn wait(&self, duration: std::time::Duration) -> Result<(), KernelFailure> {
        self.control.wait(duration)
    }
    fn monotonic_host_seconds(&self) -> Result<i64, KernelFailure> {
        self.control.monotonic_host_seconds()
    }
    fn aggregate_callback(
        &self,
        index: usize,
        left: (&ArrayRef, usize),
        right: (&ArrayRef, usize),
    ) -> Result<ArrayRef, KernelFailure> {
        let allocator = self
            .control
            .allocator()
            .expect("runtime expression allocator");
        let mut parameters =
            LambdaBodyBatchBuilder::try_new(&allocator, &[left.0.clone(), right.0.clone()], 1)?;
        parameters.push(0, &[left.1, right.1])?;
        #[cfg(any(test, novarocks_dev_controls))]
        COUNTS.with(|counts| {
            let mut values = counts.get();
            values[index] = values[index].saturating_add(1);
            counts.set(values);
        });
        let mut bodies = self.bodies.lock().unwrap();
        let mut scope = crate::runtime::scalar_memory::RuntimeScalarMemoryScope::new(self.control);
        let result = (|| -> ExecutionResult<_> {
            let output = bodies[index].evaluate_aggregate_callback(
                &parameters.finish(),
                self.control,
                &mut scope,
            )?;
            let (selection, array, errors) = output.into_parts();
            if let Some(error) = errors.into_vec().into_iter().next() {
                return Err(RequiredExpressionRowError::try_new(
                    self.sites[index].root,
                    selection,
                    error,
                )?
                .into());
            }
            Ok(array)
        })();
        result.map_err(|error| {
            self.failure
                .get_or_init(|| self.control.project_required_failure(error));
            KernelFailure::InstanceFailed
        })
    }
}

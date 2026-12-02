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

//! Synchronous metadata construction under the original preparation Work.

use super::task::{ExecutionFailure, ExecutionResult};
use novarocks_execution_contract::task_execution::status::{AbortCause, CancelReason};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PreparationMemoryStop {
    Cancel(CancelReason),
    Abort(AbortCause),
}
impl std::fmt::Display for PreparationMemoryStop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cancel(reason) => write!(f, "preparation observed cancellation: {reason}"),
            Self::Abort(cause) => write!(f, "preparation observed abort: {cause}"),
        }
    }
}
impl std::error::Error for PreparationMemoryStop {}
impl novarocks_failure_types::FailureProjection for PreparationMemoryStop {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureFact::stop_observation(
            crate::runtime::task::ExecutionReason::PreparationStopped.reason(),
        )
    }
}
/// The control author supplies the actual failure, including its original cause.
pub trait SynchronousPreparationControl {
    fn checkpoint(&self) -> ExecutionResult<()>;
}

/// Static SQL/JSON paths keep their actual ordinary allocations alive with
/// the program. The caller installs the original Work scope around compile.
pub fn json_path_preparation_allocator() -> Arc<dyn novarocks_functions::AggregateStateAllocator> {
    super::tracked_state_allocator::json_path_allocation_host()
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PreparationMemoryRefusal {
    Interrupted(ExecutionFailure),
}

impl std::fmt::Display for PreparationMemoryRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Interrupted(stop) => write!(f, "metadata preparation interrupted: {stop}"),
        }
    }
}

impl std::error::Error for PreparationMemoryRefusal {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Interrupted(source) => Some(source),
        }
    }
}

impl novarocks_failure_types::FailureProjection for PreparationMemoryRefusal {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        match self {
            Self::Interrupted(source) => source.failure_fact(),
        }
    }
}

#[derive(Debug)]
pub enum SynchronousPreparationFailure<E> {
    Body(E),
    Host(PreparationMemoryRefusal),
}

/// The native receiver checks the Work limit before publishing the complete
/// preparation result. Construction errors retain priority over a later stop.
pub fn materialize_preparation<T, E>(
    control: &dyn SynchronousPreparationControl,
    body: impl FnOnce() -> Result<T, E>,
) -> Result<T, SynchronousPreparationFailure<E>> {
    let checkpoint = || {
        control.checkpoint().map_err(|stop| {
            SynchronousPreparationFailure::Host(PreparationMemoryRefusal::Interrupted(stop))
        })
    };
    checkpoint()?;
    let value = body().map_err(SynchronousPreparationFailure::Body)?;
    checkpoint()?;
    Ok(value)
}

#[cfg(test)]
mod tests;

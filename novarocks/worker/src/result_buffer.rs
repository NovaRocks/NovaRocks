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
use novarocks_execution::runtime::observable::Observable;
use novarocks_execution::runtime::task::io::{ResultWriteAdmission, ResultWriteCredit};
use novarocks_execution_types::task_execution::identity::TaskIdentity;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, Weak};
#[derive(Copy, Clone, Debug, Eq, Hash, PartialEq)]
pub enum ResultBufferKey {
    Task(TaskIdentity),
}

/// A refusal authored before a reservation mutates the retained budget.
/// Temporary aggregate contention continues to return Blocked.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResultReservationError {
    ProcessLimit {
        requested: usize,
        limit: usize,
    },
    StreamLimit {
        key: ResultBufferKey,
        requested: usize,
        limit: usize,
    },
    WriterFinished,
    WriterAborted,
}
impl std::fmt::Display for ResultReservationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ProcessLimit { requested, limit } => write!(
                f,
                "single result reservation of {requested} bytes exceeds process retained-byte cap {limit}"
            ),
            Self::StreamLimit {
                requested, limit, ..
            } => write!(
                f,
                "single result reservation of {requested} bytes exceeds stream retained-byte cap {limit}"
            ),
            Self::WriterFinished => f.write_str("result buffer session was already finished"),
            Self::WriterAborted => f.write_str("result buffer session was already aborted"),
        }
    }
}
impl std::error::Error for ResultReservationError {}
impl novarocks_execution_types::failure::FailureProjection for ResultReservationError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use crate::failure_reason::WorkerFailureReason as R;
        use novarocks_execution_types::failure::*;
        let (reason, requested, limit, scope) = match self {
            Self::ProcessLimit { requested, limit } => (
                R::ResultProcessReservation,
                *requested,
                *limit,
                Some(ResourceScope::Process),
            ),
            Self::StreamLimit {
                key,
                requested,
                limit,
            } => (
                R::ResultStreamReservation,
                *requested,
                *limit,
                matches!(key, ResultBufferKey::Task(_)).then_some(ResourceScope::Task),
            ),
            Self::WriterFinished => {
                return FailureFact::new(FailureClass::Control, R::ResultWriterFinished.reason());
            }
            Self::WriterAborted => {
                return FailureFact::new(FailureClass::Control, R::ResultWriterAborted.reason());
            }
        };
        FailureFact::new(FailureClass::Resource, reason.reason()).with_resource(ResourceFacts {
            dimension: ResourceDimension::Bytes,
            request_scope: Some(ResourceScope::Request),
            constraint_scope: scope,
            requested: u64::try_from(requested).ok(),
            required_growth: None,
            limit: u64::try_from(limit).ok(),
            live: None,
            committed: None,
        })
    }
}

pub struct ResultRetainedBudget {
    process_byte_cap: usize,
    state: Mutex<ResultRetainedState>,
    writable: Arc<Observable>,
}

#[derive(Default)]
struct ResultRetainedState {
    process_retained_bytes: usize,
    process_only_retained_bytes: usize,
    process_high_water_bytes: usize,
    stream_retained_bytes: HashMap<ResultBufferKey, usize>,
}

impl ResultRetainedBudget {
    #[cfg(test)]
    pub(crate) fn retained_bytes_for_test(&self) -> usize {
        self.state.lock().unwrap().process_retained_bytes
    }

    pub(crate) fn writable_observable(&self) -> Arc<Observable> {
        Arc::clone(&self.writable)
    }

    pub fn new(process_byte_cap: NonZeroUsize) -> Arc<Self> {
        Arc::new(Self {
            process_byte_cap: process_byte_cap.get(),
            state: Mutex::new(ResultRetainedState::default()),
            writable: Arc::new(Observable::new()),
        })
    }

    /// Reserves fixed process-owned producer capacity from the same budget as
    /// retained Task results, without inventing a stream identity or charging
    /// any stream. The caller keeps this credit beside the actual thread-stack
    /// or pool allocation until that allocation exits; shrinking releases only
    /// an unused suffix. Neither reservation nor release creates a stream entry.
    pub fn try_reserve_process(
        self: &Arc<Self>,
        bytes: usize,
    ) -> Result<ResultWriteAdmission, ResultReservationError> {
        if bytes > self.process_byte_cap {
            return Err(ResultReservationError::ProcessLimit {
                requested: bytes,
                limit: self.process_byte_cap,
            });
        }
        {
            let mut state = self.state.lock().expect("result retained budget lock");
            let Some(next_process) = state.process_retained_bytes.checked_add(bytes) else {
                return Ok(ResultWriteAdmission::Blocked);
            };
            let Some(next_process_only) = state.process_only_retained_bytes.checked_add(bytes)
            else {
                return Ok(ResultWriteAdmission::Blocked);
            };
            if next_process > self.process_byte_cap {
                return Ok(ResultWriteAdmission::Blocked);
            }
            state.process_only_retained_bytes = next_process_only;
            state.process_retained_bytes = next_process;
            state.process_high_water_bytes = state.process_high_water_bytes.max(next_process);
        }
        let budget = Arc::downgrade(self);
        Ok(ResultWriteAdmission::Granted(ResultWriteCredit::new(
            bytes,
            move |released| {
                if released == 0 {
                    return;
                }
                let Some(budget) = budget.upgrade() else {
                    return;
                };
                {
                    let mut state = budget.state.lock().expect("result retained budget lock");
                    let next_process_only = state
                        .process_only_retained_bytes
                        .checked_sub(released)
                        .expect("released process-only result bytes were retained");
                    let next_process = state
                        .process_retained_bytes
                        .checked_sub(released)
                        .expect("released process result bytes were retained");
                    state.process_only_retained_bytes = next_process_only;
                    state.process_retained_bytes = next_process;
                }
                budget.writable.notify_observers();
            },
        )))
    }

    /// Reserve retained window space. The allocator accounts for actual storage.
    pub(crate) fn try_reserve(
        self: &Arc<Self>,
        key: ResultBufferKey,
        stream_byte_cap: usize,
        bytes: usize,
    ) -> Result<ResultWriteAdmission, ResultReservationError> {
        if bytes > stream_byte_cap {
            return Err(ResultReservationError::StreamLimit {
                key,
                requested: bytes,
                limit: stream_byte_cap,
            });
        }
        if bytes > self.process_byte_cap {
            return Err(ResultReservationError::ProcessLimit {
                requested: bytes,
                limit: self.process_byte_cap,
            });
        }
        let mut state = self.state.lock().expect("result retained budget lock");
        let stream_retained = state.stream_retained_bytes.get(&key).copied().unwrap_or(0);
        let Some(next_stream) = stream_retained.checked_add(bytes) else {
            return Ok(ResultWriteAdmission::Blocked);
        };
        let Some(next_process) = state.process_retained_bytes.checked_add(bytes) else {
            return Ok(ResultWriteAdmission::Blocked);
        };
        if next_stream > stream_byte_cap || next_process > self.process_byte_cap {
            return Ok(ResultWriteAdmission::Blocked);
        }
        state.stream_retained_bytes.insert(key, next_stream);
        state.process_retained_bytes = next_process;
        state.process_high_water_bytes = state.process_high_water_bytes.max(next_process);
        drop(state);
        Ok(ResultWriteAdmission::Granted(ResultWriteCredit::new(
            bytes,
            Self::stream_credit_release(Arc::downgrade(self), key),
        )))
    }

    /// Requested Box backing of the very same release closure issued below.
    /// Root owners cover their finite issuer shells in the existing fixed grant.
    pub(crate) fn stream_credit_control_backing_bytes(key: ResultBufferKey) -> usize {
        std::mem::size_of_val(&Self::stream_credit_release(Weak::new(), key))
    }

    fn stream_credit_release(
        budget: Weak<Self>,
        key: ResultBufferKey,
    ) -> impl Fn(usize) + Send + Sync + 'static {
        move |released| {
            if released == 0 {
                return;
            }
            let Some(budget) = budget.upgrade() else {
                return;
            };
            {
                let mut state = budget.state.lock().expect("result retained budget lock");
                let stream = state
                    .stream_retained_bytes
                    .get_mut(&key)
                    .expect("result stream reservation exists");
                *stream = stream
                    .checked_sub(released)
                    .expect("released result stream bytes were retained");
                if *stream == 0 {
                    state.stream_retained_bytes.remove(&key);
                }
                state.process_retained_bytes = state
                    .process_retained_bytes
                    .checked_sub(released)
                    .expect("released process result bytes were retained");
            }
            budget.writable.notify_observers();
        }
    }
}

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

use super::{
    MemoryNotification, MemoryWaitHolder, MemoryWaitOwner, MemoryWaitPhase, MemoryWaitRegistration,
    NodeMemory, PoolMemoryWait,
};
use crate::runtime::observable::Observable;
use crate::runtime::task::{ExecutionFailure, ExecutionResult};
use novarocks_memory::{
    CapacityError, MemoryScope, PooledFundingDomain, PooledFundingError, PrepaidMemoryError,
};
use std::sync::{Arc, Mutex, Weak};

/// The original request owns the operation and any unconsumed authorization.
pub trait FundingOperation: Send + 'static {
    type Authorization: Send + 'static;

    fn requested_growth(&self) -> u64;

    fn attempt(&mut self, scope: &MemoryScope) -> Result<Self::Authorization, PooledFundingError>;
}

#[derive(Clone)]
pub enum FundingRequestStatus {
    Continue,
    Waiting(MemoryNotification),
    Ready,
    Withdrawn,
}

impl FundingRequestStatus {
    pub fn is_runnable(&self) -> bool {
        match self {
            Self::Continue | Self::Ready => true,
            Self::Waiting(availability) => availability.is_ready(),
            Self::Withdrawn => false,
        }
    }
}

pub struct NewDomainRequest {
    bytes: u64,
}

impl NewDomainRequest {
    pub fn new(bytes: u64) -> Self {
        Self { bytes }
    }
}

impl FundingOperation for NewDomainRequest {
    type Authorization = PooledFundingDomain;

    fn requested_growth(&self) -> u64 {
        self.bytes
    }

    fn attempt(&mut self, scope: &MemoryScope) -> Result<PooledFundingDomain, PooledFundingError> {
        PooledFundingDomain::open(scope, "KernelBacking", self.bytes)
    }
}

struct RequestState<O: FundingOperation> {
    operation: O,
    status: FundingRequestStatus,
    started: bool,
    registration: Option<MemoryWaitRegistration>,
    pool_wait: Option<PoolMemoryWait>,
    result: Option<ExecutionResult<O::Authorization>>,
}

struct Request<O: FundingOperation> {
    node: Arc<NodeMemory>,
    scope: MemoryScope,
    holder: MemoryWaitHolder,
    ready: Arc<Observable>,
    state: Mutex<RequestState<O>>,
}

/// One original request. On cancellation any grant still held here is refunded.
#[must_use]
pub struct FundingRequest<O: FundingOperation>(Arc<Request<O>>);

impl<O: FundingOperation> FundingRequest<O> {
    pub fn new_pooled(
        node: Arc<NodeMemory>,
        scope: MemoryScope,
        holder: MemoryWaitHolder,
        operation: O,
    ) -> Result<Self, CapacityError> {
        let owns_pool = node
            .pool
            .lock()
            .expect("node memory pool lock")
            .as_ref()
            .is_some_and(|availability| availability.owns(scope.query().pool()));
        if !owns_pool {
            return Err(CapacityError::Invalid {
                detail: "funding request's Task belongs to a different memory pool",
            });
        }
        Ok(Self(Arc::new(Request {
            node,
            scope,
            holder,
            ready: Arc::new(Observable::new()),
            state: Mutex::new(RequestState {
                operation,
                status: FundingRequestStatus::Continue,
                started: false,
                registration: None,
                pool_wait: None,
                result: None,
            }),
        })))
    }

    pub fn advance_pooled(&self) -> FundingRequestStatus {
        self.0.advance(false)
    }

    pub fn take_result(&self) -> Option<ExecutionResult<O::Authorization>> {
        let mut state = self.0.state.lock().expect("original funding request lock");
        let result = state.result.take()?;
        state.status = FundingRequestStatus::Withdrawn;
        Some(result)
    }

    pub fn withdraw(&self) {
        self.0.withdraw();
    }

    pub(crate) fn original_memory(&self) -> &MemoryScope {
        &self.0.scope
    }

    pub(crate) fn belongs_to(&self, node: &Arc<NodeMemory>) -> bool {
        Arc::ptr_eq(&self.0.node, node)
    }

    pub(crate) fn holder(&self) -> MemoryWaitHolder {
        self.0.holder
    }

    pub(crate) fn begin_driver_attempt(&self) -> FundingRequestStatus {
        self.0.advance(true)
    }

    pub(crate) fn driver_handle(&self) -> Weak<dyn DriverFundingRequest> {
        let request: Arc<dyn DriverFundingRequest> = self.0.clone();
        Arc::downgrade(&request)
    }

    pub(crate) fn watch_result(&self) -> MemoryNotification {
        MemoryNotification::new(&self.0.ready)
    }
}

impl<O: FundingOperation> Drop for FundingRequest<O> {
    fn drop(&mut self) {
        self.0.withdraw();
    }
}

pub(crate) trait DriverFundingRequest: Send + Sync {
    fn status(&self) -> FundingRequestStatus;
    fn advance_outside(&self);
    fn holder(&self) -> MemoryWaitHolder;
    fn withdraw(&self);
}

impl<O: FundingOperation> DriverFundingRequest for Request<O> {
    fn status(&self) -> FundingRequestStatus {
        self.state
            .lock()
            .expect("original funding request lock")
            .observed_status()
    }

    fn advance_outside(&self) {
        self.advance(false);
    }

    fn holder(&self) -> MemoryWaitHolder {
        self.holder
    }

    fn withdraw(&self) {
        let result = {
            let mut state = self.state.lock().expect("original funding request lock");
            if matches!(state.status, FundingRequestStatus::Withdrawn) {
                return;
            }
            state.registration = None;
            state.pool_wait = None;
            state.status = FundingRequestStatus::Withdrawn;
            state.result.take()
        };
        drop(result);
        self.ready.notify_observers();
    }
}

impl<O: FundingOperation> Request<O> {
    fn advance(&self, only_first: bool) -> FundingRequestStatus {
        let mut state = self.state.lock().expect("original funding request lock");
        let observed = state.observed_status();
        if (state.started && only_first)
            || !observed.is_runnable()
            || matches!(observed, FundingRequestStatus::Ready)
        {
            return observed;
        }
        state.started = true;
        let wait = self
            .node
            .watch_pool_decrease()
            .expect("the original request already validated the installed pool");
        match state.operation.attempt(&self.scope) {
            Ok(authorization) => state.set_ready(Ok(authorization)),
            Err(PooledFundingError::Credit(PrepaidMemoryError::PoolFull)) => {
                state.register(
                    self,
                    MemoryWaitPhase::Pool {
                        decrease_version: wait.decrease_version(),
                    },
                );
                state.status = FundingRequestStatus::Waiting(wait.notification());
                state.pool_wait = Some(wait);
            }
            Err(cause) => state.set_ready(Err(ExecutionFailure::pooled_memory_refusal(
                &self.scope,
                cause,
            ))),
        }
        let status = state.observed_status();
        drop(state);
        if matches!(status, FundingRequestStatus::Ready) {
            self.ready.notify_observers();
        }
        status
    }
}

impl<O: FundingOperation> RequestState<O> {
    fn observed_status(&self) -> FundingRequestStatus {
        if matches!(self.status, FundingRequestStatus::Waiting(_))
            && self
                .pool_wait
                .as_ref()
                .is_some_and(PoolMemoryWait::has_decreased)
        {
            FundingRequestStatus::Continue
        } else {
            self.status.clone()
        }
    }

    fn set_ready(&mut self, result: ExecutionResult<O::Authorization>) {
        self.result = Some(result);
        self.registration = None;
        self.pool_wait = None;
        self.status = FundingRequestStatus::Ready;
    }

    fn register(&mut self, request: &Request<O>, phase: MemoryWaitPhase) {
        match &mut self.registration {
            Some(registration) => registration.update(phase),
            None => {
                self.registration = Some(request.node.register_memory_wait(
                    MemoryWaitOwner::Query(request.scope.query().id()),
                    request.holder,
                    Some(self.operation.requested_growth()),
                    phase,
                ));
            }
        }
    }
}

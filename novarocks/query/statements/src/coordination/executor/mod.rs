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

//! Concrete application executors. The FE carrier invokes their methods and
//! owns the original work exit; executors return passive results only.

use std::sync::Arc;

/// An action either finished on the writer or owns work to be joined.
/// Creating a waiting step may already have handed off an End or signalled stop.
#[must_use]
pub enum ExecutorStep<'a, T> {
    Done(T),
    Wait(crate::api::LogicalFuture<'a, T>),
}

impl<T> ExecutorStep<'_, T> {
    async fn finish(self) -> T {
        match self {
            Self::Done(fact) => fact,
            Self::Wait(work) => work.await,
        }
    }
}

/// All application owners for one installed logical execution. The carrier
/// retains this exact set through cleanup; no process-global executor registry.
#[derive(Clone)]
pub struct LogicalExecutors {
    pub memory: Option<super::MemoryConclusion>,
    pub backend: Arc<BackendExecutor>,
    pub relay: Arc<RelayExecutor>,
    pub consumer: Arc<ConsumerExecutor>,
    pub cancel: Arc<CancelObserver>,
    pub governance: Arc<GovernanceExecutor>,
}

pub(crate) mod backend;
pub(crate) mod cancel;
pub(crate) mod consumer;
pub(crate) mod governance;

pub use backend::{
    BackendCleanupActive, BackendCleanupInventory, BackendCleanupPreparation, BackendExecutor,
    LogicalOwnerFailureObserver, OriginalTailJoinObligation, OriginalTailKind,
    OriginalTailWorkObligation,
};
pub use cancel::CancelObserver;
pub use consumer::{ConsumerExecutor, ConsumerObservationPort};
pub use governance::{
    GovernanceExecutor, GovernanceInstallRefusal, GovernanceObligationSnapshot,
    GovernanceObligationState, GovernanceOwnerState,
};

pub(crate) mod relay;
pub use relay::RelayExecutor;

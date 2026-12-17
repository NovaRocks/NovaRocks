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

//! Coordinator custody after a query stops waiting. Only the join or the
//! original cleanup future can supply evidence of physical exit.

use crate::rpc::data_runtime::CoordinatorDataRuntime;
use futures::FutureExt;
use novarocks_execution::runtime::termination::{
    DetachReason, DetachedWork, Termination, WorkKind,
};
use novarocks_query::reclaim::{DetachedQuery, QueryReclaimer, QueryWorkKind, RemainingQueryWork};
use std::{
    mem::ManuallyDrop,
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex},
};

#[derive(Default)]
struct Retained(Mutex<Vec<ManuallyDrop<Box<dyn Send>>>>);

impl Retained {
    fn hold(&self, original: Box<dyn Send>) {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(ManuallyDrop::new(original));
    }
}

pub(crate) struct QueryReaper {
    runtime: CoordinatorDataRuntime,
    termination: Termination,
    retained: Arc<Retained>,
}

impl QueryReaper {
    pub(crate) fn new(runtime: CoordinatorDataRuntime, termination: Termination) -> Self {
        Self {
            runtime,
            termination,
            retained: Arc::default(),
        }
    }

    fn observe(&self, query: DetachedQuery, reason: DetachReason) -> DetachedWork {
        let kind = match query.kind {
            QueryWorkKind::Statement => WorkKind::Statement,
            QueryWorkKind::Publication => WorkKind::Publication,
            QueryWorkKind::ArtifactCleanup => WorkKind::ArtifactCleanup,
            QueryWorkKind::SuccessResidual => WorkKind::SuccessResidual,
            QueryWorkKind::LogicalCleanup => WorkKind::LogicalCleanup,
            QueryWorkKind::InternalCompute => WorkKind::InternalCompute,
            QueryWorkKind::Blocking => WorkKind::Blocking,
        };
        self.termination.detach(
            query.query_id,
            kind,
            reason,
            query.waited,
            Some(&format!("{:?}", query.effects)),
        )
    }
}

/// Covers refusal during registration, runtime shutdown and a panic while
/// polling cleanup. None of these signals is evidence of a completed join.
struct Cleanup {
    work: Option<RemainingQueryWork>,
    retained: Arc<Retained>,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        if let Some(work) = self.work.take() {
            self.retained.hold(Box::new(work));
        }
    }
}

impl Cleanup {
    async fn run(mut self, detached: DetachedWork) {
        let work = self.work.as_mut().expect("original cleanup");
        match AssertUnwindSafe(work).catch_unwind().await {
            Ok(Ok(outcome)) => {
                drop(self.work.take());
                detached.exited(outcome);
            }
            Ok(Err(original)) => {
                self.retained.hold(original);
                drop(self.work.take());
            }
            Err(payload) => {
                tracing::warn!("Detached query cleanup panicked before confirming exit");
                self.retained.hold(payload);
            }
        }
    }
}

impl QueryReclaimer for QueryReaper {
    fn continue_cleanup(&self, query: DetachedQuery, work: RemainingQueryWork) {
        let cleanup = Cleanup {
            work: Some(work),
            retained: self.retained.clone(),
        };
        let detached = self.observe(query, DetachReason::Deadline);
        // This is a service observer. The original query Join and all Work
        // obligations stay inside Cleanup, including on immediate refusal.
        drop(self.runtime.spawn(cleanup.run(detached)));
    }

    fn retain(&self, query: DetachedQuery, original: Box<dyn Send>) {
        self.retained.hold(original);
        let _observation = self.observe(query, DetachReason::UnprovenExit);
    }
}

#[cfg(test)]
mod tests;

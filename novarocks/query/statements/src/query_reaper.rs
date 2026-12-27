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

use crate::reclaim::{DetachedQuery, QueryReclaimer, QueryWorkKind, RemainingQueryWork};
use futures::FutureExt;
use novarocks_coordination::runtime::ports::Cleanup as CleanupPort;
use novarocks_coordination_runtime::{CoordinationExecutor, JobExecutor, JobScope};
use novarocks_execution::runtime::termination::{
    DetachReason, DetachedWork, Termination, WorkKind,
};
use parking_lot::Mutex;
use std::{mem::ManuallyDrop, panic::AssertUnwindSafe, sync::Arc, time::Instant};
use tokio::{
    sync::mpsc,
    task::{JoinError, JoinHandle},
};

#[derive(Default)]
struct Retained {
    originals: Mutex<Vec<ManuallyDrop<Box<dyn Send>>>>,
    #[cfg(any(test, feature = "test-support"))]
    receipts: Mutex<Vec<(tokio::runtime::Id, Arc<str>, &'static str)>>,
}

impl Retained {
    fn hold(&self, original: Box<dyn Send>) {
        self.originals.lock().push(ManuallyDrop::new(original));
    }
}

struct Observation {
    query_id: Arc<str>,
    kind: QueryWorkKind,
    detached: Option<DetachedWork>,
}

enum Request {
    Observe(Observation, Cleanup),
    Drain(Instant),
}

enum Exit {
    Confirmed(&'static str),
    Unproven,
    PollFailed,
}

pub struct QueryReaper {
    pub data: JobExecutor,
    requests: mpsc::UnboundedSender<Request>,
    root: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    termination: Termination,
    retained: Arc<Retained>,
}

fn corrupt() -> ! {
    novarocks_process_stop::stop(
        novarocks_process_stop::Category::SharedCorruption,
        "query_reaper",
        "query cleanup supervisor failed",
    )
}

impl QueryReaper {
    #[cfg(any(test, feature = "test-support"))]
    pub fn retained_count(&self) -> usize {
        self.retained.originals.lock().len()
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn cleanup_finished(&self) -> bool {
        self.retained
            .receipts
            .lock()
            .iter()
            .any(|(_, _, result)| *result == "logical_cleanup_finished")
    }

    pub fn new(
        runtime: tokio::runtime::Handle,
        termination: Termination,
        coordination: &CoordinationExecutor,
    ) -> Self {
        let data = JobExecutor::data(runtime);
        let retained = Arc::new(Retained::default());
        let (requests, incoming) = mpsc::unbounded_channel();
        let service = supervise(incoming, data.clone(), retained.clone());
        let root = coordination.spawn_supervisor(async move {
            if AssertUnwindSafe(service).catch_unwind().await.is_err() {
                corrupt();
            }
        });
        Self {
            data,
            requests,
            root: tokio::sync::Mutex::new(Some(root)),
            termination,
            retained,
        }
    }

    // Existing observers can still hand off their own cleanup while draining.
    // A timeout leaves the same service and original join installed.
    pub async fn shutdown_until(&self, deadline: Instant) -> bool {
        let Ok(mut root) = tokio::time::timeout_at(deadline.into(), self.root.lock()).await else {
            return false;
        };
        let Some(join) = root.as_mut() else {
            return true;
        };
        let _ = self.requests.send(Request::Drain(deadline));
        match tokio::time::timeout_at(deadline.into(), join).await {
            Err(_) => false,
            Ok(Err(_)) => corrupt(),
            Ok(Ok(())) => {
                *root = None;
                true
            }
        }
    }

    pub fn monitor(
        &self,
        query_id: Arc<str>,
        kind: QueryWorkKind,
        work: impl Future<Output = ()> + Send + 'static,
    ) {
        self.submit(
            Observation {
                query_id,
                kind,
                detached: None,
            },
            Box::pin(async move {
                work.await;
                Ok("observed")
            }),
        );
    }

    fn submit(&self, observation: Observation, work: RemainingQueryWork) {
        let cleanup = Cleanup {
            work: Some(work),
            retained: self.retained.clone(),
        };
        // A closed receiver drops the envelope synchronously into custody.
        let _ = self.requests.send(Request::Observe(observation, cleanup));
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
    async fn run(mut self) -> Exit {
        let work = self.work.as_mut().expect("original cleanup");
        match AssertUnwindSafe(work).catch_unwind().await {
            Ok(Ok(outcome)) => {
                drop(self.work.take());
                Exit::Confirmed(outcome)
            }
            Ok(Err(original)) => {
                self.retained.hold(original);
                drop(self.work.take());
                Exit::Unproven
            }
            Err(payload) => {
                self.retained.hold(payload);
                Exit::PollFailed
            }
        }
    }
}

async fn supervise(
    mut incoming: mpsc::UnboundedReceiver<Request>,
    data: JobExecutor,
    retained: Arc<Retained>,
) {
    let custody = retained.clone();
    let mut jobs = JobScope::new(move |original| custody.hold(Box::new(original)));
    let mut drain: Option<Instant> = None;
    let mut closed = false;
    loop {
        if jobs.is_empty() {
            if closed {
                break;
            }
            if drain.is_some() && incoming.is_empty() {
                incoming.close();
            }
        }
        tokio::select! {
            request = incoming.recv(), if !closed => match request {
                Some(Request::Observe(identity, cleanup)) => {
                    // The set stays open until the last potential producer has retired.
                    if jobs.spawn(&data, identity, cleanup.run()).is_err() { corrupt(); }
                }
                Some(Request::Drain(deadline)) => drain = Some(drain.map_or(deadline, |old| old.min(deadline))),
                None => {
                    closed = true;
                    jobs.close(drain.unwrap_or_else(Instant::now).into());
                }
            },
            result = jobs.next(), if !jobs.is_empty() => {
                let (identity, result) = result.expect("nonempty observation set");
                record(&retained, identity, result);
            }
        }
    }
}

fn record(retained: &Retained, identity: Observation, result: Result<Exit, JoinError>) {
    let Observation {
        query_id,
        kind,
        detached,
    } = identity;
    #[cfg(any(test, feature = "test-support"))]
    retained.receipts.lock().push((
        tokio::runtime::Handle::current().id(),
        query_id.clone(),
        match &result {
            Ok(Exit::Confirmed(outcome)) => outcome,
            Ok(Exit::Unproven) => "unproven",
            Ok(Exit::PollFailed) => "poll_failed",
            Err(error) if error.is_panic() => "panic",
            Err(_) => "cancelled",
        },
    ));
    match result {
        Ok(Exit::Confirmed(outcome)) => {
            if let Some(detached) = detached {
                detached.exited(outcome);
            }
        }
        Ok(Exit::PollFailed) => {
            tracing::warn!(%query_id, ?kind, "Query cleanup panicked before confirming exit")
        }
        Ok(Exit::Unproven) => {
            tracing::warn!(%query_id, ?kind, "Query cleanup retained unproven work")
        }
        Err(error) if error.is_panic() => {
            retained.hold(error.into_panic());
            tracing::warn!(%query_id, ?kind, "Query observer panicked");
        }
        Err(_) => tracing::warn!(%query_id, ?kind, "Query observer cancelled"),
    }
}

impl QueryReclaimer for QueryReaper {
    fn continue_cleanup(&self, query: DetachedQuery, work: RemainingQueryWork) {
        let query_id = query.query_id.clone();
        let kind = query.kind;
        let detached = Some(self.observe(query, DetachReason::Deadline));
        self.submit(
            Observation {
                query_id,
                kind,
                detached,
            },
            work,
        );
    }

    fn hold(&self, query: DetachedQuery, original: Box<dyn Send>) {
        self.retained.hold(Box::new((query, original)));
    }

    fn retain(&self, query: DetachedQuery, original: Box<dyn Send>) {
        self.retained.hold(original);
        let _observation = self.observe(query, DetachReason::UnprovenExit);
    }
}

impl CleanupPort for QueryReaper {
    fn data(&self) -> novarocks_coordination_runtime::JobExecutor {
        self.data.clone()
    }
    fn monitor_cleanup(&self, query: Arc<str>, work: impl Future<Output = ()> + Send + 'static) {
        self.monitor(query, QueryWorkKind::LogicalCleanup, work);
    }
}

#[cfg(test)]
mod tests;

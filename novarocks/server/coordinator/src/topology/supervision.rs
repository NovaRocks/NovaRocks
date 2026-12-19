// SPDX-License-Identifier: Apache-2.0

//! Membership has irreplaceable original bindings. The two read loops can
//! restart independently from the latest targets after one observation period.

use super::*;
use futures::{FutureExt, future::BoxFuture};
use novarocks_coordination_runtime::{JobExecutor, JobScope};
use novarocks_process_stop::{Category, stop};
use novarocks_rpc_codec::catalog_manifest::{
    CatalogManifestPageRequest, CatalogManifestPageResponse,
};
use std::panic::AssertUnwindSafe;

#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
pub(super) enum Service {
    Membership,
    Heartbeat,
    Manifest,
}

pub(super) async fn sleep_until(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at.into()).await,
        None => std::future::pending().await,
    }
}

impl CoordinatorNodeManager {
    pub(super) fn start<Fetch, Read>(
        self: &Arc<Self>,
        coordination: &CoordinationExecutor,
        limits: catalog_manifest::CatalogManifestFetchLimits,
        fetch: Fetch,
    ) where
        Fetch: Fn(RuntimeEndpoint, CatalogManifestPageRequest, Instant) -> Read
            + Clone
            + Send
            + Sync
            + 'static,
        Read: Future<Output = Result<CatalogManifestPageResponse, String>> + Send + 'static,
    {
        let (events, incoming) = mpsc::unbounded_channel();
        assert!(self.events.set(events).is_ok(), "one membership service");
        let member = self.clone();
        let readers = self.clone();
        let executor = coordination.jobs().clone();
        let owner = self.clone();
        let join = coordination.spawn_supervisor(async move {
            let writer = async move { Membership::new(&member).run(incoming).await };
            let task = owner.supervise(executor, writer, move |service, instance| {
                let manager = readers.clone();
                let fetch = fetch.clone();
                Box::pin(async move {
                    match service {
                        Service::Heartbeat => manager.run_heartbeats(instance).await,
                        Service::Manifest => {
                            manager
                                .run_catalog_manifest_collector(instance, limits, fetch)
                                .await
                        }
                        Service::Membership => unreachable!("only reads can restart"),
                    }
                })
            });
            if AssertUnwindSafe(task).catch_unwind().await.is_err() {
                stop(
                    Category::SharedCorruption,
                    "membership_supervisor",
                    "membership supervision failed",
                );
            }
        });
        *self.root.try_lock().expect("exclusive startup") = Some(join);
    }

    pub(super) fn report(&self, event: Event) -> bool {
        self.events
            .get()
            .expect("membership installed")
            .send(event)
            .is_ok()
    }

    pub(crate) fn request_stop(&self, deadline: Instant) {
        self.stop
            .send_modify(|at| *at = Some(at.map_or(deadline, |previous| previous.min(deadline))));
    }

    pub(crate) async fn shutdown_until(&self, deadline: Instant) -> Result<(), String> {
        self.request_stop(deadline);
        let deadline = self.stop.borrow().expect("stop requested");
        let pending =
            || "coordinator membership did not stop before the shared shutdown deadline".to_owned();
        let mut root = tokio::time::timeout_at(deadline.into(), self.root.lock())
            .await
            .map_err(|_| pending())?;
        let Some(join) = root.as_mut() else {
            return Ok(());
        };
        let result = tokio::time::timeout_at(deadline.into(), join)
            .await
            .map_err(|_| pending())?;
        root.take();
        result.map_err(|error| format!("coordinator membership supervisor stopped: {error}"))
    }

    async fn supervise(
        &self,
        executor: JobExecutor,
        member: impl Future<Output = ()> + Send + 'static,
        reader: impl Fn(Service, u64) -> BoxFuture<'static, ()> + Send + Sync + 'static,
    ) {
        let custody = self.retained.clone();
        let mut jobs = JobScope::new(move |original| {
            let _ = custody.set(original);
        });
        let mut stopping = self.stop.subscribe();
        let mut generation = 0u64;
        let mut restart = BTreeMap::new();
        let spawn = |jobs: &mut JobScope<Service, ()>, service, task: BoxFuture<'static, ()>| {
            let token = jobs.stop_token();
            assert!(
                jobs.spawn(&executor, service, async move {
                    tokio::select! {
                        biased;
                        _ = token.stopped() => {},
                        _ = task => {},
                    }
                })
                .is_ok(),
                "open membership scope"
            );
        };
        spawn(&mut jobs, Service::Membership, Box::pin(member));
        let now = Clock::now().into_std();
        for service in [Service::Heartbeat, Service::Manifest] {
            restart.insert(service, now);
        }
        let deadline = loop {
            let next = restart
                .iter()
                .min_by_key(|(_, at)| **at)
                .map(|(&service, &at)| (service, at));
            tokio::select! {
                biased;
                result = stopping.wait_for(Option::is_some) => {
                    break result.expect("role retains stop sender").expect("stop requested");
                }
                Some((service, result)) = jobs.next() => {
                    if service == Service::Membership {
                        stop(Category::SharedCorruption, "coordinator_membership", "membership writer exited unexpectedly");
                    }
                    let at = Clock::now().into_std() + self.heartbeat_interval;
                    tracing::warn!(?service, ?result, ?at, "Coordinator read loop exited, waiting to restart");
                    restart.insert(service, at);
                }
                _ = sleep_until(next.map(|(_, at)| at)) => {
                    if let Some(at) = *self.stop.borrow() { break at; }
                    let (service, _) = next.expect("scheduled restart");
                    restart.remove(&service);
                    generation = generation.checked_add(1).expect("membership reader identity space");
                    // This message precedes every report by the replacement,
                    // including when a worker polls the new job immediately.
                    if self.report(Event::Started(service, generation)) {
                        spawn(&mut jobs, service, reader(service, generation));
                    }
                }
            }
        };
        jobs.close(deadline.into());
        while let Some((service, result)) = jobs.next().await {
            if let Err(error) = result {
                if service == Service::Membership && error.is_panic() {
                    stop(
                        Category::SharedCorruption,
                        "coordinator_membership",
                        "membership writer panicked during shutdown",
                    );
                }
                tracing::warn!(?service, %error, "Coordinator membership job failed during shutdown");
            }
        }
    }
}

#[cfg(test)]
mod tests;

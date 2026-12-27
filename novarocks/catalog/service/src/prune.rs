// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License.

//! FE-owned periodic delivery of complete catalog reachability snapshots.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::BoxFuture;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_connector_types::CatalogHandle;
use novarocks_execution_types::RuntimeEndpoint;
use std::collections::BTreeSet;
use tokio::sync::Notify;
use tokio::task::JoinSet;

use crate::CatalogApplicationService;
use novarocks_coordination::WorkerTopologyService;

pub enum PruneOutcome {
    Accepted,
    Rejected { safe_detail: String },
}

/// One complete snapshot is prepared once, before consulting the live topology.
pub type SendPrune = Arc<
    dyn Fn(RuntimeEndpoint, WorkerProcessId, Duration) -> Result<PruneOutcome, String>
        + Send
        + Sync,
>;

pub trait PruneTransport: Send + Sync + 'static {
    fn prepare(&self, reachable: BTreeSet<CatalogHandle>) -> Result<SendPrune, String>;
    fn spawn(&self, work: BoxFuture<'static, ()>) -> tokio::task::JoinHandle<()>;
}

#[derive(Clone, Debug)]
pub struct CatalogPruneConfig {
    pub interval: Duration,
    pub rpc_timeout: Duration,
    pub max_inflight: usize,
}

impl CatalogPruneConfig {
    pub fn try_new(
        interval: Duration,
        rpc_timeout: Duration,
        max_inflight: usize,
    ) -> Result<Self, String> {
        if interval.is_zero() || rpc_timeout.is_zero() || max_inflight == 0 {
            return Err("catalog prune configuration contains a zero bound".to_string());
        }
        Ok(Self {
            interval,
            rpc_timeout,
            max_inflight,
        })
    }
}

/// A best-effort worker: no failed or late prune changes query correctness.
pub struct CoordinatorCatalogPruneService {
    catalogs: Arc<CatalogApplicationService>,
    topology: WorkerTopologyService,
    transport: Arc<dyn PruneTransport>,
    config: CatalogPruneConfig,
    stopping: AtomicBool,
    wake: Notify,
    worker: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl CoordinatorCatalogPruneService {
    pub fn new(
        catalogs: Arc<CatalogApplicationService>,
        topology: WorkerTopologyService,
        transport: Arc<dyn PruneTransport>,
        config: CatalogPruneConfig,
    ) -> Arc<Self> {
        Arc::new(Self {
            catalogs,
            topology,
            transport,
            config,
            stopping: AtomicBool::new(false),
            wake: Notify::new(),
            worker: Mutex::new(None),
        })
    }

    pub fn start(self: &Arc<Self>) -> Result<(), String> {
        let mut worker = self
            .worker
            .lock()
            .map_err(|_| "catalog prune worker lock is poisoned")?;
        if worker.is_some() {
            return Err("catalog prune worker is already running".to_string());
        }
        self.stopping.store(false, Ordering::Release);
        let service = Arc::clone(self);
        *worker = Some(self.transport.spawn(Box::pin(async move {
            service.run().await;
        })));
        Ok(())
    }

    pub async fn shutdown(&self, timeout: Duration) {
        self.request_stop_for_process_exit();
        let handle = self.worker.lock().ok().and_then(|mut worker| worker.take());
        if let Some(mut handle) = handle
            && tokio::time::timeout(timeout, &mut handle).await.is_err()
        {
            handle.abort();
            let _ = handle.await;
        }
    }

    /// Wakes a sleeping best-effort worker when the enclosing role has
    /// committed to process exit. Joining remains owned by bounded shutdown.
    pub fn request_stop_for_process_exit(&self) {
        self.stopping.store(true, Ordering::Release);
        self.wake.notify_one();
    }

    async fn run(&self) {
        while !self.stopping.load(Ordering::Acquire) {
            self.dispatch_once().await;
            tokio::select! {
                () = tokio::time::sleep(self.config.interval) => {}
                () = self.wake.notified() => {}
            }
        }
    }

    async fn dispatch_once(&self) {
        let Some(reachable) = self.catalogs.reachable_catalog_handles() else {
            tracing::debug!(
                "catalog prune skipped because no complete desired-state snapshot is available"
            );
            return;
        };
        let request = match self.transport.prepare(reachable) {
            Ok(request) => request,
            Err(error) => {
                tracing::warn!(%error, "catalog prune snapshot is invalid; skipping round");
                return;
            }
        };
        let targets = match self.topology.snapshot() {
            Ok(snapshot) => snapshot.targets().to_vec(),
            Err(error) => {
                tracing::debug!(%error, "catalog prune skipped because backend topology is unavailable");
                return;
            }
        };
        let mut pending = targets.into_iter();
        let mut workers = JoinSet::new();
        loop {
            while workers.len() < self.config.max_inflight {
                let Some(target) = pending.next() else {
                    break;
                };
                let endpoint = match target.endpoint() {
                    Ok(endpoint) => endpoint,
                    Err(error) => {
                        tracing::warn!(%error, backend = target.worker_index(), "catalog prune skipped invalid backend endpoint");
                        continue;
                    }
                };
                let process_id = match target.process_id() {
                    Ok(process_id) => process_id,
                    Err(error) => {
                        tracing::warn!(%error, backend = target.worker_index(), "catalog prune skipped invalid backend process");
                        continue;
                    }
                };
                let request = request.clone();
                let timeout = self.config.rpc_timeout;
                workers.spawn_blocking(move || {
                    (
                        target.worker_index(),
                        request(endpoint, process_id, timeout),
                    )
                });
            }
            let Some(result) = workers.join_next().await else {
                break;
            };
            match result {
                Ok((backend, Ok(PruneOutcome::Accepted))) => {
                    tracing::debug!(backend, "catalog prune accepted")
                }
                Ok((backend, Ok(PruneOutcome::Rejected { safe_detail }))) => {
                    tracing::warn!(backend, %safe_detail, "catalog prune rejected")
                }
                Ok((backend, Err(error))) => {
                    tracing::debug!(backend, %error, "catalog prune delivery failed")
                }
                Err(error) => tracing::warn!(%error, "catalog prune worker failed"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::CatalogPruneConfig;

    #[test]
    fn configuration_rejects_zero_safety_bounds() {
        assert!(CatalogPruneConfig::try_new(Duration::ZERO, Duration::from_secs(1), 1).is_err());
        assert!(CatalogPruneConfig::try_new(Duration::from_secs(1), Duration::ZERO, 1).is_err());
        assert!(
            CatalogPruneConfig::try_new(Duration::from_secs(1), Duration::from_secs(1), 0).is_err()
        );
    }
}

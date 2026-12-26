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

//! The role owns the only supervisor join. Peer requests and observations
//! run on the original Worker data runtime.

use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::time::Instant;

use novarocks_coordination_runtime::{CoordinationExecutor, JobExecutor, JobScope};
use novarocks_resource_api::stop::{StopSource, StopToken};
use tokio::sync::mpsc;

use super::{
    AttributedFuture, ClientPeer, ExchangeGrantClients, FailureClass, FailureFact, Weak,
    corrupted_watch_table, exchange_failure, run_client,
};

#[derive(Clone)]
pub struct ExchangeGrantLauncher {
    starts: mpsc::UnboundedSender<Subscription>,
    stop: StopSource,
}

pub struct ExchangeGrantSupervisor {
    launcher: ExchangeGrantLauncher,
    join: Option<tokio::task::JoinHandle<()>>,
}

struct Subscription {
    clients: Weak<ExchangeGrantClients>,
    peer: Arc<ClientPeer>,
}

fn lost_subscription() -> FailureFact {
    exchange_failure(FailureClass::Invariant, 467)
}

impl ExchangeGrantLauncher {
    pub(super) fn admission(&self) -> Result<StopSource, FailureFact> {
        if self.stop.is_stopped() {
            return Err(lost_subscription());
        }
        Ok(self.stop.child())
    }

    pub(super) fn submit(
        &self,
        clients: &Arc<ExchangeGrantClients>,
        peer: Arc<ClientPeer>,
    ) -> Result<(), FailureFact> {
        let request = Subscription {
            clients: Arc::downgrade(clients),
            peer,
        };
        if let Err(refused) = self.starts.send(request) {
            refused.0.retire();
            return Err(lost_subscription());
        }
        Ok(())
    }
}

impl Subscription {
    fn start(self, jobs: &mut JobScope<Self, ()>) {
        let Some(clients) = self.clients.upgrade() else {
            return;
        };
        if self.peer.stop.is_stopped() {
            self.retire();
            return;
        }
        let runtime = clients.runtime.clone();
        let executor = JobExecutor::data(runtime.handle().clone());
        let timeout = clients.timeout;
        let generations = clients.generations.clone();
        let peer = self.peer.clone();
        let owner = runtime.transport_memory_observation().cloned();
        let run = move || run_client(runtime, timeout, generations, peer);
        let start = || {
            jobs.spawn(&executor, self, async move {
                match owner {
                    Some(owner) => AttributedFuture::new_service(owner, run).await,
                    None => run().await,
                }
            })
        };
        let started = match clients.runtime.transport_memory_observation() {
            Some(owner) => owner.run_service(start),
            None => start(),
        };
        if let Err((refused, _)) = started {
            refused.retire();
        }
    }

    fn retire(self) {
        let Some(clients) = self.clients.upgrade() else {
            return;
        };
        let retire = || {
            let waiting = {
                let mut peers = clients
                    .peers
                    .lock()
                    .unwrap_or_else(|_| corrupted_watch_table());
                let receiver = self.peer.pair.receiver;
                if !peers
                    .get(&receiver)
                    .is_some_and(|active| Arc::ptr_eq(active, &self.peer))
                {
                    return;
                }
                peers.remove(&receiver);
                let mut watches = self
                    .peer
                    .watches
                    .lock()
                    .unwrap_or_else(|_| corrupted_watch_table());
                std::mem::take(&mut watches.entries)
            };
            self.peer.stop.request_stop();
            // Normal refusals were delivered by the protocol. Anything still
            // waiting here lost this instance, even on an early normal return.
            for watch in waiting.into_values() {
                if watch.refused.is_none() {
                    watch.wake.fail(lost_subscription());
                }
            }
        };
        match clients.runtime.transport_memory_observation() {
            Some(owner) => owner.run_service(retire),
            None => retire(),
        }
    }

    fn collect(self, result: Result<(), tokio::task::JoinError>) {
        if let Err(error) = result {
            tracing::warn!(%error, receiver = ?self.peer.pair.receiver, "exchange grant subscription failed");
            if let Ok(payload) = error.try_into_panic()
                && let Err(next) =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(payload)))
            {
                std::mem::forget(next);
            }
        }
        self.retire();
    }
}

fn corrupted_root() -> ! {
    novarocks_process_stop::stop(
        novarocks_process_stop::Category::SharedCorruption,
        "exchange_grant_supervisor",
        "lost shared Worker subscription supervisor",
    )
}

struct SupervisorGuard(StopToken);

impl Drop for SupervisorGuard {
    fn drop(&mut self) {
        if std::thread::panicking() || !self.0.is_stopped() {
            corrupted_root();
        }
    }
}

async fn supervise(mut starts: mpsc::UnboundedReceiver<Subscription>, guard: SupervisorGuard) {
    let mut jobs: JobScope<Subscription, ()> = JobScope::new(|_| corrupted_root());
    let stopped = guard.0.stopped();
    tokio::pin!(stopped);
    loop {
        tokio::select! {
            biased;
            _ = &mut stopped => break,
            Some((original, result)) = jobs.next(), if !jobs.is_empty() => original.collect(result),
            request = starts.recv() => match request {
                Some(request) => request.start(&mut jobs),
                None => break,
            },
        }
    }
    starts.close();
    while let Some(request) = starts.recv().await {
        request.retire();
    }
    // All peer tokens are children of this root's stop source. No child
    // needs a second cancellation or another per-job deadline.
    while let Some((original, result)) = jobs.next().await {
        original.collect(result);
    }
}

struct JoinWake(std::thread::Thread);

impl Wake for JoinWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

impl ExchangeGrantSupervisor {
    pub fn start(coordination: &CoordinationExecutor) -> Self {
        let (starts, receiver) = mpsc::unbounded_channel();
        let stop = StopSource::new();
        let join = coordination.spawn_supervisor(supervise(receiver, SupervisorGuard(stop.view())));
        Self {
            launcher: ExchangeGrantLauncher { starts, stop },
            join: Some(join),
        }
    }

    pub fn launcher(&self) -> ExchangeGrantLauncher {
        self.launcher.clone()
    }

    pub fn request_stop(&self) {
        self.launcher.stop.request_stop();
    }

    /// The blocking role owner retains the original join if its deadline wins.
    pub fn shutdown_before(&mut self, deadline: Option<Instant>) -> Option<()> {
        self.request_stop();
        let Some(join) = &mut self.join else {
            return Some(());
        };
        let waker = Waker::from(Arc::new(JoinWake(std::thread::current())));
        let mut context = Context::from_waker(&waker);
        loop {
            if let Poll::Ready(result) = std::pin::Pin::new(&mut *join).poll(&mut context) {
                if result.is_err() {
                    corrupted_root();
                }
                self.join.take();
                return Some(());
            }
            if let Some(at) = deadline {
                std::thread::park_timeout(at.checked_duration_since(Instant::now())?);
            } else {
                std::thread::park();
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn for_test() -> Self {
        Self::start(&CoordinationExecutor::for_test(
            crate::worker_test_support::test_worker_data_runtime()
                .handle()
                .clone(),
        ))
    }

    #[cfg(test)]
    pub(crate) async fn finish(mut self) {
        self.request_stop();
        self.join.take().unwrap().await.unwrap();
    }
}

impl Drop for ExchangeGrantSupervisor {
    fn drop(&mut self) {
        if self.join.is_some() {
            // A failed Worker startup still owns both runtimes at this point.
            self.request_stop();
            if !std::thread::panicking() {
                let _ = self.shutdown_before(None);
            }
        }
    }
}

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

//! One owned runner per coordinator. No independently spawned read or timer can
//! outlive the runner. A slow peer consumes only its own in-flight slot.

use super::{
    Arbitration, ClusterMemoryLimits, ClusterMemoryView, LowMemoryKillerPolicy, MemoryInfo,
    MemoryInfoError, MemoryMember, MemoryReader, OriginalRegistry, RoundObserver, WorkerProcessId,
};

use crate::topology::CoordinatorNodeManager;
use futures::{
    FutureExt, StreamExt,
    future::{AbortHandle, BoxFuture, abortable},
    stream::FuturesUnordered,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{Instant as Clock, MissedTickBehavior},
};

#[cfg(novarocks_dev_controls)]
mod probes;
#[cfg(novarocks_dev_controls)]
use probes::Probes;

const PERIOD: Duration = Duration::from_secs(1);
const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Change {
    Membership,
    Publication,
}

#[derive(Clone)]
pub struct Subscription {
    topology: Arc<CoordinatorNodeManager>,
    published: watch::Receiver<Arc<ClusterMemoryView>>,
    membership: watch::Receiver<()>,
}
impl Subscription {
    pub async fn changed(&mut self) -> Result<(), watch::error::RecvError> {
        self.changed_kind().await.map(|_| ())
    }

    /// Consumers may defer ordinary publications until their next refresh.
    /// A membership change can invalidate an already published reading.
    pub async fn changed_kind(&mut self) -> Result<Change, watch::error::RecvError> {
        tokio::select! {
            biased;
            result = self.membership.changed() => result.map(|()| Change::Membership),
            result = self.published.changed() => result.map(|()| Change::Publication),
        }
    }

    /// Check both senders without consuming an unread notification.
    pub fn is_closed(&self) -> bool {
        self.membership.has_changed().is_err() || self.published.has_changed().is_err()
    }

    pub fn current(&mut self) -> Arc<ClusterMemoryView> {
        // Membership invalidation must be applied before version deduplication.
        self.membership.borrow_and_update();
        let view = self.published.borrow_and_update().clone();
        let members = self.topology.memory_members();
        if members.len() == view.nodes.len()
            && members
                .iter()
                .all(|(id, m)| view.nodes.get(id).is_some_and(|n| n.member == *m))
        {
            return view;
        }
        let mut filtered = (*view).clone();
        filtered.reconcile(&members);
        Arc::new(filtered)
    }
}

pub struct Manager {
    stop: watch::Sender<bool>,
    worker: Option<JoinHandle<()>>,
    exit: Result<(), String>,
    subscription: Subscription,
}

impl Manager {
    pub fn start(
        topology: Arc<CoordinatorNodeManager>,
        spawn: impl FnOnce(BoxFuture<'static, ()>) -> JoinHandle<()>,
        reader: impl MemoryReader,
        registry: OriginalRegistry,
        limits: ClusterMemoryLimits,
        policy: LowMemoryKillerPolicy,
        telemetry: impl RoundObserver,
        #[cfg(novarocks_dev_controls)] probes: Option<novarocks_dev_controls::memory::ProbeControl>,
    ) -> Self {
        let (stop, mut stopped) = watch::channel(false);
        let (publish, published) = watch::channel(Arc::default());
        let mut changes = topology.subscribe_memory_changes();
        let subscription = Subscription {
            topology: topology.clone(),
            published,
            membership: changes.clone(),
        };
        let worker = spawn(Box::pin(async move {
            let mut sampler = Sampler::default();
            let mut arbitration = Arbitration::new(registry, limits, policy, telemetry);
            #[cfg(novarocks_dev_controls)]
            let mut probes = probes.map(|control| {
                arbitration.telemetry.observe_probes();
                Probes::new(control)
            });
            let mut timer = tokio::time::interval(PERIOD);
            timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    _ = stopped.changed() => break,
                    _ = timer.tick() => {
                        if !sampler.round(&topology,&publish,&mut arbitration,&reader,&stopped,#[cfg(novarocks_dev_controls)] &mut probes){break;}
                    }
                    change = changes.changed() => {
                        if change.is_err() { break; }
                        sampler.reconcile(&topology.memory_members());
                        sampler.collect_ready();
                    }
                    Some(completion) = sampler.calls.next(), if !sampler.calls.is_empty() => sampler.complete(completion),
                }
            }
        }));
        Self {
            stop,
            worker: Some(worker),
            exit: Ok(()),
            subscription,
        }
    }

    pub fn subscribe(&self) -> Subscription {
        self.subscription.clone()
    }

    pub fn running(&self) -> bool {
        self.worker
            .as_ref()
            .is_some_and(|worker| !worker.is_finished())
    }

    pub fn stop(&self) {
        self.stop.send_replace(true);
    }

    pub fn join_pending(&self) -> bool {
        self.worker.is_some()
    }

    pub async fn shutdown_until(&mut self, deadline: Instant) -> Result<(), String> {
        self.stop();
        let Some(worker) = self.worker.as_mut() else {
            return self.exit.clone();
        };
        let result = tokio::time::timeout_at(deadline.into(), worker)
            .await
            .map_err(|_| {
                "cluster memory manager did not exit by the shutdown deadline".to_owned()
            })?;
        self.worker = None;
        self.exit =
            result.map_err(|error| format!("cluster memory manager exited unexpectedly: {error}"));
        self.exit.clone()
    }
}

struct Pending {
    deadline: Instant,
    abort: AbortHandle,
}

struct Completion {
    id: WorkerProcessId,
    membership: (u64, u64),
    deadline: Instant,
    at: Instant,
    result: Result<MemoryInfo, MemoryInfoError>,
}

#[derive(Default)]
struct Sampler {
    view: ClusterMemoryView,
    pending: BTreeMap<WorkerProcessId, Pending>,
    calls: FuturesUnordered<BoxFuture<'static, Option<Completion>>>,
    completed: BTreeSet<WorkerProcessId>,
    dirty: bool,
}
impl Sampler {
    fn round(
        &mut self,
        topology: &CoordinatorNodeManager,
        publish: &watch::Sender<Arc<ClusterMemoryView>>,
        arbitration: &mut Arbitration<impl RoundObserver>,
        runtime: &impl MemoryReader,
        stopped: &watch::Receiver<bool>,
        #[cfg(novarocks_dev_controls)] probes: &mut Option<Probes>,
    ) -> bool {
        let members = topology.memory_members();
        self.reconcile(&members);
        self.collect_ready();
        let now = Clock::now().into_std();
        let completed = self.publish(now, publish);
        arbitration.run(topology, &members, &self.view, &completed, now, stopped);
        // The second collection releases expired slots. Its results belong to
        // the next publication, even when this tick cannot start more calls.
        self.collect_ready();
        if *stopped.borrow() {
            return false;
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(control) = probes {
            let result = control.advance(self, arbitration, &completed, runtime, stopped, || {
                topology.memory_members() == members
            });
            if let Err(error) = &result {
                control.fail(error);
                tracing::warn!(%error, "Ending memory probe control and resuming normal reads");
            }
            if !matches!(result, Ok(true)) {
                *probes = None;
                arbitration.telemetry.end_probes();
            }
            // On loss of control the next natural tick dispatches normally.
            // Never repeat a batch already dispatched on this tick.
            return !*stopped.borrow();
        }
        self.dispatch(
            runtime,
            stopped,
            #[cfg(novarocks_dev_controls)]
            None,
        );
        true
    }

    #[cfg(novarocks_dev_controls)]
    fn drained(&self) -> bool {
        self.pending.is_empty() && self.calls.is_empty() && self.completed.is_empty() && !self.dirty
    }

    fn reconcile(&mut self, members: &BTreeMap<WorkerProcessId, MemoryMember>) {
        self.pending.retain(|id, call| {
            let current = members
                .get(id)
                .zip(self.view.nodes.get(id))
                .is_some_and(|(a, b)| a.membership == b.member.membership);
            if !current {
                call.abort.abort();
            }
            current
        });
        self.completed.retain(|id| {
            members
                .get(id)
                .zip(self.view.nodes.get(id))
                .is_some_and(|(a, b)| a.membership == b.member.membership)
        });
        self.dirty |= self.view.reconcile(members);
    }

    fn collect_ready(&mut self) {
        while let Some(Some(completion)) = self.calls.next().now_or_never() {
            self.complete(completion);
        }
    }

    fn complete(&mut self, completion: Option<Completion>) {
        let Some(Completion {
            id,
            membership,
            deadline,
            at,
            result,
        }) = completion
        else {
            return;
        };
        let Some(node) = self.view.nodes.get_mut(&id) else {
            return;
        };
        if node.member.membership != membership
            || self
                .pending
                .get(&id)
                .is_none_or(|call| call.deadline != deadline)
        {
            return;
        }
        self.pending.remove(&id);
        let result = if at >= deadline {
            Err(MemoryInfoError::Timeout)
        } else {
            result
        };
        self.completed.insert(id);
        node.record(at, result);
        self.dirty = true;
    }

    fn publish(
        &mut self,
        now: Instant,
        channel: &watch::Sender<Arc<ClusterMemoryView>>,
    ) -> BTreeSet<WorkerProcessId> {
        self.pending.retain(|id, call| {
            if now < call.deadline {
                return true;
            }
            call.abort.abort();
            self.completed.insert(*id);
            self.view
                .nodes
                .get_mut(id)
                .expect("in-flight member")
                .record(now, Err(MemoryInfoError::Timeout));
            self.dirty = true;
            false
        });
        if std::mem::take(&mut self.dirty) {
            self.view.version += 1;
            channel.send_replace(Arc::new(self.view.clone()));
        }
        std::mem::take(&mut self.completed)
    }

    fn dispatch(
        &mut self,
        reader: &impl MemoryReader,
        stopped: &watch::Receiver<bool>,
        #[cfg(novarocks_dev_controls)] mut probes: Option<&mut Probes>,
    ) {
        for (&id, node) in &self.view.nodes {
            if *stopped.borrow() {
                break;
            }
            if self.pending.contains_key(&id) {
                continue;
            }
            let endpoint = node.member.endpoint.clone();
            let membership = node.member.membership;
            let reader = reader.clone();
            let deadline = Clock::now().into_std() + TIMEOUT;
            #[cfg(novarocks_dev_controls)]
            let start = probes
                .as_deref_mut()
                .map(|probes| probes.enqueue(id, membership));
            let (call, abort) = abortable(async move {
                #[cfg(novarocks_dev_controls)]
                if let Some(start) = start {
                    let _ = start.set(Clock::now().into_std());
                }
                let result = reader.read(&endpoint, id, deadline).await;
                Completion {
                    id,
                    membership,
                    deadline,
                    at: Clock::now().into_std(),
                    result,
                }
            });
            self.pending.insert(id, Pending { deadline, abort });
            self.calls.push(call.map(Result::ok).boxed());
        }
    }
}

#[cfg(test)]
mod tests;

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
    MemoryInfoError, MemoryMember, OriginalRegistry, Telemetry, WorkerProcessId,
};
use crate::rpc::{data_runtime::CoordinatorDataRuntime, transport::get_memory_info};
use futures::{
    FutureExt, StreamExt,
    future::{AbortHandle, BoxFuture, abortable},
    stream::FuturesUnordered,
};
use novarocks_coordination::topology::CoordinatorNodeManager;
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

const PERIOD: Duration = Duration::from_secs(1);
const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
#[allow(
    dead_code,
    reason = "Read-only view for resource group memory accounting"
)]
pub(crate) struct Subscription {
    topology: Arc<CoordinatorNodeManager>,
    published: watch::Receiver<Arc<ClusterMemoryView>>,
    membership: watch::Receiver<()>,
}
#[allow(
    dead_code,
    reason = "Read-only view for resource group memory accounting"
)]
impl Subscription {
    pub(crate) async fn changed(&mut self) -> Result<(), watch::error::RecvError> {
        tokio::select! {
            result = self.membership.changed() => result,
            result = self.published.changed() => result,
        }
    }

    pub(crate) fn current(&mut self) -> Arc<ClusterMemoryView> {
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

pub(crate) struct Manager {
    stop: watch::Sender<bool>,
    worker: Option<JoinHandle<()>>,
    exit: Result<(), String>,
    subscription: Subscription,
}

impl Manager {
    pub(crate) fn start(
        topology: Arc<CoordinatorNodeManager>,
        runtime: CoordinatorDataRuntime,
        registry: OriginalRegistry,
        limits: ClusterMemoryLimits,
        policy: LowMemoryKillerPolicy,
        telemetry: Telemetry,
    ) -> Self {
        let (stop, mut stopped) = watch::channel(false);
        let (publish, published) = watch::channel(Arc::default());
        let mut changes = topology.subscribe_memory_changes();
        let subscription = Subscription {
            topology: topology.clone(),
            published,
            membership: changes.clone(),
        };
        let worker = runtime.clone().spawn(async move {
            let mut sampler = Sampler::default();
            let mut arbitration = Arbitration::new(registry, limits, policy, telemetry);
            let mut timer = tokio::time::interval(PERIOD);
            timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    _ = stopped.changed() => break,
                    _ = timer.tick() => {
                        let members = topology.memory_members();
                        sampler.reconcile(&members);
                        sampler.collect_ready();
                        let now = Clock::now().into_std();
                        let completed = sampler.publish(now, &publish);
                        arbitration.run(&topology, &members, &sampler.view, &completed, now, &stopped);
                        // Release expired calls before replacing their slots. A peer completing
                        // after the fold contributes to the next round.
                        sampler.collect_ready();
                        if *stopped.borrow() { break; }
                        sampler.dispatch(&runtime, &stopped);
                    }
                    change = changes.changed() => {
                        if change.is_err() { break; }
                        sampler.reconcile(&topology.memory_members());
                        sampler.collect_ready();
                    }
                    Some(completion) = sampler.calls.next(), if !sampler.calls.is_empty() => sampler.complete(completion),
                }
            }
        });
        Self {
            stop,
            worker: Some(worker),
            exit: Ok(()),
            subscription,
        }
    }

    pub(crate) fn subscribe(&self) -> Subscription {
        self.subscription.clone()
    }

    pub(crate) fn running(&self) -> bool {
        self.worker
            .as_ref()
            .is_some_and(|worker| !worker.is_finished())
    }

    pub(crate) fn stop(&self) {
        self.stop.send_replace(true);
    }

    pub(crate) fn join_pending(&self) -> bool {
        self.worker.is_some()
    }

    pub(crate) async fn shutdown_until(&mut self, deadline: Instant) -> Result<(), String> {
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

    fn dispatch(&mut self, runtime: &CoordinatorDataRuntime, stopped: &watch::Receiver<bool>) {
        for (&id, node) in &self.view.nodes {
            if *stopped.borrow() {
                break;
            }
            if self.pending.contains_key(&id) {
                continue;
            }
            let endpoint = node.member.endpoint.clone();
            let membership = node.member.membership;
            let runtime = runtime.clone();
            let deadline = Clock::now().into_std() + TIMEOUT;
            let (call, abort) = abortable(async move {
                let result = get_memory_info(&runtime, &endpoint, id, deadline).await;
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

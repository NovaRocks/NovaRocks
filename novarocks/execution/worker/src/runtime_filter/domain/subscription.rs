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

//! Backend-owned publication and subscription state.
//!
//! A slot retains only immutable Execution snapshots, while Execution remains
//! the owner of snapshot/version semantics exposed to operators. Nothing here
//! blocks or wakes a caller: a consumer polls its slot before each batch.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Mutex};

use novarocks_cluster_types::UniqueId;
use novarocks_execution::runtime_filter::{
    LivePollOutcome, LiveTerminal, LogicalVersion, RuntimeFilterSnapshot,
    RuntimeFilterSubscription, SharedRuntimeFilterSubscription, UnavailableReason,
};

use super::{
    BackendChannelIdentity, BackendConsumerSubscriptionIdentity, BackendRouteEdgeId,
    WorkerRuntimeFilterEvent, WorkerRuntimeFilterEventObserver,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BackendSubscriptionError {
    UnknownRoute(BackendRouteEdgeId),
    VersionRegression {
        observed: LogicalVersion,
        published: LogicalVersion,
    },
}

impl fmt::Display for BackendSubscriptionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "invalid Backend runtime-filter subscription: {self:?}"
        )
    }
}

impl std::error::Error for BackendSubscriptionError {}

/// What one authorized route delivered to a consumer binding.
#[derive(Clone)]
pub enum BackendConsumerDelivery {
    Published(Arc<RuntimeFilterSnapshot>),
    /// The result exists, but in no representation this consumer accepts.
    Unsupported,
    Unavailable(UnavailableReason),
}

#[derive(Default)]
struct LiveState {
    latest: Option<Arc<RuntimeFilterSnapshot>>,
    terminal: Option<LiveTerminal>,
}

pub struct BackendSubscription {
    identity: BackendConsumerSubscriptionIdentity,
    events: Arc<dyn WorkerRuntimeFilterEventObserver>,
    state: Mutex<LiveState>,
}

impl BackendSubscription {
    fn new(
        identity: BackendConsumerSubscriptionIdentity,
        events: Arc<dyn WorkerRuntimeFilterEventObserver>,
    ) -> Self {
        Self {
            identity,
            events,
            state: Mutex::new(LiveState::default()),
        }
    }

    fn publish(
        &self,
        snapshot: Arc<RuntimeFilterSnapshot>,
        terminal: Option<LiveTerminal>,
    ) -> Result<(), BackendSubscriptionError> {
        let (emit_terminal, retained_version) = {
            let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            if let Some(latest) = &state.latest
                && snapshot.logical_version() < latest.logical_version()
            {
                return Err(BackendSubscriptionError::VersionRegression {
                    observed: latest.logical_version(),
                    published: snapshot.logical_version(),
                });
            }
            if state
                .latest
                .as_ref()
                .is_none_or(|latest| snapshot.logical_version() > latest.logical_version())
            {
                state.latest = Some(snapshot);
            }
            let previous_terminal = state.terminal;
            if let Some(terminal) = terminal {
                state.terminal = Some(merge_terminal(state.terminal, terminal));
            }
            (
                state
                    .terminal
                    .filter(|terminal| Some(*terminal) != previous_terminal),
                state
                    .latest
                    .as_ref()
                    .map(|snapshot| snapshot.logical_version()),
            )
        };
        if let Some(terminal) = emit_terminal {
            self.events
                .record(WorkerRuntimeFilterEvent::LiveSubscriptionTerminal {
                    identity: self.identity,
                    terminal,
                    retained_version,
                });
        }
        Ok(())
    }

    fn terminal(&self, terminal: LiveTerminal) {
        let (changed, retained_version) = {
            let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            let next = merge_terminal(state.terminal, terminal);
            let changed = state.terminal != Some(next);
            state.terminal = Some(next);
            (
                changed.then_some(next),
                state
                    .latest
                    .as_ref()
                    .map(|snapshot| snapshot.logical_version()),
            )
        };
        if let Some(terminal) = changed {
            self.events
                .record(WorkerRuntimeFilterEvent::LiveSubscriptionTerminal {
                    identity: self.identity,
                    terminal,
                    retained_version,
                });
        }
    }
}

impl RuntimeFilterSubscription for BackendSubscription {
    fn snapshot(&self) -> Option<Arc<RuntimeFilterSnapshot>> {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .latest
            .clone()
    }

    fn poll_after(&self, observed: Option<LogicalVersion>) -> LivePollOutcome {
        let (latest, terminal) = {
            let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            (state.latest.clone(), state.terminal)
        };
        match latest {
            Some(snapshot)
                if observed.is_none_or(|version| snapshot.logical_version() > version) =>
            {
                self.events
                    .record(WorkerRuntimeFilterEvent::LiveSubscriptionUpdated {
                        identity: self.identity,
                        version: snapshot.logical_version(),
                        terminal,
                    });
                LivePollOutcome::Updated { snapshot, terminal }
            }
            latest => {
                self.events
                    .record(WorkerRuntimeFilterEvent::LiveSubscriptionIdle {
                        identity: self.identity,
                        latest_version: latest.as_ref().map(|snapshot| snapshot.logical_version()),
                        terminal,
                    });
                LivePollOutcome::Idle {
                    latest_version: latest.as_ref().map(|snapshot| snapshot.logical_version()),
                    terminal,
                }
            }
        }
    }
}

fn terminal_rank(terminal: LiveTerminal) -> u8 {
    match terminal {
        LiveTerminal::Completed | LiveTerminal::CompletedWithoutArtifact => 0,
        LiveTerminal::Unavailable(UnavailableReason::MaterializationFailed) => 1,
        LiveTerminal::Unavailable(UnavailableReason::RouteUnavailable) => 2,
        LiveTerminal::Unavailable(_) => 3,
        LiveTerminal::Cancelled => 4,
    }
}

fn merge_terminal(current: Option<LiveTerminal>, incoming: LiveTerminal) -> LiveTerminal {
    current
        .filter(|current| terminal_rank(*current) >= terminal_rank(incoming))
        .unwrap_or(incoming)
}

/// All Backend-local slots for a consumer binding and its authorized delivery
/// routes. The group does not materialize artifacts or make evaluator choices.
pub struct BackendSubscriptionGroup {
    route_edge_ids: BTreeSet<BackendRouteEdgeId>,
    slots: BTreeMap<UniqueId, Arc<BackendSubscription>>,
}

impl BackendSubscriptionGroup {
    pub fn new(
        channel: BackendChannelIdentity,
        consumer_binding_id: novarocks_execution::runtime_filter::RuntimeFilterBindingId,
        route_edge_ids: impl IntoIterator<Item = BackendRouteEdgeId>,
        instances: impl IntoIterator<Item = UniqueId>,
        events: Arc<dyn WorkerRuntimeFilterEventObserver>,
    ) -> Self {
        let slots = instances
            .into_iter()
            .map(|task_key| {
                let identity = BackendConsumerSubscriptionIdentity::new(
                    channel,
                    consumer_binding_id,
                    task_key,
                );
                let slot = Arc::new(BackendSubscription::new(identity, Arc::clone(&events)));
                (task_key, slot)
            })
            .collect();
        Self {
            route_edge_ids: route_edge_ids.into_iter().collect(),
            slots,
        }
    }

    pub fn subscription(&self, task_key: UniqueId) -> Option<SharedRuntimeFilterSubscription> {
        let slot: SharedRuntimeFilterSubscription = self.slots.get(&task_key)?.clone();
        Some(slot)
    }

    pub fn publish(
        &self,
        route_edge_id: BackendRouteEdgeId,
        delivery: BackendConsumerDelivery,
        terminal: Option<LiveTerminal>,
    ) -> Result<(), BackendSubscriptionError> {
        if !self.route_edge_ids.contains(&route_edge_id) {
            return Err(BackendSubscriptionError::UnknownRoute(route_edge_id));
        }
        for slot in self.slots.values() {
            match &delivery {
                BackendConsumerDelivery::Published(snapshot) => {
                    slot.publish(Arc::clone(snapshot), terminal)?;
                }
                // Channel completion does not prove this consumer received an artifact.
                BackendConsumerDelivery::Unavailable(reason) => {
                    slot.terminal(LiveTerminal::Unavailable(*reason));
                }
                BackendConsumerDelivery::Unsupported => {
                    slot.terminal(LiveTerminal::Unavailable(
                        UnavailableReason::MaterializationFailed,
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn publish_terminal(
        &self,
        route_edge_id: BackendRouteEdgeId,
        terminal: LiveTerminal,
    ) -> Result<(), BackendSubscriptionError> {
        if !self.route_edge_ids.contains(&route_edge_id) {
            return Err(BackendSubscriptionError::UnknownRoute(route_edge_id));
        }
        for slot in self.slots.values() {
            slot.terminal(terminal);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

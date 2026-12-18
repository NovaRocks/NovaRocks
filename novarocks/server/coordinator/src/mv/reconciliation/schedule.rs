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

//! One waiter owns the timers. Catalog admission only deposits names and wakes it.

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{BuildHasher, RandomState};
use std::sync::Mutex;
use std::time::Duration;

use novarocks_connector_api::connector::{ConnectorStopOwner, ConnectorStopView};
use novarocks_connector_types::{
    ConnectorControlRuntimeId as Runtime, ConnectorInstanceId as Catalog,
};
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::catalog_application::CatalogAdmissionObserver;
use crate::metrics::mv_reconciliation::Trigger;

#[derive(Default)]
pub(crate) struct AdmissionWake {
    pending: Mutex<BTreeSet<Catalog>>,
    changed: Notify,
    publication: Mutex<()>,
    stop: ConnectorStopOwner,
}

impl CatalogAdmissionObserver for AdmissionWake {
    fn catalog_admitted(&self, instance_id: &Catalog) {
        self.request(instance_id.clone());
    }
}

impl AdmissionWake {
    /// Admission and a verified generation conflict share the next batch.
    /// Neither needs to wait for an in-progress publication.
    pub(crate) fn request(&self, name: Catalog) {
        let inserted = {
            let mut pending = self.pending.lock().expect("MV pending catalog lock");
            !self.stop.is_stopped() && pending.insert(name)
        };
        if inserted {
            self.changed.notify_one();
        }
    }

    pub(crate) fn stop_view(&self) -> ConnectorStopView {
        self.stop.view()
    }

    pub(crate) fn stop(&self) {
        // The supervisor must still wake the waiter if publication panicked.
        let _guard = self.publication.lock().unwrap_or_else(|e| e.into_inner());
        self.stop.request_stop();
    }

    /// Serialize only the synchronous index exchange with shutdown. Scans,
    /// admission checks and disposal of old partitions stay outside this gate.
    pub(crate) fn while_running<T>(&self, publish: impl FnOnce() -> T) -> Option<T> {
        let _guard = self.publication.lock().expect("MV publication lock");
        (!self.stop.is_stopped()).then(publish)
    }
}

type Binding = (Catalog, Runtime);

struct Retry {
    delay: Duration,
    due: Option<Instant>,
}

pub(crate) enum Update {
    Failed(Catalog, Runtime),
    Succeeded(Catalog, Runtime),
    Retired(Catalog, Runtime),
}

pub(crate) struct Batch {
    pub(crate) trigger: Trigger,
    /// A regular round also visits the desired catalogs and the old partitions.
    pub(crate) targets: BTreeSet<Catalog>,
    pub(super) requested: BTreeSet<Catalog>,
    pub(super) due: BTreeSet<Binding>,
}

impl Batch {
    /// A timer alone cannot transfer work to a replacement generation.
    pub(crate) fn should_scan(&self, name: &Catalog, runtime: Runtime) -> bool {
        self.trigger == Trigger::Regular
            || self.requested.contains(name)
            || self.is_retry(name, runtime)
    }

    pub(crate) fn is_retry(&self, name: &Catalog, runtime: Runtime) -> bool {
        self.trigger == Trigger::CatchUp
            && !self.requested.contains(name)
            && self.due.contains(&(name.clone(), runtime))
    }
}

pub(crate) struct Schedule {
    interval: Duration,
    next_regular: Instant,
    retries: BTreeMap<Binding, Retry>,
}

impl Schedule {
    pub(crate) fn new(interval: Duration) -> Self {
        Self {
            interval,
            next_regular: Instant::now(),
            retries: BTreeMap::new(),
        }
    }

    pub(crate) fn retries(&self) -> impl Iterator<Item = &Binding> {
        self.retries.keys()
    }

    pub(crate) async fn next(&mut self, wake: &AdmissionWake) -> Option<Batch> {
        loop {
            let requested = {
                let mut pending = wake.pending.lock().expect("MV pending catalog lock");
                if wake.stop.is_stopped() {
                    return None;
                }
                std::mem::take(&mut *pending)
            };
            let now = Instant::now();
            let regular = now >= self.next_regular;
            let mut until = self.next_regular;
            let mut due = BTreeSet::new();
            for (key, retry) in &mut self.retries {
                if let Some(deadline) = retry.due {
                    if deadline <= now {
                        // Consume even when this batch cannot obtain a catalog list.
                        retry.due = None;
                        due.insert(key.clone());
                    } else {
                        until = until.min(deadline);
                    }
                }
            }
            if regular || !requested.is_empty() || !due.is_empty() {
                let mut targets = requested.clone();
                targets.extend(due.iter().map(|(name, _)| name.clone()));
                if regular {
                    targets.extend(self.retries().map(|(name, _)| name.clone()));
                }
                return Some(Batch {
                    trigger: if regular {
                        Trigger::Regular
                    } else {
                        Trigger::CatchUp
                    },
                    targets,
                    requested,
                    due,
                });
            }
            // notify_one retains a permit if admission raced the empty check.
            tokio::select! {
                _ = wake.stop_view().stopped() => return None,
                _ = wake.changed.notified() => {},
                _ = tokio::time::sleep_until(until) => {},
            }
        }
    }

    pub(crate) fn finish(
        &mut self,
        trigger: Trigger,
        updates: impl IntoIterator<Item = Update>,
    ) -> Result<(), String> {
        self.finish_at(trigger, updates, Instant::now(), |key| {
            RandomState::new().hash_one(key)
        })
    }

    pub(super) fn finish_at(
        &mut self,
        trigger: Trigger,
        updates: impl IntoIterator<Item = Update>,
        now: Instant,
        mut sample: impl FnMut(&Binding) -> u64,
    ) -> Result<(), String> {
        if trigger == Trigger::Regular {
            self.next_regular = now.checked_add(self.interval).ok_or_else(|| {
                "MV reconciliation interval exceeds the monotonic clock range".to_string()
            })?;
        }
        let remaining = self.next_regular.saturating_duration_since(now);
        for update in updates {
            match update {
                Update::Succeeded(name, runtime) | Update::Retired(name, runtime) => {
                    self.retries.remove(&(name, runtime));
                }
                Update::Failed(name, runtime) => {
                    let key = (name, runtime);
                    let delay = self
                        .retries
                        .get(&key)
                        .map_or(Duration::from_millis(100), |retry| {
                            retry.delay.saturating_mul(2)
                        })
                        .min(self.interval);
                    // Scale the random sample into [0, d) in whole milliseconds.
                    // Both the configured interval and d fit u64 milliseconds.
                    let due = if delay < remaining && delay < self.interval {
                        let jitter = (u128::from(sample(&key)) * delay.as_millis()) >> 64;
                        let wait = delay.saturating_add(Duration::from_millis(jitter as u64));
                        if wait < remaining {
                            now.checked_add(wait)
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    self.retries.insert(key, Retry { delay, due });
                }
            }
        }
        Ok(())
    }
}

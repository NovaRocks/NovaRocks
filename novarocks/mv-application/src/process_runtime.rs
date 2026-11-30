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

//! Current-process MV target readiness and publication ownership.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TargetReadiness {
    Unobserved,
    Ready,
    /// The projection is a sound query candidate, but this process may not
    /// manage the target until its readmission completes. Reading an MV is not
    /// a management operation, so this is deliberately distinct from
    /// `Unavailable`, where the projection itself is in doubt.
    ReadOnly(String),
    Unavailable(String),
    Retired(crate::persistence::keyed_documents::RetiredMvStatus),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RuntimeAttempt<P> {
    pub publication_id: P,
}

pub struct ProcessRuntime<T, P> {
    inner: Mutex<BTreeMap<T, RuntimeEntry<P>>>,
}

impl<T, P> Default for ProcessRuntime<T, P> {
    fn default() -> Self {
        Self {
            inner: Mutex::new(BTreeMap::new()),
        }
    }
}

/// Ordering is process-local and shared by every logical target spelling owner.
/// It is not a durable fence or evidence that a remote effect has completed.
#[derive(Default, Debug)]
pub(crate) struct ProjectionOrder {
    pub generation: u64,
    pub installed: Option<crate::repository::MvProjectionVersion>,
    /// The generation of the observation currently in flight, if any.
    ///
    /// A reservation clears `installed` before it reads the provider, because
    /// what the process knows about the target stops being current the moment
    /// a new observation starts. It then releases this cell for the duration
    /// of that read, so a reader arriving in between would otherwise conclude
    /// that no successful observation exists -- which is true only in the same
    /// sense that a letter in the post has not arrived. This says which it is,
    /// so a reader can wait for the observation it would otherwise misreport.
    pub pending: Option<u64>,
    /// Woken when a reservation settles, so waiters do not poll.
    pub settled: std::sync::Arc<tokio::sync::Notify>,
}

impl ProjectionOrder {
    /// Release an in-flight observation, if this generation still owns it.
    ///
    /// A superseded reservation must not clear the marker: the generation that
    /// replaced it owns the in-flight state, and its waiters are waiting for
    /// that one.
    pub fn settle(&mut self, generation: u64) {
        if self.pending == Some(generation) {
            self.pending = None;
            self.settled.notify_waiters();
        }
    }

    /// Discard an in-flight observation because a new ordered event replaced
    /// it. Its own completion will find itself superseded and settle nothing,
    /// so the marker is released here instead.
    pub fn supersede(&mut self) {
        if self.pending.take().is_some() {
            self.settled.notify_waiters();
        }
    }
}

impl ProjectionOrder {
    pub fn advance(&mut self) -> Result<u64, crate::repository::MvRepositoryError> {
        self.generation = self.generation.checked_add(1).ok_or_else(|| {
            crate::repository::MvRepositoryError::new(
                crate::repository::MvRepositoryErrorKind::Unavailable,
                "MV projection generation exhausted",
            )
        })?;
        Ok(self.generation)
    }
}

#[derive(Clone, Debug)]
struct RuntimeEntry<P> {
    projection_order: Arc<tokio::sync::Mutex<ProjectionOrder>>,
    readiness: TargetReadiness,
    active: Option<RuntimeAttempt<P>>,
}

impl<P> Default for RuntimeEntry<P> {
    fn default() -> Self {
        Self {
            projection_order: Arc::new(tokio::sync::Mutex::new(ProjectionOrder::default())),
            readiness: TargetReadiness::Unobserved,
            active: None,
        }
    }
}

impl<T, P> ProcessRuntime<T, P>
where
    T: Clone + Ord,
    P: Copy + Eq,
{
    pub(crate) fn projection_order(&self, target: T) -> Arc<tokio::sync::Mutex<ProjectionOrder>> {
        Arc::clone(
            &self
                .inner
                .lock()
                .expect("MV application runtime lock poisoned")
                .entry(target)
                .or_default()
                .projection_order,
        )
    }

    pub(crate) fn projection_targets(&self) -> Vec<T> {
        self.inner
            .lock()
            .expect("MV application runtime lock poisoned")
            .keys()
            .cloned()
            .collect()
    }

    pub fn readiness(&self, target: &T) -> TargetReadiness {
        self.inner
            .lock()
            .expect("MV application runtime lock poisoned")
            .get(target)
            .map(|entry| entry.readiness.clone())
            .unwrap_or(TargetReadiness::Unobserved)
    }

    /// Inspect a readiness value while its runtime owner still lends it.
    pub(crate) fn with_readiness<R>(
        &self,
        target: &T,
        inspect: impl FnOnce(&TargetReadiness) -> R,
    ) -> R {
        let entries = self
            .inner
            .lock()
            .expect("MV application runtime lock poisoned");
        inspect(
            entries
                .get(target)
                .map(|entry| &entry.readiness)
                .unwrap_or(&TargetReadiness::Unobserved),
        )
    }

    pub(crate) fn set_unavailable(&self, target: T, reason: String) {
        self.inner
            .lock()
            .expect("MV application runtime lock poisoned")
            .entry(target)
            .or_default()
            .readiness = TargetReadiness::Unavailable(reason);
    }

    pub(crate) fn set_retired(
        &self,
        target: T,
        status: crate::persistence::keyed_documents::RetiredMvStatus,
    ) {
        self.inner
            .lock()
            .expect("MV application runtime lock poisoned")
            .entry(target)
            .or_default()
            .readiness = TargetReadiness::Retired(status);
    }

    pub(crate) fn retired_mv_statuses(
        &self,
    ) -> Vec<crate::persistence::keyed_documents::RetiredMvStatus> {
        self.inner
            .lock()
            .expect("MV application runtime lock poisoned")
            .values()
            .filter_map(|entry| match &entry.readiness {
                TargetReadiness::Retired(status) => Some(status.clone()),
                _ => None,
            })
            .collect()
    }

    pub(crate) fn set_read_only(&self, target: T, reason: String) {
        self.inner
            .lock()
            .expect("MV application runtime lock poisoned")
            .entry(target)
            .or_default()
            .readiness = TargetReadiness::ReadOnly(reason);
    }

    pub(crate) fn set_ready(&self, target: T) {
        self.inner
            .lock()
            .expect("MV application runtime lock poisoned")
            .entry(target)
            .or_default()
            .readiness = TargetReadiness::Ready;
    }

    pub fn begin(&self, target: T, publication_id: P) -> bool {
        let mut entries = self
            .inner
            .lock()
            .expect("MV application runtime lock poisoned");
        let entry = entries.entry(target).or_default();
        if entry.active.is_some() {
            return false;
        }
        entry.active = Some(RuntimeAttempt { publication_id });
        true
    }

    pub fn finish(&self, target: &T, publication_id: P) {
        let mut entries = self
            .inner
            .lock()
            .expect("MV application runtime lock poisoned");
        if let Some(entry) = entries.get_mut(target)
            && entry
                .active
                .as_ref()
                .is_some_and(|active| active.publication_id == publication_id)
        {
            entry.active = None;
        }
    }

    pub fn has_active_publications(&self) -> bool {
        self.inner
            .lock()
            .expect("MV application runtime lock poisoned")
            .values()
            .any(|entry| entry.active.is_some())
    }
}

#[cfg(test)]
mod tests {
    use super::{ProcessRuntime, TargetReadiness};

    #[test]
    fn runtime_tracks_one_publication_and_readiness_per_target() {
        let runtime = ProcessRuntime::<String, u64>::default();
        let target = "ice.analytics.orders_mv".to_string();
        assert!(runtime.begin(target.clone(), 7));
        assert!(!runtime.begin(target.clone(), 8));
        runtime.set_unavailable(target.clone(), "accelerator projection failed".into());
        assert!(matches!(
            runtime.readiness(&target),
            TargetReadiness::Unavailable(_)
        ));
        runtime.finish(&target, 7);
        assert!(!runtime.has_active_publications());
        runtime.set_ready(target.clone());
        assert_eq!(runtime.readiness(&target), TargetReadiness::Ready);
    }
}

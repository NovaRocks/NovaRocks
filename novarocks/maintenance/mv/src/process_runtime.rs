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
}

pub struct ProcessRuntime<T> {
    inner: Mutex<BTreeMap<T, RuntimeEntry>>,
}

impl<T> Default for ProcessRuntime<T> {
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
    pending: std::sync::Weak<ProjectionObservation>,
    pub settled: Arc<tokio::sync::Notify>,
}

/// Only the live observation or deletion guard holds a strong reference.
/// Dropping a cancelled future wakes readers without acquiring the order lock.
pub(crate) struct ProjectionObservation(Arc<tokio::sync::Notify>);
impl Drop for ProjectionObservation {
    fn drop(&mut self) {
        self.0.notify_waiters();
    }
}

impl ProjectionOrder {
    pub fn reserve(&mut self) -> Arc<ProjectionObservation> {
        let pending = Arc::new(ProjectionObservation(self.settled.clone()));
        self.pending = Arc::downgrade(&pending);
        pending
    }
    pub fn pending(&self) -> bool {
        self.pending.strong_count() != 0
    }
    pub fn supersede(&mut self) {
        self.pending = std::sync::Weak::new();
        self.settled.notify_waiters();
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
struct RuntimeEntry {
    projection_order: Arc<tokio::sync::Mutex<ProjectionOrder>>,
    readiness: TargetReadiness,
}

impl Default for RuntimeEntry {
    fn default() -> Self {
        Self {
            projection_order: Arc::new(tokio::sync::Mutex::new(ProjectionOrder::default())),
            readiness: TargetReadiness::Unobserved,
        }
    }
}

impl<T> ProcessRuntime<T>
where
    T: Clone + Ord,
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
}

#[cfg(test)]
mod tests;

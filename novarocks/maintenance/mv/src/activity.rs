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

//! Foreground activity protects shutdown, accelerator wipe and explicit cleanup.
//! Each Action owns one registration, including its original child requests.
pub use crate::product::MvTarget as CanonicalMvTarget;
use novarocks_connector_types::{ConnectorTableIdentity, ConnectorTableObjectId};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvActivityAdmissionError {
    Stopping,
}

type Object = (ConnectorTableIdentity, ConnectorTableObjectId);

#[derive(Default)]
struct State {
    stopping: bool,
    actions: usize,
    objects: HashMap<Object, usize>,
}

#[derive(Clone, Default)]
pub struct MvActivityGate {
    state: Arc<Mutex<State>>,
    #[cfg(novarocks_dev_controls)]
    drained: Arc<tokio::sync::Notify>,
}

impl MvActivityGate {
    pub fn begin(&self) -> Result<MvActivityPermit, MvActivityAdmissionError> {
        let mut state = self.state.lock().expect("MV activity lock poisoned");
        if state.stopping {
            return Err(MvActivityAdmissionError::Stopping);
        }
        state.actions += 1;
        Ok(MvActivityPermit(Arc::new(Registration {
            gate: self.clone(),
            objects: Mutex::default(),
        })))
    }

    pub fn has_active_activity(&self) -> bool {
        self.state
            .lock()
            .expect("MV activity lock poisoned")
            .actions
            != 0
    }

    pub fn protects(
        &self,
        table: &ConnectorTableIdentity,
        object: &ConnectorTableObjectId,
    ) -> bool {
        self.state
            .lock()
            .expect("MV activity lock poisoned")
            .objects
            .contains_key(&(table.clone(), object.clone()))
    }

    /// Only the development wipe waits. Closing admission first makes idle
    /// permanent, even when a statement reported success before retirement.
    #[cfg(novarocks_dev_controls)]
    pub async fn stop_and_drain_for_wipe(&self) {
        self.begin_stopping();
        loop {
            let drained = self.drained.notified();
            if !self.has_active_activity() {
                return;
            }
            drained.await;
        }
    }

    pub fn begin_stopping(&self) {
        self.state
            .lock()
            .expect("MV activity lock poisoned")
            .stopping = true;
    }
}

struct Registration {
    gate: MvActivityGate,
    objects: Mutex<Vec<Object>>,
}

#[derive(Clone)]
pub struct MvActivityPermit(Arc<Registration>);

#[derive(Clone)]
pub struct MvActivityRegistration(std::sync::Weak<Registration>);

impl MvActivityRegistration {
    pub fn protect(&self, table: &ConnectorTableIdentity, object: &ConnectorTableObjectId) {
        MvActivityPermit(
            self.0
                .upgrade()
                .expect("original MV Action still owns its physical activity"),
        )
        .protect(table, object);
    }
}
impl MvActivityPermit {
    pub fn registration(&self) -> MvActivityRegistration {
        MvActivityRegistration(Arc::downgrade(&self.0))
    }
    /// Retain exact identities through the final child exit, even when an
    /// earlier sibling has already returned a business outcome.
    pub fn protect(&self, table: &ConnectorTableIdentity, object: &ConnectorTableObjectId) {
        let mut objects = self.0.objects.lock().expect("MV object lock poisoned");
        let key = (table.clone(), object.clone());
        if objects.contains(&key) {
            return;
        }
        let mut state = self.0.gate.state.lock().expect("MV activity lock poisoned");
        *state.objects.entry(key.clone()).or_default() += 1;
        objects.push(key);
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut state = self.gate.state.lock().expect("MV activity lock poisoned");
        for key in self
            .objects
            .get_mut()
            .expect("MV object lock poisoned")
            .drain(..)
        {
            let count = state.objects.get_mut(&key).expect("registered MV object");
            *count -= 1;
            if *count == 0 {
                state.objects.remove(&key);
            }
        }
        state.actions -= 1;
        #[cfg(novarocks_dev_controls)]
        if state.stopping && state.actions == 0 {
            drop(state);
            self.gate.drained.notify_waiters();
        }
    }
}

#[cfg(test)]
mod tests;

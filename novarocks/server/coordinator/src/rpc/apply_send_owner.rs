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

//! Gate ordinary sends during role startup and shutdown. The actor owns the
//! actual transport Join. A send remains visible here until its call exits.
use novarocks_query::statement_error::StatementError;
use std::{
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio::sync::Notify;

#[derive(Default)]
enum State {
    #[default]
    Starting,
    Running(usize),
    Draining(usize),
}
#[derive(Default)]
struct Core {
    state: Mutex<State>,
    drained: Notify,
}
pub(crate) struct ApplySendOwner(Arc<Core>);
#[derive(Clone)]
pub(crate) struct ApplySendPort(Arc<Core>);
pub(crate) struct ActiveSend(Arc<Core>);

impl ApplySendOwner {
    pub(crate) fn new() -> (Self, ApplySendPort) {
        let core = Arc::new(Core::default());
        (Self(core.clone()), ApplySendPort(core))
    }
    pub(crate) fn open(&mut self) -> Result<(), String> {
        let mut state = self.0.state.lock().unwrap();
        if !matches!(*state, State::Starting) {
            return Err("Apply role already started or closed".into());
        }
        *state = State::Running(0);
        Ok(())
    }
    fn close(&self) {
        let mut state = self.0.state.lock().unwrap();
        *state = State::Draining(match *state {
            State::Starting => 0,
            State::Running(n) | State::Draining(n) => n,
        });
    }
    pub(crate) fn is_drained(&self) -> bool {
        matches!(*self.0.state.lock().unwrap(), State::Draining(0))
    }
    pub(crate) async fn drain_until(&mut self, deadline: Instant) -> Result<(), String> {
        self.close();
        loop {
            let notified = self.0.drained.notified();
            if self.is_drained() {
                return Ok(());
            }
            tokio::time::timeout_at(deadline.into(), notified)
                .await
                .map_err(|_| "Apply calls still active at shutdown deadline".to_owned())?;
        }
    }
}
impl Drop for ApplySendOwner {
    fn drop(&mut self) {
        self.close();
    }
}
impl ApplySendPort {
    pub(crate) fn enter(&self) -> Result<ActiveSend, StatementError> {
        let mut state = self.0.state.lock().unwrap();
        let State::Running(n) = &mut *state else {
            // The Apply role has its own lifecycle. An unavailable send
            // port can be the first failure of a live query. Closed would
            // incorrectly report observation of an existing workload stop.
            return Err(StatementError::NotReady);
        };
        *n = n.checked_add(1).ok_or(StatementError::ArithmeticOverflow)?;
        Ok(ActiveSend(self.0.clone()))
    }
}
impl Drop for ActiveSend {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap();
        let (State::Running(n) | State::Draining(n)) = &mut *state else {
            unreachable!("role must be open to send")
        };
        *n -= 1;
        let drained = matches!(*state, State::Draining(0));
        drop(state);
        if drained {
            self.0.drained.notify_waiters();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test(start_paused = true)]
    async fn closing_denies_new_sends_and_waits_for_the_last_active_call() {
        let (mut owner, port) = ApplySendOwner::new();
        assert!(matches!(port.enter(), Err(StatementError::NotReady)));
        owner.open().unwrap();
        let first = port.enter().unwrap();
        let last = port.enter().unwrap();
        owner.close();
        assert!(matches!(port.enter(), Err(StatementError::NotReady)));
        drop(first);
        let deadline = Instant::now() + std::time::Duration::from_secs(1);
        assert!(owner.drain_until(deadline).await.is_err());
        assert!(!owner.is_drained());
        drop(last);
        owner.drain_until(deadline).await.unwrap();
        assert!(owner.is_drained());
        use novarocks_execution_types::failure::FailureProjection;
        let error = port.enter().err().expect("no new sends after drain");
        assert_eq!(error, StatementError::NotReady);
        assert_eq!(
            error.failure_fact().evidence(),
            novarocks_failure_types::FailureEvidence::Originating
        );
    }
}

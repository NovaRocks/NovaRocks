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

//! Keep the original captures until the close job has actually exited.
use super::writer::splits::SplitSupply;
use crate::delivery::StatementBackendHealthFailure;
use crate::runtime::ports::*;
use std::sync::Arc;
use tokio::sync::{Mutex, watch};
pub type Health = Result<(), StatementBackendHealthFailure>;
#[derive(Default)]
pub struct ReleaseInputs<A: Bindings> {
    pub originals: A::Originals,
}

pub struct ReleaseReport {
    pub health: Health,
}

impl<A: Bindings> ReleaseInputs<A> {
    /// Closes the sources of an execution that never started before it gives
    /// up the originals they were opened with.
    pub async fn run(slot: Arc<Mutex<Self>>, unstarted: Option<SplitSupply<A>>) -> ReleaseReport {
        if let Some(splits) = unstarted {
            splits.close_unstarted().await;
        }
        Self::release_with(slot, <A::Originals as ReleaseOriginals>::release).await
    }

    pub async fn release_with(
        slot: Arc<Mutex<Self>>,
        release: impl FnOnce(&mut A::Originals),
    ) -> ReleaseReport {
        let mut inputs = slot.lock().await;
        release(&mut inputs.originals);
        ReleaseReport { health: Ok(()) }
    }
}

/// Subscription before inspection allows the resource job to start either
/// before or after the writer (or its supervisor) has joined the release.
#[derive(Clone)]
pub struct ResourceExit(watch::Sender<Option<Health>>);
impl Default for ResourceExit {
    fn default() -> Self {
        Self(watch::channel(None).0)
    }
}
impl ResourceExit {
    #[cfg(all(feature = "test-support", novarocks_dev_controls))]
    pub fn confirmed(&self) -> bool {
        matches!(&*self.0.borrow(), Some(Ok(())))
    }
    pub async fn wait(&self) -> Health {
        let mut receiver = self.0.subscribe();
        receiver
            .wait_for(Option::is_some)
            .await
            .expect("the waiter owns a sender")
            .as_ref()
            .expect("observed resource exit")
            .clone()
    }
}

#[derive(Default)]
enum LocalRelease {
    #[default]
    Pending,
    Running,
    Joined(Health),
}

/// Progress is owned by the outer execution, including across writer failure.
#[derive(Default)]
pub struct Release {
    local: LocalRelease,
    nodes_settled: bool,
}

impl Release {
    pub fn begin(&mut self) -> bool {
        if !matches!(self.local, LocalRelease::Pending) {
            return false;
        }
        self.local = LocalRelease::Running;
        true
    }

    pub fn joined(&mut self, exit: &ResourceExit, result: Health) {
        self.local = LocalRelease::Joined(result);
        self.publish(exit);
    }

    pub fn nodes_settled(&mut self, exit: &ResourceExit) {
        self.nodes_settled = true;
        self.publish(exit);
    }

    fn publish(&self, exit: &ResourceExit) {
        if let LocalRelease::Joined(health) = &self.local
            && (self.nodes_settled || health.is_err())
        {
            exit.0.send_if_modified(|value| {
                if value.is_some() {
                    return false;
                }
                *value = Some(health.clone());
                true
            });
        }
    }
}

impl ResourceExit {
    pub fn unproven(&self, failure: StatementBackendHealthFailure) {
        self.0.send_if_modified(|result| {
            if result.is_some() {
                return false;
            }
            *result = Some(Err(failure));
            true
        });
    }
}

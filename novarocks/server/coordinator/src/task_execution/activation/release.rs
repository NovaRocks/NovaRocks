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

//! Release the exact captures on the data runtime. A job result does not prove its exit.

use super::super::split::pump::SplitPump;
use crate::{
    query_execution::{
        artifact::{ManifestBoundAttemptOriginals, TaskExecutionPreparedQuery},
        attempt_initialization::AttemptReady,
        internal_consumer::attempt_handoff::AttemptHandoffProducer,
        lifecycle_plan::AttemptCredentialStorage,
    },
    task_execution::{error::TaskExecutionError, profile_diagnostics::ProfileDiagnosticObserver},
};
use novarocks_query::api::StatementBackendHealthFailure;
use std::sync::Arc;
use tokio::sync::{Mutex, watch};

pub(crate) type Health = Result<(), StatementBackendHealthFailure>;

/// Only the activation and release jobs may touch these values. An unwind
/// during disposal leaves every remaining field in the original slot.
#[derive(Default)]
pub(crate) struct BackendOriginals {
    pub(crate) inputs: Option<ManifestBoundAttemptOriginals>,
    pub(crate) prepared: Option<TaskExecutionPreparedQuery>,
    pub(crate) credentials: Option<Arc<AttemptCredentialStorage>>,
    pub(crate) ready: Option<AttemptReady>,
    pub(crate) handoff: Option<AttemptHandoffProducer>,
    pub(crate) profile: Option<ProfileDiagnosticObserver>,
}

impl BackendOriginals {
    fn release(&mut self) {
        if let Some(handoff) = &mut self.handoff {
            handoff.retire_unclaimed();
        }
        drop(self.inputs.take());
        drop(self.prepared.take());
        drop(self.credentials.take());
        drop(self.ready.take());
        drop(self.handoff.take());
        drop(self.profile.take());
    }
}

#[derive(Default)]
pub(crate) struct ReleaseInputs {
    #[cfg(all(test, novarocks_dev_controls))]
    pub(crate) disposal_gate: Option<std::sync::Weak<crate::fixtures::recipe::ReadCloseGate>>,
    pub(crate) split: Option<Arc<SplitPump>>,
    pub(crate) originals: BackendOriginals,
}

pub(crate) struct ReleaseReport {
    pub(crate) close_error: Option<TaskExecutionError>,
    pub(crate) health: Health,
}

impl ReleaseInputs {
    /// A reported source error is distinct from inability to join the source.
    /// On an unproven exit leave all remaining captures with the supervisor.
    pub(crate) async fn run(slot: Arc<Mutex<Self>>) -> ReleaseReport {
        Self::close_and_release(slot, BackendOriginals::release).await
    }

    pub(super) async fn close_and_release(
        slot: Arc<Mutex<Self>>,
        release: impl FnOnce(&mut BackendOriginals),
    ) -> ReleaseReport {
        let mut inputs = slot.lock().await;
        let mut close_error = None;
        if let Some(split) = &inputs.split {
            if !split.has_started() {
                close_error = split.clone().close_unstarted().await.err();
            }
            if let Some(unresolved) = split.unresolved() {
                return ReleaseReport {
                    close_error,
                    health: Err(StatementBackendHealthFailure::actual_exit_unproven(
                        "split source close did not exit normally",
                        Arc::new(unresolved),
                    )),
                };
            }
        }
        drop(inputs.split.take());
        #[cfg(all(test, novarocks_dev_controls))]
        if let Some(gate) = inputs.disposal_gate.take().and_then(|gate| gate.upgrade()) {
            tokio::task::block_in_place(|| gate.wait());
        }
        release(&mut inputs.originals);
        ReleaseReport {
            close_error,
            health: Ok(()),
        }
    }
}

/// Subscription before inspection allows the resource job to start either
/// before or after the writer (or its supervisor) has joined the release.
#[derive(Clone)]
pub(crate) struct ResourceExit(watch::Sender<Option<Health>>);
impl ResourceExit {
    #[cfg(all(test, novarocks_dev_controls))]
    pub(crate) fn confirmed(&self) -> bool {
        matches!(&*self.0.borrow(), Some(Ok(())))
    }
    pub(crate) fn new() -> Self {
        Self(watch::channel(None).0)
    }
    pub(crate) async fn wait(&self) -> Health {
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
pub(crate) struct Release {
    local: LocalRelease,
    nodes_settled: bool,
}

impl Release {
    pub(crate) fn begin(&mut self) -> bool {
        if !matches!(self.local, LocalRelease::Pending) {
            return false;
        }
        self.local = LocalRelease::Running;
        true
    }

    pub(crate) fn joined(&mut self, exit: &ResourceExit, result: Health) {
        self.local = LocalRelease::Joined(result);
        self.publish(exit);
    }

    pub(crate) fn nodes_settled(&mut self, exit: &ResourceExit) {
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
    pub(crate) fn unproven(&self, failure: StatementBackendHealthFailure) {
        self.0.send_if_modified(|result| {
            if result.is_some() {
                return false;
            }
            *result = Some(Err(failure));
            true
        });
    }
}

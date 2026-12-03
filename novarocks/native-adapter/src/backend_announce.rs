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

//! Native transport supervision for one Backend membership advertisement.
//!
//! The Worker owns the one-way drain fact. This adapter only reads that fact
//! while it drives authenticated announcement over the Native process boundary;
//! it does not own membership, task admission, or any Worker lifecycle state.

use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use novarocks_execution_contract::{BackendProcessDescriptor, BackendReportedState};
use novarocks_proto_codec::membership::{BackendAnnounceRequest, BackendAnnounceResult};
use novarocks_types::NativeEndpoint;
use novarocks_worker::{WorkerDrainState, WorkerServingState};

use crate::{BackendDataRuntime, NativeRpcClient};

const ANNOUNCE_RPC_TIMEOUT: Duration = Duration::from_secs(3);

/// The Native transport supervisor for one immutable Backend process descriptor.
pub struct BackendAnnounceSupervisor {
    wake: Arc<(Mutex<AnnounceControl>, Condvar)>,
    join: Option<std::thread::JoinHandle<()>>,
}

#[derive(Default)]
struct AnnounceControl {
    changed: bool,
    stop: bool,
}

impl AnnounceControl {
    fn next_report(
        &self,
        state: WorkerServingState,
        sent_drain: bool,
    ) -> Option<BackendReportedState> {
        match state {
            WorkerServingState::Running if !self.stop => Some(BackendReportedState::Running),
            WorkerServingState::Draining if !self.stop || !sent_drain => {
                Some(BackendReportedState::Draining)
            }
            _ => None,
        }
    }
}

impl BackendAnnounceSupervisor {
    #[expect(
        clippy::disallowed_methods,
        reason = "The backend announce service owns its original worker; see ADR-0218."
    )]
    pub fn start(
        data_runtime: BackendDataRuntime,
        frontend_endpoint: NativeEndpoint,
        descriptor: BackendProcessDescriptor,
        serving: Arc<WorkerDrainState>,
        interval: Duration,
        initial_backoff: Duration,
        max_backoff: Duration,
        #[cfg(novarocks_dev_controls)] observe_startup: bool,
    ) -> std::io::Result<Self> {
        let wake = Arc::new((Mutex::new(AnnounceControl::default()), Condvar::new()));
        let thread_wake = Arc::clone(&wake);
        let join = std::thread::Builder::new()
            .name("backend-announce".to_string())
            .spawn(move || {
                novarocks_memory::attribution::roles::enter_registered_thread_role("native_rpc");
                let client =
                    NativeRpcClient::new_membership_endpoint(data_runtime, frontend_endpoint);
                let initial_backoff = initial_backoff.max(Duration::from_millis(1));
                let max_backoff = max_backoff.max(initial_backoff);
                let mut retry_delay = initial_backoff;
                let mut sent_drain = false;
                #[cfg(novarocks_dev_controls)]
                let mut observed_running = false;
                let (control, signal) = &*thread_wake;
                loop {
                    let reported_state = {
                        let mut control = control.lock().expect("backend announce wake lock");
                        loop {
                            if let Some(state) = control.next_report(serving.snapshot(), sent_drain)
                            {
                                control.changed = false;
                                break state;
                            }
                            if control.stop {
                                return;
                            }
                            control = signal.wait(control).expect("backend announce wake wait");
                        }
                    };
                    let request = BackendAnnounceRequest::new(
                        novarocks_proto_codec::membership::BackendProcessDescriptor::from_contract(
                            descriptor.clone(),
                        ),
                        reported_state,
                    )
                    .expect("backend process descriptor remains validated");
                    #[cfg(novarocks_dev_controls)]
                    if observe_startup
                        && !observed_running
                        && reported_state == BackendReportedState::Running
                    {
                        observed_running = true;
                        println!(
                            "{} pid={}",
                            novarocks_failpoint::observation_marker::BACKEND_FIRST_RUNNING_ANNOUNCE,
                            std::process::id(),
                        );
                    }
                    let next_delay = announce_once(
                        &client,
                        request,
                        interval,
                        initial_backoff,
                        max_backoff,
                        &mut retry_delay,
                    );
                    sent_drain |= reported_state == BackendReportedState::Draining;
                    let control = control.lock().expect("backend announce wake lock");
                    if !control.changed && !control.stop {
                        drop(
                            signal
                                .wait_timeout_while(control, next_delay, |control| {
                                    !control.changed && !control.stop
                                })
                                .expect("backend announce wake wait"),
                        );
                    }
                }
            })?;
        Ok(Self {
            wake,
            join: Some(join),
        })
    }

    /// The role publishes the Worker fact before waking this transport.
    pub fn serving_changed(&self) {
        let (control, signal) = &*self.wake;
        control.lock().expect("backend announce wake lock").changed = true;
        signal.notify_one();
    }

    pub fn stop(&mut self) -> Result<(), String> {
        let (control, signal) = &*self.wake;
        control.lock().expect("backend announce wake lock").stop = true;
        signal.notify_one();
        if let Some(join) = self.join.take() {
            join.join()
                .map_err(|_| "backend announce thread panicked".to_owned())?;
        }
        Ok(())
    }
}

fn announce_once(
    client: &NativeRpcClient,
    request: BackendAnnounceRequest,
    interval: Duration,
    initial_backoff: Duration,
    max_backoff: Duration,
    retry_delay: &mut Duration,
) -> Duration {
    match announce_request(client, request) {
        Ok(BackendAnnounceResult::Accepted { lease_ttl_ms }) => {
            *retry_delay = initial_backoff;
            interval.min(Duration::from_millis(lease_ttl_ms.saturating_div(3).max(1)))
        }
        Ok(BackendAnnounceResult::Rejected {
            reason,
            safe_detail,
        }) => {
            tracing::error!(?reason, %safe_detail, "backend announce rejected by frontend");
            let delay = *retry_delay;
            *retry_delay = retry_delay.saturating_mul(2).min(max_backoff);
            delay
        }
        Err(error) => {
            tracing::warn!(%error, "backend announce attempt failed");
            let delay = *retry_delay;
            *retry_delay = retry_delay.saturating_mul(2).min(max_backoff);
            delay
        }
    }
}

fn announce_request(
    client: &NativeRpcClient,
    request: BackendAnnounceRequest,
) -> Result<BackendAnnounceResult, String> {
    client
        .blocking_announce_backend_with_timeout(request.as_proto().clone(), ANNOUNCE_RPC_TIMEOUT)
        .and_then(|response| {
            BackendAnnounceResult::from_proto(response)
                .map_err(|error| format!("announce_backend response invalid: {error}"))
        })
}

#[cfg(test)]
mod tests {
    use super::{AnnounceControl, BackendReportedState, WorkerServingState};

    #[test]
    fn no_first_announce_without_startup_publication() {
        let mut control = AnnounceControl::default();
        assert_eq!(
            control.next_report(WorkerServingState::Starting, false),
            None
        );
        assert_eq!(
            control.next_report(WorkerServingState::StoppingBeforeReady, false),
            None
        );
        control.stop = true;
        assert_eq!(
            control.next_report(WorkerServingState::StoppingBeforeReady, false),
            None
        );
    }

    #[test]
    fn joined_announce_reports_an_unreported_drain_from_a_started_worker_once() {
        let mut control = AnnounceControl::default();
        assert_eq!(
            control.next_report(WorkerServingState::Running, false),
            Some(BackendReportedState::Running)
        );
        control.stop = true;
        assert_eq!(
            control.next_report(WorkerServingState::Running, false),
            None
        );
        assert_eq!(
            control.next_report(WorkerServingState::Draining, false),
            Some(BackendReportedState::Draining)
        );
        assert_eq!(
            control.next_report(WorkerServingState::Draining, true),
            None
        );
    }
}

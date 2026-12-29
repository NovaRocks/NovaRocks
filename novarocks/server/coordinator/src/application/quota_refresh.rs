// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! One serial refresh for every root in the coordinator's admission tree.

pub(crate) mod memory;

use super::workload_progress::ProgressExit;
use novarocks_query_admission::QueryAdmission;
use novarocks_resource_api::stop::StopToken;
use std::time::Duration;

// Design: ADR-0427 (docs/adr/ADR-0427-apply-cpu-and-physical-scan-quotas-at-admission.md)
pub(super) async fn run(
    admission: QueryAdmission,
    stopped: StopToken,
    #[cfg(test)] gate: Option<Gate>,
) -> ProgressExit {
    while !stopped.is_stopped() {
        let round = admission.begin_quota_refresh();
        #[cfg(test)]
        if let Some(gate) = &gate {
            let (resume, wait) = tokio::sync::oneshot::channel();
            if gate.send(resume).is_err() {
                return ProgressExit::Unexpected;
            }
            match wait.await {
                Ok(Step::Resume) => {}
                Ok(Step::Panic) => panic!("quota refresh failed during sampling"),
                Err(_) => return ProgressExit::Unexpected,
            }
        }
        round.finish();

        // Trino 484 uses a fixed delay after completion. A slow round never
        // causes overlapping reads or a burst of catch-up rounds.
        tokio::select! {
            biased;
            _ = stopped.stopped() => break,
            _ = tokio::time::sleep(Duration::from_millis(100)) => {}
        }
    }
    ProgressExit::Stopped
}

#[cfg(test)]
pub(super) type Gate = tokio::sync::mpsc::UnboundedSender<tokio::sync::oneshot::Sender<Step>>;

#[cfg(test)]
#[derive(Debug)]
pub(super) enum Step {
    Resume,
    Panic,
}

#[cfg(test)]
mod tests;

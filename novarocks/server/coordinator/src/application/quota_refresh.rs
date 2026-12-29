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

#[derive(Clone, Default)]
pub(crate) struct Applied(std::sync::Arc<std::sync::RwLock<Option<Coverage>>>);
#[derive(Clone)]
struct Coverage {
    summary: novarocks_query_admission::MemorySummary,
    members: std::sync::Arc<[memory::Member]>,
}

impl Applied {
    pub(crate) fn snapshot(&self) -> Option<serde_json::Value> {
        let applied = self.0.read().unwrap().clone()?;
        let now = std::time::Instant::now();
        Some(serde_json::json!({
            "version": applied.summary.version,
            "capacityBytes": applied.summary.capacity,
            "members": applied.members.iter().map(|member| serde_json::json!({
                "processId": member.process_id.to_string(),
                "membership": member.membership,
                "retained": member.retained,
                "lastSuccessAgeMillis":member.last_success.map(|at|now.saturating_duration_since(at).as_millis())
            })).collect::<Vec<_>>()
        }))
    }

    fn finish(&self, round: novarocks_query_admission::QuotaRefresh, input: memory::MemoryInput) {
        let summary = input.summary();
        round.finish_with_memory(summary, &|hi, lo| input.bytes(hi, lo));
        *self.0.write().unwrap() = Some(Coverage {
            summary,
            members: input.coverage(),
        });
    }

    pub(super) fn install(
        &self,
        admission: &QueryAdmission,
        mut source: memory::Source,
        sender: tokio::sync::oneshot::Sender<memory::Source>,
    ) -> Result<(), &'static str> {
        if source.is_closed() {
            return Err("cluster memory source closed before admission");
        }
        let input = source.current().expect("initial admission memory view");
        self.finish(admission.begin_membership_refresh(), input);
        if source.is_closed() || sender.send(source).is_err() {
            return Err("memory refresh stopped before handoff");
        }
        Ok(())
    }
}

// Design: ADR-0427 (docs/adr/ADR-0427-apply-cpu-and-physical-scan-quotas-at-admission.md)
pub(super) async fn run(
    admission: QueryAdmission,
    stopped: StopToken,
    input: Option<tokio::sync::oneshot::Receiver<memory::Source>>,
    applied: Applied,
    #[cfg(test)] gate: Option<Gate>,
) -> ProgressExit {
    let mut source = match input {
        None => None,
        Some(rx) => tokio::select! {
            biased;
            _ = stopped.stopped() => return ProgressExit::Stopped,
            result = rx => match result {
                Ok(source) => Some(source),
                Err(_) => return ProgressExit::Unexpected,
            }
        },
    };
    while !stopped.is_stopped() {
        if source.as_ref().is_some_and(memory::Source::is_closed) {
            return if stopped.is_stopped() {
                ProgressExit::Stopped
            } else {
                ProgressExit::Unexpected
            };
        }
        let view = source.as_mut().and_then(memory::Source::current);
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
        match view {
            Some(input) => applied.finish(round, input),
            None => round.finish(),
        }

        // A membership wakeup cannot postpone the next regular recovery.
        let next = tokio::time::sleep(Duration::from_millis(100));
        tokio::pin!(next);
        loop {
            tokio::select! {
                biased;
                _ = stopped.stopped() => return ProgressExit::Stopped,
                _ = &mut next => break,
                change = async { source.as_mut().unwrap().changed().await }, if source.is_some() => {
                    match change {
                        Err(_) if stopped.is_stopped() => return ProgressExit::Stopped,
                        Err(_) => return ProgressExit::Unexpected,
                        Ok(memory::Change::Membership) => {
                            if let Some(view) = source.as_mut().and_then(memory::Source::current) {
                                applied.finish(admission.begin_membership_refresh(),view);
                            }
                        }
                        Ok(memory::Change::Publication) => {}
                    }
                }
            }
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

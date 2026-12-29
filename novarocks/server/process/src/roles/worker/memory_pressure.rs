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

//! One serial pressure loop for the lifetime of the original Worker.
use super::{
    Duration, Instant, RoleStop, WorkerApplicationError, WorkerApplicationErrorKind,
    role_stop_channel,
};
use novarocks_node_management::role_stop::RoleStopRequest;
use tokio::task::JoinHandle;

const PERIOD: Duration = Duration::from_millis(100);

/// Stay on the original grid, skipping elapsed slots without a catch-up burst.
fn next_delay(elapsed: Duration) -> Duration {
    let remainder = elapsed.as_nanos() % PERIOD.as_nanos();
    PERIOD - Duration::from_nanos(remainder as u64)
}

#[derive(Clone)]
pub(super) struct Stop {
    role: RoleStop,
    local: RoleStop,
}

impl Stop {
    fn open(&self) -> bool {
        self.role.requested_at().is_none() && self.local.requested_at().is_none()
    }

    async fn wait(&self) {
        tokio::select! {
            _ = self.role.wait() => {},
            _ = self.local.wait() => {},
        }
    }
}

type Result = std::result::Result<(), WorkerApplicationError>;

pub(super) struct Supervisor {
    disk: Option<std::sync::Arc<novarocks_fs::file_system_cache::disk::DiskStore>>,
    request: RoleStopRequest,
    task: JoinHandle<Result>,
    #[cfg(novarocks_dev_controls)]
    pages: Option<pages::Owner>,
}

fn join_error(error: tokio::task::JoinError) -> WorkerApplicationError {
    WorkerApplicationError::new(
        WorkerApplicationErrorKind::Shutdown,
        format!("join Worker memory pressure sampling: {error}"),
    )
}

impl Supervisor {
    #[expect(
        clippy::disallowed_methods,
        reason = "The original Worker retains both joins through its absolute shutdown deadline."
    )]
    pub(super) fn start(role: &RoleStop, mut cycle: impl FnMut(&Stop) + Send + 'static) -> Self {
        let (request, local) = role_stop_channel();
        let stop = Stop {
            role: role.clone(),
            local,
        };
        let task = tokio::spawn(async move {
            let mut scheduled = tokio::time::Instant::now();
            loop {
                tokio::select! {
                    biased;
                    _ = stop.wait() => return Ok(()),
                    _ = tokio::time::sleep_until(scheduled) => {}
                }
                let signal = stop.clone();
                // One blocking call at a time. Stop never abandons its join.
                cycle = tokio::task::spawn_blocking(move || {
                    if signal.open() {
                        cycle(&signal);
                    }
                    cycle
                })
                .await
                .map_err(join_error)?;
                let now = tokio::time::Instant::now();
                scheduled = now + next_delay(now.duration_since(scheduled));
            }
        });
        Self {
            request,
            disk: None,
            task,
            #[cfg(novarocks_dev_controls)]
            pages: None,
        }
    }

    pub(super) fn stop(&self) {
        if let Some(store) = &self.disk {
            store.stop();
        }
        self.request.request();
        #[cfg(novarocks_dev_controls)]
        if let Some(pages) = &self.pages {
            pages.stop();
        }
    }

    pub(super) fn exited(&self) -> bool {
        self.task.is_finished()
    }

    pub(super) async fn finish_before(&mut self, deadline: Instant) -> Option<Result> {
        let outcome = tokio::time::timeout_at(deadline.into(), &mut self.task)
            .await
            .ok()?;
        let result = outcome.unwrap_or_else(|error| Err(join_error(error)));
        #[cfg(novarocks_dev_controls)]
        let result = if let Some(pages) = &mut self.pages {
            let cleanup = pages.finish_before(deadline).await?;
            match (result, cleanup) {
                (Err(error), Err(cleanup)) => Err(WorkerApplicationError::new(
                    WorkerApplicationErrorKind::Shutdown,
                    format!("{error}; page action cleanup: {cleanup}"),
                )),
                (primary, cleanup) => primary.and(cleanup),
            }
        } else {
            result
        };
        (Instant::now() < deadline).then_some(result)
    }
}

use novarocks_cluster_types::WorkerProcessId;
use novarocks_memory::{
    LocalMemoryManager, MemoryPool,
    observe::AllocatorSample,
    pressure::{self, InitialReading, PressureSample, PurgeError, PurgeOutcome},
    protection::WorkerMemoryLayout,
};
use novarocks_worker::{ProcessMemoryProtection, WorkerTaskControl};
use std::sync::Arc;

struct Worker {
    process: WorkerProcessId,
    task_control: WorkerTaskControl,
    memory: Arc<LocalMemoryManager>,
}

struct History {
    previous_target: u64,
    last_submission: Option<Instant>,
}

struct Controller {
    disk: Option<Arc<novarocks_fs::file_system_cache::disk::DiskStore>>,
    layout: WorkerMemoryLayout,
    pool: Arc<MemoryPool>,
    history: History,
}

impl Controller {
    fn read(&self, allocator: AllocatorSample) -> PressureSample {
        PressureSample {
            allocator,
            accounted_bytes: Some(self.pool.accounted_bytes()),
            outstanding_growth_bytes: Some(self.pool.outstanding_growth_bytes()),
            residual_bytes: Some(self.pool.residual_bytes()),
        }
    }

    fn tick(
        &mut self,
        stop: &Stop,
        now: impl FnOnce() -> Instant,
        mut sample: impl FnMut() -> AllocatorSample,
        purge: impl FnOnce() -> std::result::Result<(), PurgeError>,
        protect: impl FnOnce(u64, u64) -> ProcessMemoryProtection,
    ) -> Option<(
        pressure::PressureDecision,
        Duration,
        Option<ProcessMemoryProtection>,
    )> {
        if !stop.open() {
            return None;
        }
        let before = self.read(sample());
        if !stop.open() {
            return None;
        }
        let mut elapsed = Duration::ZERO;
        let reading = pressure::classify(self.layout, &before);
        if let Some(store) = &self.disk {
            match reading {
                InitialReading::Purge => store.set_pressure(true),
                InitialReading::Direct => store.set_pressure(false),
                InitialReading::Unavailable => {}
            }
        }
        let outcome = if reading == InitialReading::Purge {
            let started = Instant::now();
            let result = purge();
            elapsed = started.elapsed();
            if !stop.open() {
                return None;
            }
            match result {
                Ok(()) => PurgeOutcome::Succeeded(self.read(sample())),
                Err(error) => PurgeOutcome::Failed(error),
            }
        } else {
            PurgeOutcome::NotRequested
        };
        if !stop.open() {
            return None;
        }
        let decision = pressure::decide(
            self.layout,
            self.pool.capacity_bytes(),
            self.history.previous_target,
            self.history.last_submission,
            now(),
            before,
            outcome,
        );
        stop.role.before_stop(|| {
            stop.local.before_stop(|| {
                self.pool
                    .publish_capacity_bytes(decision.effective_capacity_bytes);
                self.history.previous_target = decision.next_previous_target_bytes();
            })
        })??;
        let protection = decision
            .protection_resident_bytes
            .filter(|_| stop.open())
            .map(|resident| protect(self.layout.process_bound_bytes(), resident));
        if let Some(submission) = protection
            .as_ref()
            .and_then(|result| result.submission.as_ref())
        {
            self.history.last_submission = Some(submission.at);
        }
        Some((decision, elapsed, protection))
    }
}

use novarocks_worker_server::worker_metrics::WorkerPressureObservation;

pub(super) fn install(
    role: &RoleStop,
    host: &super::WorkerApplicationHost,
    memory: Arc<LocalMemoryManager>,
    observation: WorkerPressureObservation,
    disk: Option<std::sync::Arc<novarocks_fs::file_system_cache::disk::DiskStore>>,
) -> Supervisor {
    let worker = Worker {
        process: host.process_descriptor().process_id(),
        task_control: host.memory_task_control(),
        memory,
    };
    let layout = observation.layout;
    let mut controller = Controller {
        disk: disk.clone(),
        layout,
        pool: worker
            .memory
            .pool_handle()
            .expect("Worker prepared with local pool"),
        history: History {
            previous_target: layout.pool_capacity_bytes(),
            last_submission: None,
        },
    };
    #[cfg(novarocks_dev_controls)]
    let (origin, controls) = host.memory_test_observation();
    #[cfg(novarocks_dev_controls)]
    let (pages, sampler) = pages::install(role, host, layout, origin, &worker.memory);
    #[cfg(novarocks_dev_controls)]
    let mut cycle = 0u64;
    let supervisor = Supervisor::start(role, move |stop| {
        #[cfg(novarocks_dev_controls)]
        let started = Instant::now();
        #[cfg(novarocks_dev_controls)]
        let mut samples = [None; 2];
        #[cfg(novarocks_dev_controls)]
        let mut sample_count = 0;
        if let Some((decision, elapsed, protection)) = controller.tick(
            stop,
            Instant::now,
            || {
                #[cfg(novarocks_dev_controls)]
                let begin = Instant::now();
                let sample = crate::memory_observation::sample_allocator();
                #[cfg(novarocks_dev_controls)]
                {
                    samples[sample_count] = Some((begin, Instant::now()));
                    sample_count += 1;
                }
                sample
            },
            crate::memory_observation::purge_all_arenas,
            |limit, resident| {
                let result = worker.task_control.protect_process_memory(
                    worker.process,
                    &worker.memory,
                    limit,
                    resident,
                    || stop.open(),
                );
                #[cfg(novarocks_dev_controls)]
                if let (Some(sampler), Some(target), Some(submission)) =
                    (&sampler, result.selected, result.submission)
                {
                    sampler.submitted(target.task.query_execution_id(), submission.at);
                }
                result
            },
        ) {
            if let Some(report) = &protection {
                tracing::warn!(
                    process=%worker.process,
                    bound_bytes=layout.process_bound_bytes(),
                    resident_after_purge_bytes=?decision.protection_resident_bytes,
                    purge_micros=elapsed.as_micros() as u64,
                    candidates=report.candidates.len(),
                    outcome=?report.outcome, submission=?report.submission,
                    "Worker memory pressure after reclamation"
                );
            }
            #[cfg(novarocks_dev_controls)]
            if let Some(controls) = &controls {
                cycle += 1;
                evidence::publish(
                    controls,
                    evidence::Cycle {
                        origin,
                        started,
                        samples,
                        cycle,
                    },
                    worker.process,
                    &decision,
                    elapsed,
                    protection.as_ref(),
                );
            }
            observation.publish(decision, worker.process, protection);
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(sampler) = &sampler {
            sampler.completed_cycle();
        }
    });
    Supervisor {
        disk,
        #[cfg(novarocks_dev_controls)]
        pages,
        ..supervisor
    }
}

#[cfg(novarocks_dev_controls)]
mod pages;

#[cfg(novarocks_dev_controls)]
mod evidence;

#[cfg(test)]
mod tests;

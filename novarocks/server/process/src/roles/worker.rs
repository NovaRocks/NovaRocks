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

//! Production supervision for the Backend role.

use std::time::{Duration, Instant};

use novarocks_worker_rpc::WorkerDataRuntime;
use novarocks_worker_server::worker_application::{
    WorkerApplicationError, WorkerApplicationErrorKind, WorkerApplicationHost, WorkerServerConfig,
};

use novarocks_node_management::role_stop::{RoleStop, RoleStopRequest, role_stop_channel};

use crate::scan_io::ScanIoServices;

mod graceful_shutdown;
mod memory_pressure;
#[cfg(test)]
mod test_support;
#[cfg(test)]
mod tests;

const SUPERVISION_POLL_INTERVAL: Duration = Duration::from_millis(50);

pub(crate) struct WorkerShutdown {
    pub(crate) disk: Option<std::sync::Arc<novarocks_fs::file_system_cache::disk::DiskStore>>,
    pub(crate) signal: RoleStop,
    pub(crate) graceful: GracefulShutdown,
    pub(crate) activity: Option<novarocks_worker::WorkerLocalActivity>,
}

/// A completed graceful shutdown stops the role through its ordinary request.
#[derive(Clone)]
pub(crate) struct GracefulShutdown {
    pub(crate) request: RoleStopRequest,
    pub(crate) grace_period: Duration,
}

/// Runs one already-composed Backend role until its process owner requests
/// shutdown or one of the host-owned listeners reports a failure.
#[expect(
    clippy::disallowed_methods,
    reason = "The role supervisor owns the original BE startup and shutdown joins."
)]
pub(crate) async fn run_until_shutdown(
    config: WorkerServerConfig,
    data_runtime: WorkerDataRuntime,
    scan_io: ScanIoServices,
    stop: &mut WorkerShutdown,
    events: &crate::supervisor::RoleEvents,
) -> Result<(), WorkerApplicationError> {
    let shutdown = &mut stop.signal;
    let graceful = &stop.graceful;
    let management_stop = shutdown.clone();
    let local_memory = config.local_memory.clone();
    let pressure = config.process_memory.pressure.clone().ok_or_else(|| {
        WorkerApplicationError::new(
            WorkerApplicationErrorKind::Configuration,
            "missing Worker memory pressure layout".to_owned(),
        )
    })?;
    if !config
        .primary_http
        .initialize_authentication(config.node_version.as_str(), shutdown)
        .await
        .map_err(|e| WorkerApplicationError::new(WorkerApplicationErrorKind::Start, e))?
    {
        return Ok(());
    }
    let mut host = tokio::task::spawn_blocking(move || {
        WorkerApplicationHost::prepare(config, data_runtime, Some(management_stop))
    })
    .await
    .map_err(|error| {
        WorkerApplicationError::new(
            WorkerApplicationErrorKind::Start,
            format!("join backend role preparation: {error}"),
        )
    })??;

    let activity = host.local_activity();
    events.observe_worker(shutdown, activity.clone());
    stop.activity = Some(activity);
    host.start_refresh();
    let pressure =
        memory_pressure::install(shutdown, &host, local_memory, pressure, stop.disk.clone());
    supervise(
        host,
        pressure,
        scan_io,
        shutdown,
        graceful,
        Duration::from_secs(30),
    )
    .await
}

#[expect(
    clippy::disallowed_methods,
    reason = "The Worker supervisor retains the original notification and shutdown joins."
)]
async fn supervise(
    mut host: WorkerApplicationHost,
    mut pressure: memory_pressure::Supervisor,
    scan_io: ScanIoServices,
    shutdown: &RoleStop,
    graceful: &GracefulShutdown,
    final_window: Duration,
) -> Result<(), WorkerApplicationError> {
    let (memory_stop_request, memory_stop) = role_stop_channel();
    let mut memory_task = host
        .take_memory_notification_pump()
        .map(|pump| tokio::spawn(async move { pump.run_until(memory_stop.wait()).await }));
    #[cfg(novarocks_dev_controls)]
    let ready = host
        .hold_role_test_point(novarocks_node_management::role_test_control::BEFORE_READY)
        .await
        .and_then(|()| decide_ready(&mut host, shutdown));
    #[cfg(not(novarocks_dev_controls))]
    let ready = decide_ready(&mut host, shutdown);
    #[cfg(novarocks_dev_controls)]
    let ready = if matches!(ready, Ok(true)) {
        host.release_shared_panic().await.map(|()| true)
    } else {
        ready
    };
    let serving = host.serving_observation();
    let activity = host.local_activity();
    let graceful_wait = graceful_shutdown::wait(
        || serving.snapshot().announces_shutdown(),
        graceful.grace_period,
        || activity.active_node_executions(),
        activity.wait_for_local_work_exit(),
    );
    tokio::pin!(graceful_wait);
    let mut graceful_done = false;
    let primary = match ready {
        Err(error) => Err(error),
        Ok(false) => {
            tracing::info!(
                reason = "shutdown_signal",
                "backend supervision is stopping"
            );
            Ok(())
        }
        Ok(true) => loop {
            tokio::select! {
                _ = shutdown.wait() => {
                    tracing::info!(reason = "shutdown_signal", "backend supervision is stopping");
                    break Ok(());
                }
                _ = &mut graceful_wait, if !graceful_done => {
                    graceful_done = true;
                    tracing::info!("graceful shutdown completed; requesting the role stop");
                    graceful.request.request();
                }
                _ = tokio::time::sleep(SUPERVISION_POLL_INTERVAL) => {
                    if pressure.exited() && shutdown.requested_at().is_none() {
                        break Err(WorkerApplicationError::new(
                            WorkerApplicationErrorKind::Shutdown,
                            "Worker memory pressure sampling exited before role drain",
                        ));
                    }
                    if memory_task.as_ref().is_some_and(|task| task.is_finished()) {
                        let task = memory_task.take().expect("finished memory notification task");
                        let outcome = memory_notification_exit(task.await);
                        break outcome.and_then(|()| Err(WorkerApplicationError::new(
                            WorkerApplicationErrorKind::Shutdown,
                            "Worker memory notification exited before role drain",
                        )));
                    }
                    match host.poll_failure() {
                        Ok(Some(error)) | Err(error) => {
                            tracing::error!(
                                reason = "supervised_failure",
                                %error,
                                "backend supervision is stopping"
                            );
                            break Err(error);
                        }
                        Ok(None) => {}
                    }
                }
            }
        },
    };
    let decided_at = shutdown.requested_at().unwrap_or_else(Instant::now);
    pressure.stop();
    let report = |until, failure| {
        shutdown.begin_final(novarocks_node_management::role_stop::FinalStop {
            deadline: until,
            failure,
        })
    };

    let local_limit = decided_at + activity.termination().timeout();
    report(local_limit + final_window, primary.is_err());
    let drain = host.begin_drain(decided_at);
    #[cfg(novarocks_dev_controls)]
    let drain = match drain {
        Ok(()) => {
            host.hold_role_test_point(
                novarocks_node_management::role_test_control::AFTER_WORKER_DRAIN,
            )
            .await
        }
        Err(error) => Err(error),
    };
    let primary = match primary {
        Ok(()) => match host.poll_failure() {
            Ok(Some(error)) | Err(error) => Err(error),
            Ok(None) => Ok(()),
        },
        Err(error) => Err(error),
    };
    scan_io.close_admission();
    // Replay retention is released only after actual listener closure. It
    // is not local activity and cannot be a precondition for this join.
    if drain.is_ok() {
        let _ =
            tokio::time::timeout_at(local_limit.into(), activity.wait_for_local_work_exit()).await;
    }
    let deadline = report(
        Instant::now().min(local_limit) + final_window,
        primary.is_err() || drain.is_err(),
    );
    #[cfg(novarocks_dev_controls)]
    let primary = match host.hold_listener_join().await {
        Ok(()) => primary,
        Err(error) => primary.and(Err(error)),
    };
    let primary = combine(primary, host.stop_refresh().await);
    let shutdown_host = async {
        tokio::task::spawn_blocking(move || host.shutdown_before(Some(deadline)))
            .await
            .map_err(|error| {
                WorkerApplicationError::new(
                    WorkerApplicationErrorKind::Shutdown,
                    format!("join backend role shutdown: {error}"),
                )
            })
            .unwrap_or_else(|error| Some(Err(error)))
    };
    let (stopped, pressure_exit) = tokio::join!(shutdown_host, pressure.finish_before(deadline));
    let (Some(stopped), Some(pressure_exit)) = (stopped, pressure_exit) else {
        // The process clock already owns exit. This is not a physical receipt.
        return std::future::pending().await;
    };
    memory_stop_request.request();
    let memory_stopped = match memory_task {
        Some(task) => memory_notification_exit(task.await),
        None => Ok(()),
    };
    combine(
        combine(primary, drain),
        combine(combine(stopped, pressure_exit), memory_stopped),
    )
}

fn memory_notification_exit(
    result: Result<std::io::Result<()>, tokio::task::JoinError>,
) -> Result<(), WorkerApplicationError> {
    let error = match result {
        Ok(Ok(())) => return Ok(()),
        Ok(Err(error)) => error.to_string(),
        Err(error) => error.to_string(),
    };
    Err(WorkerApplicationError::new(
        WorkerApplicationErrorKind::Shutdown,
        format!("Worker memory notification failed: {error}"),
    ))
}

fn decide_ready(
    host: &mut WorkerApplicationHost,
    shutdown: &RoleStop,
) -> Result<bool, WorkerApplicationError> {
    let ready = shutdown.before_stop(|| {
        if let Some(error) = host.poll_failure()? {
            return Err(error);
        }
        if !host.publish_ready() {
            return Err(WorkerApplicationError::new(
                WorkerApplicationErrorKind::Readiness,
                "Worker startup publication was already decided",
            ));
        }
        Ok(())
    });
    if let Some(result) = ready {
        result?;
        println!("{}", host.ready_marker());
        Ok(true)
    } else {
        Ok(false)
    }
}

fn combine(
    primary: Result<(), WorkerApplicationError>,
    cleanup: Result<(), WorkerApplicationError>,
) -> Result<(), WorkerApplicationError> {
    match (primary, cleanup) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(primary), Ok(())) => Err(primary),
        (Ok(()), Err(cleanup)) => Err(cleanup),
        (Err(primary), Err(cleanup)) => Err(primary.with_cleanup_context(cleanup)),
    }
}

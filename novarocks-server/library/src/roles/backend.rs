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

use std::sync::Arc;
use std::time::{Duration, Instant};

use novarocks_native_adapter::BackendDataRuntime;
use novarocks_native_adapter::backend_application::{
    BackendApplicationError, BackendApplicationErrorKind, BackendApplicationHost,
    BackendServerConfig,
};

use novarocks_native_adapter::role_stop::RoleStop;

use crate::scan_io::ScanIoServices;

const SUPERVISION_POLL_INTERVAL: Duration = Duration::from_millis(50);
const MEMORY_MAINTENANCE_BATCH: usize = 256;

/// Runs one already-composed Backend role until its process owner requests
/// shutdown or one of the host-owned listeners reports a failure.
#[expect(
    clippy::disallowed_methods,
    reason = "The role supervisor owns the original BE startup and shutdown joins."
)]
pub async fn run_until_shutdown(
    config: BackendServerConfig,
    data_runtime: BackendDataRuntime,
    scan_io: ScanIoServices,
    shutdown: &RoleStop,
) -> Result<(), BackendApplicationError> {
    let memory = Arc::clone(&config.memory_authority);
    let management_stop = shutdown.clone();
    let mut host = tokio::task::spawn_blocking(move || {
        BackendApplicationHost::prepare(config, data_runtime, Some(management_stop))
    })
    .await
    .map_err(|error| {
        BackendApplicationError::new(
            BackendApplicationErrorKind::Start,
            format!("join backend role preparation: {error}"),
        )
    })??;

    #[cfg(novarocks_dev_controls)]
    let ready = host
        .hold_role_test_point(novarocks_native_adapter::role_test_control::BEFORE_READY)
        .await
        .and_then(|()| decide_ready(&mut host, shutdown));
    #[cfg(not(novarocks_dev_controls))]
    let ready = decide_ready(&mut host, shutdown);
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
                _ = tokio::time::sleep(SUPERVISION_POLL_INTERVAL) => match host.poll_failure() {
                    Ok(Some(error)) | Err(error) => {
                        tracing::error!(
                            reason = "supervised_failure",
                            %error,
                            "backend supervision is stopping"
                        );
                        break Err(error);
                    }
                    Ok(None) => {
                        // Reclaim stopped funding domains even between queries.
                        let coverage = memory.maintain(MEMORY_MAINTENANCE_BATCH);
                        host.reconsider_exchange_work_refunds(&coverage);
                    }
                },
            }
        },
    };
    let decided_at = shutdown.requested_at().unwrap_or_else(Instant::now);
    let drain = host.begin_drain(decided_at);
    #[cfg(novarocks_dev_controls)]
    let drain = match drain {
        Ok(()) => {
            host.hold_role_test_point(
                novarocks_native_adapter::role_test_control::AFTER_WORKER_DRAIN,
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
    let stopped = tokio::task::spawn_blocking(move || host.shutdown())
        .await
        .map_err(|error| {
            BackendApplicationError::new(
                BackendApplicationErrorKind::Shutdown,
                format!("join backend role shutdown: {error}"),
            )
        })
        .and_then(|stopped| stopped);
    combine(combine(primary, drain), stopped)
}

fn decide_ready(
    host: &mut BackendApplicationHost,
    shutdown: &RoleStop,
) -> Result<bool, BackendApplicationError> {
    let ready = shutdown.before_stop(|| {
        if let Some(error) = host.poll_failure()? {
            return Err(error);
        }
        if !host.publish_ready() {
            return Err(BackendApplicationError::new(
                BackendApplicationErrorKind::Readiness,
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
    primary: Result<(), BackendApplicationError>,
    cleanup: Result<(), BackendApplicationError>,
) -> Result<(), BackendApplicationError> {
    match (primary, cleanup) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(primary), Ok(())) => Err(primary),
        (Ok(()), Err(cleanup)) => Err(cleanup),
        (Err(primary), Err(cleanup)) => Err(primary.with_cleanup_context(cleanup)),
    }
}

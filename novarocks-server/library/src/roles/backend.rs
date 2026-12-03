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

//! Production supervision for the native Backend role.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use novarocks_native_adapter::BackendDataRuntime;
use novarocks_native_adapter::backend_application::{
    BackendApplicationError, BackendApplicationHost, BackendServerConfig,
};

use crate::scan_io::ScanIoServices;

const SUPERVISION_POLL_INTERVAL: Duration = Duration::from_millis(50);
const MEMORY_MAINTENANCE_BATCH: usize = 256;

/// Runs one already-composed Backend role until its process owner requests
/// shutdown or one of the host-owned listeners reports a failure.
pub async fn run_until_shutdown<F>(
    config: BackendServerConfig,
    data_runtime: BackendDataRuntime,
    scan_io: ScanIoServices,
    shutdown: F,
) -> Result<(), BackendApplicationError>
where
    F: Future<Output = ()> + Send,
{
    let memory = Arc::clone(&config.memory_authority);
    let mut host = BackendApplicationHost::open(config, data_runtime)?;
    tokio::pin!(shutdown);

    let ready = tokio::select! {
        biased;
        _ = &mut shutdown => false,
        _ = std::future::ready(()) => {
            println!("{}", host.ready_marker());
            true
        }
    };
    let primary = if ready {
        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    // Which of the two reasons stopped this backend is the first
                    // thing anyone reading a torn-down cluster's logs needs, and
                    // it is not recoverable from the shutdown sequence itself.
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
                        memory.maintain(MEMORY_MAINTENANCE_BATCH);
                    }
                },
            }
        }
    } else {
        tracing::info!(
            reason = "shutdown_signal",
            "backend supervision is stopping"
        );
        Ok(())
    };
    let primary = match primary {
        Ok(()) => match host.poll_failure() {
            Ok(Some(error)) | Err(error) => Err(error),
            Ok(None) => Ok(()),
        },
        Err(error) => Err(error),
    };
    host.begin_drain();
    scan_io.close_admission();
    match (primary, host.shutdown()) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(primary), Ok(())) => Err(primary),
        (Ok(()), Err(shutdown)) => Err(shutdown),
        (Err(primary), Err(shutdown)) => Err(primary.with_cleanup_context(shutdown)),
    }
}

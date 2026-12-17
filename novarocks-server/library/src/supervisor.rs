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

use std::future::Future;

use anyhow::anyhow;
use novarocks_native_adapter::role_stop::{RoleStop, RoleStopRequest, role_stop_channel};
use tokio::{runtime::Handle, task::JoinHandle};

mod final_stop;
pub(crate) use final_stop::{ProcessOwner, RoleEvents};

pub(crate) struct ProcessTermination {
    request: RoleStopRequest,
    stop: RoleStop,
    observer: JoinHandle<()>,
}

impl ProcessTermination {
    #[cfg_attr(
        not(test),
        expect(
            clippy::disallowed_methods,
            reason = "The process owner joins its signal observer."
        )
    )]
    pub(crate) fn start(
        runtime: &Handle,
        signal: impl Future<Output = ()> + Send + 'static,
    ) -> Self {
        let (request, stop) = role_stop_channel();
        let observed = request.clone();
        let observer = runtime.spawn(async move {
            signal.await;
            observed.request();
            tracing::info!(
                pid = std::process::id(),
                "{}",
                novarocks_observation_markers::ROLE_TERMINATION_OBSERVED,
            );
        });
        Self {
            request,
            stop,
            observer,
        }
    }

    pub(crate) fn observe_final(&mut self, events: &RoleEvents) {
        events.observe(&mut self.stop);
    }

    pub(crate) fn stop(&self) -> RoleStop {
        self.stop.clone()
    }

    pub(crate) fn request(&self) -> RoleStopRequest {
        self.request.clone()
    }

    pub(crate) async fn join(self) -> anyhow::Result<()> {
        self.observer.abort();
        match self.observer.await {
            Ok(()) => Ok(()),
            Err(error) if error.is_cancelled() => Ok(()),
            Err(error) => Err(anyhow!("join process termination observer: {error}")),
        }
    }
}

type RoleJobResult = anyhow::Result<()>;

enum PrimaryRole {
    Coordinator(RoleJobResult),
    Backend(RoleJobResult),
    Shutdown,
}

fn role_outcome(role: &str, result: RoleJobResult) -> Result<(), String> {
    match result {
        Ok(()) => Ok(()),
        Err(error) => Err(format!("{role} role failed: {error:#}")),
    }
}

fn unexpected_exit(role: &str, result: Result<(), String>) -> String {
    match result {
        Ok(()) => format!("{role} role stopped unexpectedly"),
        Err(error) => error,
    }
}

/// Run the normal coordinator and backend applications as one supervised process.
///
/// The first role failure (or termination signal) is the sole shutdown
/// authority. A normal termination drains the coordinator before it stops the
/// backend, preserving the deployable FE/BE shutdown ordering even in the
/// all-in-one test topology.
pub async fn supervise_all_in_one<Coordinator, Backend, Shutdown>(
    coordinator: Coordinator,
    backend: Backend,
    coordinator_stop_tx: RoleStopRequest,
    backend_stop_tx: RoleStopRequest,
    shutdown: Shutdown,
) -> anyhow::Result<()>
where
    Coordinator: Future<Output = anyhow::Result<()>>,
    Backend: Future<Output = anyhow::Result<()>>,
    Shutdown: Future<Output = ()>,
{
    // Design: ADR-0108 (docs/adr/ADR-0108-native-role-launch-and-management-surfaces.md)
    tokio::pin!(coordinator);
    tokio::pin!(backend);
    let primary = tokio::select! {
        biased;
        _ = shutdown => PrimaryRole::Shutdown,
        result = &mut coordinator => PrimaryRole::Coordinator(result),
        result = &mut backend => PrimaryRole::Backend(result),
    };
    match primary {
        PrimaryRole::Coordinator(result) => {
            let primary = unexpected_exit("coordinator", role_outcome("coordinator", result));
            backend_stop_tx.request();
            match role_outcome("backend cleanup", backend.await) {
                Ok(()) => Err(anyhow!(primary)),
                Err(cleanup) => Err(anyhow!("{primary}; cleanup: {cleanup}")),
            }
        }
        PrimaryRole::Backend(result) => {
            let primary = unexpected_exit("backend", role_outcome("backend", result));
            coordinator_stop_tx.request();
            match role_outcome("coordinator cleanup", coordinator.await) {
                Ok(()) => Err(anyhow!(primary)),
                Err(cleanup) => Err(anyhow!("{primary}; cleanup: {cleanup}")),
            }
        }
        PrimaryRole::Shutdown => {
            // The FE owns admission. Let it stop new work and finish (or apply
            // its own deadline cancellation) before withdrawing BE execution.
            coordinator_stop_tx.request();
            let coordinator = role_outcome("coordinator cleanup", coordinator.await);
            backend_stop_tx.request();
            let backend = role_outcome("backend cleanup", backend.await);
            match (coordinator, backend) {
                (Ok(()), Ok(())) => Ok(()),
                (Err(coordinator), Ok(())) => Err(anyhow!("{coordinator}")),
                (Ok(()), Err(backend)) => Err(anyhow!("{backend}")),
                (Err(coordinator), Err(backend)) => {
                    Err(anyhow!("{coordinator}; cleanup: {backend}"))
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::{ProcessTermination, role_stop_channel, supervise_all_in_one};

    #[test]
    fn supervisor_remembers_stop_while_synchronous_startup_is_paused() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let (signal_tx, signal_rx) = tokio::sync::oneshot::channel();
        let termination = ProcessTermination::start(runtime.handle(), async {
            signal_rx.await.expect("test delivers signal");
        });
        let role = termination.stop();
        assert_eq!(role.before_stop(|| 42), Some(42));
        signal_tx.send(()).expect("observer installed");
        runtime.block_on(role.wait());
        let first = role.requested_at().expect("role received stop");
        assert_eq!(
            role.before_stop(|| panic!("cannot publish after stop")),
            None::<()>
        );
        termination.request().request();
        assert_eq!(role.requested_at(), Some(first));
        runtime
            .block_on(termination.join())
            .expect("observer joined");
    }

    #[test]
    fn coordinator_failure_stops_backend_before_returning() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        runtime.block_on(async {
            let (coordinator_stop_tx, _coordinator_stop_rx) = role_stop_channel();
            let (backend_stop_tx, backend_stop_rx) = role_stop_channel();
            let (stopped_tx, stopped_rx) = tokio::sync::oneshot::channel();
            let result = supervise_all_in_one(
                async { Err(anyhow::anyhow!("coordinator listener failed")) },
                async move {
                    backend_stop_rx.wait().await;
                    stopped_tx.send(()).expect("record backend stop");
                    Ok(())
                },
                coordinator_stop_tx,
                backend_stop_tx,
                future::pending(),
            )
            .await;

            assert!(result.is_err());
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("coordinator listener failed")
            );
            stopped_rx
                .await
                .expect("backend must observe stop before return");
        });
    }

    #[test]
    fn backend_failure_stops_coordinator_before_returning() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        runtime.block_on(async {
            let (coordinator_stop_tx, coordinator_stop_rx) = role_stop_channel();
            let (backend_stop_tx, _backend_stop_rx) = role_stop_channel();
            let (stopped_tx, stopped_rx) = tokio::sync::oneshot::channel();
            let result = supervise_all_in_one(
                async move {
                    coordinator_stop_rx.wait().await;
                    stopped_tx.send(()).expect("record coordinator stop");
                    Ok(())
                },
                async { Err(anyhow::anyhow!("backend listener failed")) },
                coordinator_stop_tx,
                backend_stop_tx,
                future::pending(),
            )
            .await;

            assert!(result.is_err());
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("backend listener failed")
            );
            stopped_rx
                .await
                .expect("coordinator must observe stop before return");
        });
    }

    #[test]
    fn shutdown_waits_for_both_roles() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        runtime.block_on(async {
            let (coordinator_stop_tx, coordinator_stop_rx) = role_stop_channel();
            let (backend_stop_tx, backend_stop_rx) = role_stop_channel();
            let coordinator_drained = Arc::new(AtomicBool::new(false));
            let backend_checked_drain = Arc::new(AtomicBool::new(false));
            let (coordinator_stopped_tx, coordinator_stopped_rx) = tokio::sync::oneshot::channel();
            let (backend_stopped_tx, backend_stopped_rx) = tokio::sync::oneshot::channel();
            let coordinator_drained_for_task = Arc::clone(&coordinator_drained);
            let backend_checked_drain_for_task = Arc::clone(&backend_checked_drain);
            let result = supervise_all_in_one(
                async move {
                    coordinator_stop_rx.wait().await;
                    coordinator_drained_for_task.store(true, Ordering::SeqCst);
                    coordinator_stopped_tx
                        .send(())
                        .expect("record coordinator stop");
                    Ok(())
                },
                async move {
                    backend_stop_rx.wait().await;
                    assert!(
                        coordinator_drained.load(Ordering::SeqCst),
                        "backend must stop only after coordinator drain completes"
                    );
                    backend_checked_drain_for_task.store(true, Ordering::SeqCst);
                    backend_stopped_tx.send(()).expect("record backend stop");
                    Ok(())
                },
                coordinator_stop_tx,
                backend_stop_tx,
                async {},
            )
            .await;

            assert!(result.is_ok(), "{result:?}");
            coordinator_stopped_rx.await.expect("coordinator stopped");
            backend_stopped_rx.await.expect("backend stopped");
            assert!(backend_checked_drain.load(Ordering::SeqCst));
        });
    }

    #[test]
    fn primary_failure_keeps_cleanup_failure_as_diagnostic() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        runtime.block_on(async {
            let (coordinator_stop_tx, _coordinator_stop_rx) = role_stop_channel();
            let (backend_stop_tx, backend_stop_rx) = role_stop_channel();
            let error = supervise_all_in_one(
                async { Err(anyhow::anyhow!("coordinator failed first")) },
                async move {
                    backend_stop_rx.wait().await;
                    Err(anyhow::anyhow!("backend cleanup failed"))
                },
                coordinator_stop_tx,
                backend_stop_tx,
                future::pending(),
            )
            .await
            .expect_err("primary failure must be returned");
            let diagnostic = error.to_string();
            assert!(
                diagnostic.contains("coordinator failed first"),
                "{diagnostic}"
            );
            assert!(
                diagnostic.contains("backend cleanup failed"),
                "{diagnostic}"
            );
        });
    }
}

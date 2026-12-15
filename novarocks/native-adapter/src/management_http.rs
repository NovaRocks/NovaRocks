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

//! Read-only role-management HTTP listener.
//!
//! Metric values remain with their role-local domain owners. This adapter
//! owns only the listener, HTTP representation, and its bounded stop/failure
//! handle so Server role supervision can observe the resource without
//! importing a role implementation into the adapter.

use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener};
use std::sync::{Arc, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use axum::extract::{Query, State};
use axum::http::HeaderMap;
use axum::response::Response;
use axum::{Router, routing::get};
use novarocks_http_security::transport::ListenerOptions;
use tokio::net::TcpListener as TokioTcpListener;
use tokio::sync::watch;

mod metrics;
mod transport;

pub use metrics::ManagementWork;
pub use metrics::encode_metrics_json;

#[cfg(novarocks_dev_controls)]
mod response_observation;
#[cfg(novarocks_dev_controls)]
pub use response_observation::{MANAGEMENT_RESPONSE_DOMAIN, ManagementResponseObservation};

/// Role-local metrics exposed through the read-only management surface.
///
/// The adapter never registers, mutates, or retains a metric family. The
/// owning role produces one sample for the requested representation.
pub trait RoleMetricsRenderer: Send + Sync {
    fn gather_metrics(&self) -> Result<Vec<prometheus::proto::MetricFamily>, String>;
}

/// Dedicated HTTP listener for one role's management metrics.
pub struct MetricsHttpServer {
    bound_addr: SocketAddr,
    shutdown_tx: watch::Sender<transport::Stop>,
    failure_rx: mpsc::Receiver<String>,
    join_handle: Option<JoinHandle<()>>,
    work: ManagementWork,
}

impl MetricsHttpServer {
    pub fn start(
        bind_addr: SocketAddr,
        access: novarocks_http_access::HttpAccess,
        metrics: Arc<dyn RoleMetricsRenderer>,
        additional_routes: Router,
        work: ManagementWork,
        #[cfg(novarocks_dev_controls)] observation: Option<ManagementResponseObservation>,
        #[cfg(novarocks_dev_controls)] test_scope: Option<
            novarocks_dev_controls::scope::SessionScope,
        >,
    ) -> Result<Self, String> {
        Self::start_with_options(
            bind_addr,
            access,
            metrics,
            additional_routes,
            work,
            #[cfg(novarocks_dev_controls)]
            observation,
            #[cfg(novarocks_dev_controls)]
            test_scope,
            ListenerOptions::default(),
        )
    }

    pub fn start_with_options(
        bind_addr: SocketAddr,
        access: novarocks_http_access::HttpAccess,
        metrics: Arc<dyn RoleMetricsRenderer>,
        additional_routes: Router,
        work: ManagementWork,
        #[cfg(novarocks_dev_controls)] observation: Option<ManagementResponseObservation>,
        #[cfg(novarocks_dev_controls)] test_scope: Option<
            novarocks_dev_controls::scope::SessionScope,
        >,
        options: ListenerOptions,
    ) -> Result<Self, String> {
        #[cfg(novarocks_dev_controls)]
        let work = work.with_test_scope(test_scope);
        let app = access
            .route(
                Router::new(),
                "/metrics",
                novarocks_http_access::AccessLevel::ManagementRead,
                get(handle_metrics),
            )
            .with_state((metrics, work.clone()));
        let app = access.finish(app.merge(additional_routes));
        #[cfg(novarocks_dev_controls)]
        let app = ManagementResponseObservation::install(observation, app);
        Self::start_router_with_work_and_options(
            "backend-management-http",
            bind_addr,
            app,
            work,
            options,
        )
    }

    pub fn start_router_with_work(
        thread_name: &'static str,
        bind_addr: SocketAddr,
        app: Router,
        work: ManagementWork,
    ) -> Result<Self, String> {
        Self::start_router_with_work_and_options(
            thread_name,
            bind_addr,
            app,
            work,
            ListenerOptions::default(),
        )
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "The management listener joins its dedicated service worker."
    )]
    pub fn start_router_with_work_and_options(
        thread_name: &'static str,
        bind_addr: SocketAddr,
        app: Router,
        work: ManagementWork,
        options: ListenerOptions,
    ) -> Result<Self, String> {
        let listener = TcpListener::bind(bind_addr).map_err(|error| {
            format!("bind metrics HTTP listener on {bind_addr} failed: {error}")
        })?;
        let bound_addr = listener
            .local_addr()
            .map_err(|error| format!("read metrics HTTP listener address failed: {error}"))?;
        listener.set_nonblocking(true).map_err(|error| {
            format!("configure metrics HTTP listener on {bind_addr} failed: {error}")
        })?;
        let (shutdown_tx, shutdown_rx) = watch::channel(transport::Stop::default());
        let thread_stop = shutdown_rx.clone();
        let final_deadline = shutdown_rx.clone();
        let observed_shutdown = shutdown_tx.clone();
        let thread_work = work.clone();
        let (failure_tx, failure_rx) = mpsc::channel();
        let (ready_tx, ready_rx) = mpsc::sync_channel(1);
        let ready_success_tx = ready_tx.clone();
        let join_handle = std::thread::Builder::new()
            .name(thread_name.to_owned())
            .spawn(move || {
                novarocks_memory::attribution::roles::enter_registered_thread_role(
                    "management_http",
                );
                let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .on_thread_start(|| {
                            novarocks_memory::attribution::roles::enter_registered_thread_role(
                                "management_http",
                            );
                        })
                        .build()
                        .map_err(|error| {
                            format!("build backend management HTTP runtime: {error}")
                        })?;
                    runtime.block_on(async move {
                        let listener = TokioTcpListener::from_std(listener).map_err(|error| {
                            format!("create Tokio backend management HTTP listener: {error}")
                        })?;
                        let _ = ready_success_tx.send(Ok(()));
                        let serve = transport::serve(listener, app, shutdown_rx, options);
                        tokio::pin!(serve);
                        let result = tokio::select! {
                            biased;
                            (requested_at, timeout) = thread_work.observed_stop() => {
                                freeze_write_deadline(&observed_shutdown, requested_at, timeout);
                                serve.await
                            }
                            result = &mut serve => result,
                        };
                        thread_work.close();
                        let deadline = final_deadline.borrow().write_deadline;
                        let work_result = settle_management_work(&thread_work, deadline).await;
                        match (result, work_result) {
                            (Ok(()), work_result) => work_result,
                            (Err(error), Ok(())) => {
                                Err(format!("management HTTP serve failed: {error}"))
                            }
                            (Err(error), Err(cleanup)) => {
                                Err(format!("management HTTP serve failed: {error}; {cleanup}"))
                            }
                        }
                    })
                }));
                let error = match outcome {
                    Ok(Ok(())) if thread_stop.borrow().closing => return,
                    Ok(Ok(())) => "management HTTP server exited unexpectedly".to_string(),
                    Ok(Err(error)) => error,
                    Err(payload) => payload
                        .downcast_ref::<String>()
                        .cloned()
                        .or_else(|| {
                            payload
                                .downcast_ref::<&str>()
                                .map(|value| (*value).to_string())
                        })
                        .unwrap_or_else(|| "management HTTP server panicked".to_string()),
                };
                let _ = ready_tx.send(Err(error.clone()));
                let _ = failure_tx.send(error);
            })
            .map_err(|error| format!("spawn backend management HTTP server: {error}"))?;
        match ready_rx.recv_timeout(Duration::from_secs(5)) {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                let _ = join_handle.join();
                return Err(error);
            }
            Err(error) => {
                work.close();
                let _ = shutdown_tx.send(transport::Stop {
                    write_deadline: Some(Instant::now()),
                    closing: true,
                });
                let _ = join_handle.join();
                return Err(format!("wait for metrics HTTP listener readiness: {error}"));
            }
        }
        Ok(Self {
            bound_addr,
            shutdown_tx,
            failure_rx,
            join_handle: Some(join_handle),
            work,
        })
    }

    pub const fn bound_addr(&self) -> SocketAddr {
        self.bound_addr
    }

    pub fn poll_failure(&mut self) -> Result<Option<String>, String> {
        match self.failure_rx.try_recv() {
            Ok(error) => Ok(Some(error)),
            Err(mpsc::TryRecvError::Empty) | Err(mpsc::TryRecvError::Disconnected) => Ok(None),
        }
    }

    /// Freeze the common write deadline at the original stop decision.
    pub fn begin_drain_at(&self, requested_at: Instant, timeout: Duration) {
        freeze_write_deadline(&self.shutdown_tx, requested_at, timeout);
    }

    pub fn begin_stop(&self, timeout: Duration) {
        self.begin_drain_at(Instant::now(), timeout);
    }

    fn close(&self) {
        self.begin_stop(crate::rpc_server::SHUTDOWN_DRAIN_TIMEOUT);
        self.work.close();
        self.shutdown_tx.send_modify(|state| state.closing = true);
    }

    pub fn stop(mut self) -> Result<(), String> {
        self.close();
        self.join()
    }

    fn join(&mut self) -> Result<(), String> {
        if let Some(join_handle) = self.join_handle.take() {
            join_handle
                .join()
                .map_err(|_| "management HTTP server thread panicked".to_owned())?;
        }
        // A failure after the supervisor's last poll still belongs to the
        // role. Reading the same channel avoids reporting it twice.
        match self.poll_failure()? {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

impl Drop for MetricsHttpServer {
    fn drop(&mut self) {
        self.close();
        let _ = self.join();
    }
}

async fn settle_management_work(
    work: &ManagementWork,
    deadline: Option<Instant>,
) -> Result<(), String> {
    const OVERRUN: &str = "management work did not finish before the original shutdown deadline";
    if let Some(deadline) = deadline
        && tokio::time::timeout_at(deadline.into(), work.wait())
            .await
            .is_err()
    {
        tracing::error!("{OVERRUN}");
        // An already running synchronous sample is still the listener's work.
        work.wait().await;
        return Err(OVERRUN.into());
    }
    work.wait().await;
    Ok(())
}

fn freeze_write_deadline(
    stop: &watch::Sender<transport::Stop>,
    requested_at: Instant,
    timeout: Duration,
) {
    stop.send_if_modified(|state| {
        if state.write_deadline.is_some() {
            return false;
        }
        state.write_deadline = Some(requested_at.checked_add(timeout).unwrap_or(requested_at));
        true
    });
}

async fn handle_metrics(
    State((metrics, work)): State<(Arc<dyn RoleMetricsRenderer>, ManagementWork)>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    work.render_metrics(
        &headers,
        params.get("type").map(String::as_str),
        move || metrics.gather_metrics(),
    )
    .await
}

#[cfg(test)]
mod tests;

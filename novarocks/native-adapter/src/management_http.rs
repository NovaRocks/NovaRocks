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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use axum::extract::{Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::{Router, routing::get};
use tokio::net::TcpListener as TokioTcpListener;
use tokio::sync::watch;

#[cfg(novarocks_dev_controls)]
mod response_observation;
#[cfg(novarocks_dev_controls)]
pub use response_observation::{MANAGEMENT_RESPONSE_DOMAIN, ManagementResponseObservation};

/// Role-local metrics exposed through the read-only management surface.
///
/// The adapter never registers, mutates, or retains a metric family. The
/// owning role provides the two already-rendered representations at request
/// time, preserving all-in-one role isolation.
pub trait RoleMetricsRenderer: Send + Sync {
    fn render_prometheus(&self) -> Result<String, String>;

    fn render_json(&self) -> Result<String, String>;
}

/// Dedicated HTTP listener for one role's management metrics.
pub struct MetricsHttpServer {
    bound_addr: SocketAddr,
    shutdown_tx: watch::Sender<Option<Instant>>,
    failure_rx: mpsc::Receiver<String>,
    join_handle: Option<JoinHandle<()>>,
    stop_requested: Arc<AtomicBool>,
}

impl MetricsHttpServer {
    pub fn start(
        bind_addr: SocketAddr,
        access: novarocks_http_access::HttpAccess,
        metrics: Arc<dyn RoleMetricsRenderer>,
        #[cfg(novarocks_dev_controls)] observation: Option<ManagementResponseObservation>,
    ) -> Result<Self, String> {
        let app = access
            .route(
                Router::new(),
                "/metrics",
                novarocks_http_access::AccessLevel::ManagementRead,
                get(handle_metrics),
            )
            .with_state(metrics);
        let app = access.finish(app);
        #[cfg(novarocks_dev_controls)]
        let app = ManagementResponseObservation::install(observation, app);
        Self::start_router("backend-management-http", bind_addr, app)
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "The management listener owns its service worker; see ADR-0218."
    )]
    pub fn start_router(
        thread_name: &'static str,
        bind_addr: SocketAddr,
        app: Router,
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
        let (shutdown_tx, shutdown_rx) = watch::channel(None);
        let graceful_rx = shutdown_rx.clone();
        let (failure_tx, failure_rx) = mpsc::channel();
        let (ready_tx, ready_rx) = mpsc::sync_channel(1);
        let ready_success_tx = ready_tx.clone();
        let stop_requested = Arc::new(AtomicBool::new(false));
        let thread_stop_requested = Arc::clone(&stop_requested);
        let join_handle = std::thread::Builder::new()
            .name(thread_name.to_owned())
            .spawn(move || {
                novarocks_memory::attribution::roles::enter_registered_thread_role(
                    "management_http",
                );
                let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(|error| {
                            format!("build backend management HTTP runtime: {error}")
                        })?;
                    runtime.block_on(async move {
                        let listener = TokioTcpListener::from_std(listener).map_err(|error| {
                            format!("create Tokio backend management HTTP listener: {error}")
                        })?;
                        let _ = ready_success_tx.send(Ok(()));
                        let serving = axum::serve(listener, app)
                            .with_graceful_shutdown(async move {
                                let _ = shutdown_deadline(graceful_rx).await;
                            });
                        tokio::select! {
                            biased;
                            outcome = serving => outcome.map_err(|error| format!("management HTTP serve failed: {error}")),
                            _ = async {
                                if let Some(deadline) = shutdown_deadline(shutdown_rx).await {
                                    tokio::time::sleep_until(deadline.into()).await;
                                }
                            } => Ok(()),
                        }
                    })
                }));
                let error = match outcome {
                    Ok(Ok(())) if thread_stop_requested.load(Ordering::Acquire) => return,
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
                stop_requested.store(true, Ordering::Release);
                let _ = shutdown_tx.send(Some(Instant::now()));
                let _ = join_handle.join();
                return Err(format!("wait for metrics HTTP listener readiness: {error}"));
            }
        }
        Ok(Self {
            bound_addr,
            shutdown_tx,
            failure_rx,
            join_handle: Some(join_handle),
            stop_requested,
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

    /// Freeze the common deadline once, at the role's first stop decision.
    pub fn begin_stop(&self, timeout: Duration) {
        self.stop_requested.store(true, Ordering::Release);
        let now = Instant::now();
        self.shutdown_tx.send_if_modified(|deadline| {
            if deadline.is_some() {
                return false;
            }
            *deadline = Some(now.checked_add(timeout).unwrap_or(now));
            true
        });
    }

    pub fn stop(mut self) -> Result<(), String> {
        self.begin_stop(crate::native_server::SHUTDOWN_DRAIN_TIMEOUT);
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
        self.begin_stop(crate::native_server::SHUTDOWN_DRAIN_TIMEOUT);
        let _ = self.join();
    }
}

async fn shutdown_deadline(mut receiver: watch::Receiver<Option<Instant>>) -> Option<Instant> {
    while receiver.borrow().is_none() {
        if receiver.changed().await.is_err() {
            return None;
        }
    }
    *receiver.borrow()
}

async fn handle_metrics(
    State(metrics): State<Arc<dyn RoleMetricsRenderer>>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    if params
        .get("type")
        .is_some_and(|value| value.eq_ignore_ascii_case("json"))
    {
        return match metrics.render_json() {
            Ok(body) => ([(header::CONTENT_TYPE, "application/json")], body).into_response(),
            Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error).into_response(),
        };
    }

    match metrics.render_prometheus() {
        Ok(body) => ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], body).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error).into_response(),
    }
}

#[cfg(test)]
mod tests;

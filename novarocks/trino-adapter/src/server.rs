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

use crate::TrinoListenerSettings;
use axum::{Json, Router, extract::State, routing::get};
use futures::FutureExt;
use novarocks_http_access::{AccessLevel, HttpAccess};
use novarocks_query_application::serving_admission::{
    FrontendServingAdmission, FrontendServingState,
};
use std::{
    io,
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Instant,
};
use tokio::{net::TcpListener, sync::watch, task::JoinHandle};

#[derive(Clone)]
pub struct TrinoInfo {
    version: Arc<str>,
    environment: Arc<str>,
    admission: FrontendServingAdmission,
    started: Instant,
}
impl TrinoInfo {
    pub fn new(version: String, environment: String, admission: FrontendServingAdmission) -> Self {
        Self {
            version: version.into(),
            environment: environment.into(),
            admission,
            started: Instant::now(),
        }
    }

    pub fn routes(&self, access: HttpAccess) -> Router {
        access
            .route(Router::new(), "/v1/info", AccessLevel::Public, get(info))
            .with_state(self.clone())
    }
}

async fn info(State(state): State<TrinoInfo>) -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "nodeVersion": {"version": state.version.as_ref()},
        "environment": state.environment.as_ref(),
        "coordinator": true,
        "starting": state.admission.snapshot().state == FrontendServingState::Starting,
        "uptime": format!("{}ms", state.started.elapsed().as_millis()),
    }))
}

/// FE owns this listener's readiness, drain, failure observation and actual exit.
pub struct TrinoListener {
    bound: SocketAddr,
    registry: Arc<crate::registry::TrinoQueryRegistry>,
    shutdown: watch::Sender<bool>,
    join: Option<JoinHandle<io::Result<()>>>,
}
impl TrinoListener {
    pub async fn bind_with_access(
        settings: &TrinoListenerSettings,
        sessions: Arc<dyn novarocks_query_application::session::QuerySessionFactory>,
        control: novarocks_query_application::session_control::QueryControlService,
        local_access: HttpAccess,
        additional_routes: Router,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, settings.port)).await?;
        let bound = listener.local_addr()?;
        let registry = crate::registry::TrinoQueryRegistry::new(
            sessions,
            control,
            settings.user.clone(),
            settings.client_timeout,
        );
        let router = local_access.finish(additional_routes.merge(crate::routes::routes(
            Arc::clone(&registry),
            settings.query_max_length,
            local_access,
        )));
        let (shutdown, mut receiver) = watch::channel(false);
        let task_registry = Arc::clone(&registry);
        let join = tokio::spawn(async move {
            let serving = crate::transport::serve(
                listener,
                router,
                receiver.clone(),
                task_registry.observation.clone(),
            );
            tokio::pin!(serving);
            // Expiry borrows the same FE-owned listener lifecycle. Either
            // listener exit or shutdown drops this wake future before join.
            let expiry = task_registry.expire_query_history();
            tokio::pin!(expiry);
            tokio::select! {
                _ = &mut expiry => unreachable!("query history wake is listener-scoped"),
                result = &mut serving => { task_registry.finalize().await; result }
                _ = async {
                    while !*receiver.borrow() {
                        if receiver.changed().await.is_err() { break; }
                    }
                } => {
                    task_registry.finalize().await;
                    serving.await
                }
            }
        });
        Ok(Self {
            bound,
            registry,
            shutdown,
            join: Some(join),
        })
    }
    pub fn observation(&self) -> crate::observation::TrinoProtocolObservation {
        self.registry.observation.clone()
    }
    pub fn bound_addr(&self) -> SocketAddr {
        self.bound
    }
    pub fn begin_drain(&self) {
        self.registry.begin_drain();
    }
    pub fn finalize(&self) {
        self.begin_drain();
        let _ = self.shutdown.send(true);
    }
    pub fn poll_failure(&mut self) -> Option<String> {
        if !self.join.as_ref().is_some_and(|join| join.is_finished()) {
            return None;
        }
        let result = self
            .join
            .take()
            .expect("finished listener")
            .now_or_never()
            .expect("finished join");
        Some(match result {
            Ok(Ok(())) => "Trino listener exited unexpectedly".into(),
            Ok(Err(error)) => format!("Trino listener failed: {error}"),
            Err(error) => format!("Trino listener task failed: {error}"),
        })
    }
    pub async fn wait_stopped(&mut self) -> io::Result<()> {
        match self.join.take() {
            Some(join) => join.await.map_err(io::Error::other)?,
            None => Ok(()),
        }
    }
}
impl Drop for TrinoListener {
    fn drop(&mut self) {
        let _ = self.shutdown.send(true);
    }
}

#[cfg(test)]
mod tests;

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

use crate::TrinoServiceSettings;
use axum::Router;
use futures::FutureExt;
use novarocks_http_access::HttpAccess;
use std::{io, sync::Arc};
use tokio::{sync::watch, task::JoinHandle};

// Design: ADR-0334 (docs/adr/ADR-0334-authenticate-http-requests-and-freeze-statement-identities.md)
/// One FE service owns the registry and expiry across all HTTP listeners.
pub struct TrinoService {
    router: Router,
    registry: Arc<crate::registry::TrinoQueryRegistry>,
    shutdown: watch::Sender<Option<std::time::Instant>>,
    join: Option<JoinHandle<io::Result<()>>>,
}
impl TrinoService {
    pub fn start(
        runtime: tokio::runtime::Handle,
        settings: &TrinoServiceSettings,
        sessions: Arc<dyn novarocks_query::session::QuerySessionFactory>,
        control: novarocks_query::session_control::QueryControlService,
        access: HttpAccess,
    ) -> Self {
        let registry = crate::registry::TrinoQueryRegistry::new(
            runtime.clone(),
            sessions,
            control,
            settings.client_timeout,
            settings.info_page,
        );
        let router = crate::transport::observe_responses(
            crate::routes::routes(Arc::clone(&registry), settings.query_max_length, access),
            registry.observation.clone(),
        );
        let (shutdown, mut receiver) = watch::channel(None);
        let task_registry = Arc::clone(&registry);
        let join = runtime.spawn(async move {
            tokio::select! {
                _ = task_registry.expire_query_history() => return Err(io::Error::other("query history maintenance exited")),
                _ = receiver.changed() => {}
            }
            let cut=(*receiver.borrow()).unwrap_or_else(std::time::Instant::now);
            task_registry.finalize_at(cut.into()).await;
            Ok(())
        });
        Self {
            router,
            registry,
            shutdown,
            join: Some(join),
        }
    }
    pub fn observation(&self) -> crate::observation::TrinoProtocolObservation {
        self.registry.observation.clone()
    }
    pub fn router(&self) -> Router {
        self.router.clone()
    }
    pub fn begin_drain(&self) {
        self.registry.begin_drain();
    }
    /// Close new GETs before deciding outstanding cancellations. Already
    /// accepted requests finish through their original handler.
    pub fn close_result_requests(&self) {
        self.registry.close_result_requests();
    }
    pub async fn drain_readers(&self, cut: std::time::Instant) {
        self.registry.drain_readers(cut.into()).await;
    }

    pub fn finalize(&self) {
        self.finalize_at(std::time::Instant::now());
    }
    pub fn finalize_at(&self, cut: std::time::Instant) {
        self.begin_drain();
        let _ = self.shutdown.send(Some(cut));
    }
    pub fn poll_failure(&mut self) -> Option<String> {
        if let Some(error) = self.registry.failure.get() {
            return Some(error.clone());
        }
        if !self.join.as_ref().is_some_and(|join| join.is_finished()) {
            return None;
        }
        let result = self
            .join
            .take()
            .expect("finished service")
            .now_or_never()
            .expect("finished join");
        Some(match result {
            Ok(Ok(())) => "Trino service exited unexpectedly".into(),
            Ok(Err(error)) => format!("Trino service failed: {error}"),
            Err(error) => format!("Trino service task failed: {error}"),
        })
    }
    pub async fn wait_stopped(&mut self) -> io::Result<()> {
        match self.join.take() {
            Some(join) => join.await.map_err(io::Error::other)?,
            None => Ok(()),
        }
    }
}
impl Drop for TrinoService {
    fn drop(&mut self) {
        let _ = self.shutdown.send(Some(std::time::Instant::now()));
    }
}

#[cfg(test)]
mod tests;

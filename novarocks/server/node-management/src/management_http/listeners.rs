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

//! Primary transports belong to the role, including cleanup on partial startup.
use super::{ListenerOptions, ManagementWork, MetricsHttpServer};
use axum::{Extension, Router};
use novarocks_http_access::Authenticator;
use novarocks_http_security::{PreparedAuthentication, RoleAuthentication, tls::HttpTls};
use std::{
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::{Duration, Instant},
};

#[derive(Clone)]
pub struct PrimaryHttpConfig {
    pub bind_ip: IpAddr,
    pub observation: Option<novarocks_memory::LaneShards>,
    pub http_port: Option<u16>,
    pub https_port: Option<u16>,
    pub tls: Option<HttpTls>,
    pub authentication: PreparedAuthentication,
    pub max_idle: Duration,
}

impl PrimaryHttpConfig {
    pub async fn initialize_authentication(
        &self,
        node_version: &str,
        stop: &crate::role_stop::RoleStop,
    ) -> Result<bool, String> {
        tokio::select! {
            biased;
            _ = stop.wait() => Ok(false),
            result = self.authentication.initialize(node_version) => result.map(|()| true),
        }
    }
}

pub struct PrimaryHttpServers {
    listeners: Vec<(&'static str, MetricsHttpServer)>,
    security: Arc<RoleAuthentication>,
    jobs: tokio::task::JoinSet<Result<&'static str, String>>,
    stop: tokio_util::sync::CancellationToken,
    closed: bool,
}

impl PrimaryHttpServers {
    /// `build` runs once per enabled protocol with the role's one running
    /// authentication service.
    pub fn start(
        config: &PrimaryHttpConfig,
        mut build: impl FnMut(&Arc<RoleAuthentication>) -> (Router, ManagementWork),
    ) -> Result<Self, String> {
        if config.http_port.is_none() && config.https_port.is_none() {
            return Err("no enabled HTTP listener".into());
        }
        if config.https_port.is_some() != config.tls.is_some() {
            return Err("HTTPS listener and TLS identity must be prepared together".into());
        }
        let threads = std::thread::available_parallelism()
            .map_err(|e| format!("read authentication CPU count: {e}"))?;
        let security = config
            .authentication
            .start_observed(threads.get(), config.observation.clone())?;
        let mut servers = Self {
            listeners: vec![],
            jobs: tokio::task::JoinSet::new(),
            stop: tokio_util::sync::CancellationToken::new(),
            closed: false,
            security,
        };
        for (scheme, port, tls) in [
            ("http", config.http_port, None),
            ("https", config.https_port, config.tls.clone()),
        ] {
            let Some(port) = port else { continue };
            let (router, work) = build(&servers.security);
            let auth: Arc<dyn Authenticator> = servers.security.clone();
            let listener = MetricsHttpServer::bind(
                scheme,
                SocketAddr::new(config.bind_ip, port),
                router.layer(Extension(auth)),
                work,
                ListenerOptions {
                    tls,
                    max_idle_time: config.max_idle,
                },
                Some(servers.security.files()),
                config.observation.clone(),
            )?;
            servers.listeners.push((scheme, listener));
        }
        Ok(servers)
    }

    // Design: ADR-0357 (docs/adr/ADR-0357-own-directory-logins-and-verification-keys-per-role.md)
    #[expect(
        clippy::disallowed_methods,
        reason = "The role joins authentication jobs before closing the primary listeners."
    )]
    pub fn start_refresh(
        &mut self,
        #[cfg(novarocks_dev_controls)] scope: Option<novarocks_dev_controls::scope::SessionScope>,
    ) {
        assert!(
            self.jobs.is_empty(),
            "one set of authentication jobs per role"
        );
        if let Some(timer) = self.security.login_timer() {
            self.jobs.spawn(async move {
                timer.await;
                Ok("OAuth2 login timer")
            });
        }
        if self.security.next_refresh().is_none() {
            return;
        }
        let security = self.security.clone();
        let stop = self.stop.clone();
        self.jobs.spawn(async move {
            let rounds = async {
                #[cfg(novarocks_dev_controls)]
                let mut wakeups = Box::pin(crate::role_test_control::jwks_wakeups(scope));
                while let Some(deadline) = security.next_refresh() {
                    #[cfg(novarocks_dev_controls)]
                    let triggered = tokio::select! {
                        _ = tokio::time::sleep_until(deadline) => false,
                        result = futures::StreamExt::next(&mut wakeups) => {
                            result.expect("JWKS control remains pending after the last grant")?;
                            true
                        },
                    };
                    #[cfg(not(novarocks_dev_controls))]
                    tokio::time::sleep_until(deadline).await;
                    let _status = security.refresh_keys().await;
                    #[cfg(novarocks_dev_controls)]
                    if triggered {
                        println!(
                            "{} pid={} attempt={} published={} last_success={}",
                            novarocks_observation_markers::ROLE_JWKS_REFRESHED,
                            std::process::id(),
                            _status.attempt,
                            _status.failure.is_none(),
                            _status
                                .last_success
                                .and_then(|s| s.duration_since(std::time::UNIX_EPOCH).ok())
                                .map_or_else(|| "unknown".to_owned(), |d| d.as_nanos().to_string())
                        );
                    }
                }
                Err("Remote verification key schedule ended unexpectedly".into())
            };
            tokio::select! {
                biased;
                _ = stop.cancelled() => Ok("JWKS refresh"),
                result = rounds => result,
            }
        });
    }

    pub async fn stop_refresh(&mut self) -> Result<(), String> {
        self.stop.cancel();
        self.security.stop();
        let mut errors = Vec::new();
        while let Some(result) = self.jobs.join_next().await {
            match result {
                Ok(Ok(_)) => {}
                Ok(Err(message)) => errors.push(message),
                Err(error) => errors.push(format!("Join authentication job: {error}")),
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }

    pub fn advertised(&self, internal_https: bool) -> (&'static str, u16) {
        let (scheme, server) = self
            .listeners
            .iter()
            .find(|(scheme, _)| (*scheme == "https") == internal_https)
            .unwrap_or(&self.listeners[0]);
        (scheme, server.bound_addr().port())
    }

    pub fn ready_fields(&self) -> String {
        self.listeners
            .iter()
            .map(|(scheme, server)| format!("{scheme}_port={}", server.bound_addr().port()))
            .collect::<Vec<_>>()
            .join(" ")
    }

    pub fn poll_failure(&mut self) -> Result<Option<String>, String> {
        if let Some(exit) = self.jobs.try_join_next() {
            let job = exit.map_err(|e| format!("Authentication job failed: {e}"))??;
            return Ok(Some(format!("{job} exited before role shutdown")));
        }
        for (scheme, server) in &mut self.listeners {
            if let Some(error) = server.poll_failure()? {
                return Ok(Some(format!("{scheme} listener: {error}")));
            }
        }
        Ok(None)
    }

    pub fn begin_drain_at(&self, requested_at: Instant, timeout: Duration) {
        for (_, server) in &self.listeners {
            server.begin_drain_at(requested_at, timeout);
        }
    }

    fn close(&mut self) -> Result<(), String> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        self.stop.cancel();
        self.security.stop();
        for (_, server) in &self.listeners {
            server.close();
        }
        let mut errors = vec![];
        for (scheme, server) in self.listeners.drain(..) {
            if let Err(error) = server.stop() {
                errors.push(format!("{scheme} listener: {error}"))
            }
        }
        // Each listener runtime has now joined, including outstanding blocking reads.
        futures::executor::block_on(self.security.shutdown());
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }

    pub fn stop(mut self) -> Result<(), String> {
        self.close()
    }
}

impl Drop for PrimaryHttpServers {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

#[cfg(any(test, novarocks_dev_controls))]
pub(crate) fn test_authentication() -> PreparedAuthentication {
    use novarocks_http_security::config::*;
    PreparedAuthentication::prepare(AuthenticationConfig {
        https_methods: vec![novarocks_http_access::Method::Insecure],
        allow_insecure_http: true,
        management_user: None,
        management_https: false,
        insecure_mapping: Mapping::Identity,
        password_mapping: Mapping::Identity,
        oauth2: None,
        jwt: None,
        passwords: vec![],
        groups: None,
    })
    .unwrap()
}

#[cfg(any(test, novarocks_dev_controls))]
pub fn test_http(port: u16) -> PrimaryHttpConfig {
    PrimaryHttpConfig {
        http_port: Some(port),
        https_port: None,
        tls: None,
        observation: None,
        max_idle: ListenerOptions::default().max_idle_time,
        bind_ip: std::net::Ipv4Addr::LOCALHOST.into(),
        authentication: test_authentication(),
    }
}

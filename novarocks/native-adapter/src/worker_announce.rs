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

//! Design: ADR-0310 (docs/adr/ADR-0310-workers-register-addresses-and-coordinators-pull-membership.md).
//! The worker's HTTP registration client. Placement is decided by the
//! coordinator's independent pulls.

use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use novarocks_rpc_trust::{INTERNAL_ANNOUNCE_BEARER_HEADER, RpcTrust};
use reqwest::{
    Client, StatusCode, Url,
    dns::{Name, Resolve, Resolving},
};
use tokio::sync::Notify;
use tokio::time::{Instant, MissedTickBehavior};
use tokio_util::sync::CancellationToken;

#[cfg(novarocks_dev_controls)]
use novarocks_dev_controls::{ROLE_AFTER_ANNOUNCEMENT, scope::SessionScope};

const PERIOD: Duration = Duration::from_secs(5);
const DEADLINE: Duration = Duration::from_secs(4);
const FAILURE_LOG_INTERVAL: Duration = Duration::from_secs(30);

pub struct WorkerAnnounceConfig {
    destinations: Vec<AnnounceDestination>,
}

impl WorkerAnnounceConfig {
    pub fn prepare(urls: &[Url]) -> Result<Self, String> {
        Self::prepare_with_root(urls, None)
    }

    pub fn prepare_with_root(urls: &[Url], automatic_root: Option<&[u8]>) -> Result<Self, String> {
        let https = urls.iter().any(|url| url.scheme() == "https");
        let tls = if https && let Some(root) = automatic_root {
            let mut roots = rustls::RootCertStore::empty();
            roots
                .add(root.to_vec().into())
                .map_err(|e| format!("automatic worker announcement trust root: {e}"))?;
            Some(announce_tls(roots)?)
        } else if https {
            match load_announce_tls() {
                Ok(config) => Some(config),
                Err(error) if urls.iter().any(|url| url.scheme() == "http") => {
                    tracing::error!(%error, "HTTPS worker announcement destinations are unavailable");
                    None
                }
                Err(error) => return Err(error),
            }
        } else {
            None
        };
        let destinations = urls
            .iter()
            .filter(|url| url.scheme() == "http" || tls.is_some())
            .map(|url| AnnounceDestination::new(url.clone(), tls.as_ref()))
            .collect::<Result<_, _>>()?;
        Ok(Self { destinations })
    }
}

fn load_announce_tls() -> Result<rustls::ClientConfig, String> {
    let file = std::env::var_os("SSL_CERT_FILE");
    let dirs = std::env::var_os("SSL_CERT_DIR");
    if dirs
        .as_ref()
        .is_some_and(|dirs| std::env::split_paths(dirs).all(|path| path.as_os_str().is_empty()))
    {
        return Err("SSL_CERT_DIR has no worker announcement TLS root directory".into());
    }
    let source = match (file.is_some(), dirs.is_some()) {
        (false, false) => None,
        (true, false) => Some("SSL_CERT_FILE"),
        (false, true) => Some("SSL_CERT_DIR"),
        (true, true) => Some("SSL_CERT_FILE and SSL_CERT_DIR"),
    };
    announce_tls_from_roots(rustls_native_certs::load_native_certs(), source)
}

fn announce_tls_from_roots(
    loaded: rustls_native_certs::CertificateResult,
    explicit_source: Option<&str>,
) -> Result<rustls::ClientConfig, String> {
    if let Some(source) = explicit_source {
        if !loaded.errors.is_empty() {
            return Err(format!(
                "cannot load worker announcement TLS roots from {source}: {:?}",
                loaded.errors
            ));
        }
    } else if !loaded.errors.is_empty() {
        tracing::warn!(errors = ?loaded.errors, "some platform TLS roots could not be loaded for worker announcements");
    }
    let mut roots = rustls::RootCertStore::empty();
    for certificate in loaded.certs {
        if let Err(error) = roots.add(certificate) {
            if let Some(source) = explicit_source {
                return Err(format!(
                    "cannot import worker announcement TLS root from {source}: {error}"
                ));
            }
            tracing::warn!(%error, "could not import a platform TLS root for worker announcements");
        }
    }
    if roots.is_empty() {
        let source = explicit_source.unwrap_or("the platform trust store");
        return Err(format!(
            "no usable worker announcement TLS roots in {source}"
        ));
    }
    announce_tls(roots)
}

fn announce_tls(roots: rustls::RootCertStore) -> Result<rustls::ClientConfig, String> {
    Ok(rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|error| format!("configure worker announcement TLS versions: {error}"))?
    .with_root_certificates(roots)
    .with_no_client_auth())
}

type Lookup = dyn Fn(&str) -> std::io::Result<Vec<SocketAddr>> + Send + Sync;

struct TrackedResolver {
    active: Arc<AtomicUsize>,
    lookup: Arc<Lookup>,
}

impl TrackedResolver {
    fn new() -> Self {
        Self {
            active: Arc::default(),
            lookup: Arc::new(|host| (host, 0).to_socket_addrs().map(Iterator::collect)),
        }
    }

    fn is_busy(&self) -> bool {
        self.active.load(Ordering::Acquire) != 0
    }
}

struct ActiveLookup(Arc<AtomicUsize>);

impl Drop for ActiveLookup {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

impl Resolve for TrackedResolver {
    #[expect(
        clippy::disallowed_methods,
        reason = "The announcement runtime owns blocking resolver jobs until their actual exit."
    )]
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_owned();
        let lookup = Arc::clone(&self.lookup);
        self.active.fetch_add(1, Ordering::AcqRel);
        let guard = ActiveLookup(Arc::clone(&self.active));
        let job = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            lookup(&host)
        });
        Box::pin(async move {
            let addresses = job.await??;
            Ok(Box::new(addresses.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

struct AnnounceDestination {
    url: Url,
    client: Client,
    resolver: Arc<TrackedResolver>,
}

impl AnnounceDestination {
    fn new(url: Url, tls: Option<&rustls::ClientConfig>) -> Result<Self, String> {
        let resolver = Arc::new(TrackedResolver::new());
        let builder = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .pool_max_idle_per_host(0)
            .tls_built_in_root_certs(false)
            .dns_resolver(Arc::clone(&resolver));
        let builder = if url.scheme() == "https" {
            builder.use_preconfigured_tls(tls.expect("prepared HTTPS TLS configuration").clone())
        } else {
            builder
        };
        let client = builder
            .build()
            .map_err(|error| format!("prepare worker announcement HTTP client: {error}"))?;
        Ok(Self {
            url,
            client,
            resolver,
        })
    }

    async fn run(
        self,
        first_tick: Instant,
        trust: Arc<RpcTrust>,
        endpoint: Arc<str>,
        cancel: CancellationToken,
        #[cfg(novarocks_dev_controls)] pause: Option<SessionScope>,
    ) {
        let mut last_warning = None;
        let mut last_dns_skip = None;
        run_ticks(
            first_tick,
            &cancel,
            #[cfg(novarocks_dev_controls)]
            pause,
            || self.resolver.is_busy(),
            || self.send(&trust, &endpoint),
            |result| match result {
                Ok(StatusCode::NO_CONTENT) => {}
                Ok(status) => self.warn(&mut last_warning, &status),
                Err(TickFailure::DnsBusy) => {
                    self.warn(&mut last_dns_skip, &"previous DNS lookup has not exited")
                }
                Err(TickFailure::Deadline) => {
                    self.warn(&mut last_warning, &"request deadline elapsed")
                }
                Err(TickFailure::Request(error)) => self.warn(&mut last_warning, &error),
            },
        )
        .await;
    }

    async fn send(&self, trust: &RpcTrust, endpoint: &str) -> Result<StatusCode, &'static str> {
        let token = trust
            .worker_announce_token()
            .map_err(|_| "cannot issue worker token")?;
        let mut bearer =
            reqwest::header::HeaderValue::from_str(&token).map_err(|_| "invalid worker token")?;
        bearer.set_sensitive(true);
        self.client
            .post(self.url.clone())
            .header(INTERNAL_ANNOUNCE_BEARER_HEADER, bearer)
            .header(reqwest::header::CONTENT_TYPE, "text/plain")
            .body(endpoint.to_owned())
            .send()
            .await
            .map(|response| response.status())
            .map_err(|_| "HTTP transport failed")
    }

    fn warn(&self, last_warning: &mut Option<Instant>, reason: &impl std::fmt::Display) {
        let now = Instant::now();
        if last_warning.is_none_or(|previous| now - previous >= FAILURE_LOG_INTERVAL) {
            *last_warning = Some(now);
            tracing::warn!(origin = %self.url.origin().ascii_serialization(), %reason, "worker announcement did not complete successfully");
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TickFailure {
    DnsBusy,
    Deadline,
    Request(&'static str),
}

async fn run_ticks<F>(
    first_tick: Instant,
    cancel: &CancellationToken,
    #[cfg(novarocks_dev_controls)] mut pause: Option<SessionScope>,
    is_dns_busy: impl Fn() -> bool,
    mut send: impl FnMut() -> F,
    mut report: impl FnMut(Result<StatusCode, TickFailure>),
) where
    F: std::future::Future<Output = Result<StatusCode, &'static str>>,
{
    let mut ticks = tokio::time::interval_at(first_tick, PERIOD);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        let tick = tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            tick = ticks.tick() => tick,
        };
        let deadline = tick + DEADLINE;
        let result = if is_dns_busy() {
            Err(TickFailure::DnsBusy)
        } else if Instant::now() >= deadline {
            Err(TickFailure::Deadline)
        } else {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                result = tokio::time::timeout_at(deadline, send()) => {
                    match result {
                        Ok(result) => result.map_err(TickFailure::Request),
                        Err(_) => Err(TickFailure::Deadline),
                    }
                }
            }
        };
        report(result);
        #[cfg(novarocks_dev_controls)]
        if matches!(result, Ok(StatusCode::NO_CONTENT))
            && let Some(scope) = pause.take()
        {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                outcome = novarocks_node_management::role_test_control::hold(&scope, ROLE_AFTER_ANNOUNCEMENT) => {
                    if let Err(error) = outcome {
                        tracing::error!(%error,"Worker announcement observation failed");
                        return;
                    }
                }
            }
        }
    }
}

pub struct WorkerAnnounceSupervisor {
    ready: Arc<Notify>,
    cancel: CancellationToken,
    join: Option<std::thread::JoinHandle<()>>,
}

impl WorkerAnnounceSupervisor {
    #[expect(
        clippy::disallowed_methods,
        reason = "The worker owns and joins the HTTP announcement runtime; see ADR-0218."
    )]
    pub(crate) fn start(
        config: WorkerAnnounceConfig,
        endpoint: Arc<str>,
        trust: Arc<RpcTrust>,
        #[cfg(novarocks_dev_controls)] scope: Option<SessionScope>,
    ) -> std::io::Result<Self> {
        #[cfg(novarocks_dev_controls)]
        let has_point = |point: &str| {
            scope.as_ref().is_some_and(|s| {
                s.grants_for(novarocks_node_management::role_test_control::DOMAIN)
                    .iter()
                    .any(|g| g.parameters()["point"].as_str() == Some(point))
            })
        };
        #[cfg(novarocks_dev_controls)]
        let observe_startup = has_point(novarocks_node_management::role_test_control::BEFORE_READY);
        #[cfg(novarocks_dev_controls)]
        let pause = if has_point(ROLE_AFTER_ANNOUNCEMENT) {
            if config.destinations.len() != 1 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "Announcement pause requires exactly one destination",
                ));
            }
            scope
        } else {
            None
        };
        let ready = Arc::new(Notify::new());
        let cancel = CancellationToken::new();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let thread_ready = Arc::clone(&ready);
        let thread_cancel = cancel.clone();
        let join = std::thread::Builder::new()
            .name("backend-announce".to_owned())
            .spawn(move || {
                novarocks_memory::attribution::roles::enter_registered_thread_role("rpc");
                runtime.block_on(async move {
                    tokio::select! {
                        biased;
                        _ = thread_cancel.cancelled() => return,
                        _ = thread_ready.notified() => {}
                    }
                    #[cfg(novarocks_dev_controls)]
                    if observe_startup {
                        println!(
                            "{} pid={}",
                            novarocks_observation_markers::WORKER_FIRST_RUNNING_ANNOUNCE,
                            std::process::id(),
                        );
                    }
                    let first_tick = Instant::now();
                    let mut tasks = tokio::task::JoinSet::new();
                    for destination in config.destinations {
                        tasks.spawn(destination.run(
                            first_tick,
                            Arc::clone(&trust),
                            Arc::clone(&endpoint),
                            thread_cancel.clone(),
                            #[cfg(novarocks_dev_controls)]
                            pause.clone(),
                        ));
                    }
                    while let Some(result) = tasks.join_next().await {
                        if let Err(error) = result {
                            thread_cancel.cancel();
                            panic!("worker announcement task failed: {error}");
                        }
                    }
                });
                // Runtime drop joins the blocking DNS jobs even if their HTTP
                // requests were cancelled at a deadline or during shutdown.
            })?;
        Ok(Self {
            ready,
            cancel,
            join: Some(join),
        })
    }

    pub fn publish_ready(&self) {
        self.ready.notify_one();
    }

    pub fn stop(&mut self) -> Result<(), String> {
        self.cancel.cancel();
        if let Some(join) = self.join.take() {
            join.join()
                .map_err(|_| "worker announcement thread panicked".to_owned())?;
        }
        Ok(())
    }
}

impl Drop for WorkerAnnounceSupervisor {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use tokio::sync::{Notify, mpsc, oneshot};

    #[tokio::test(start_paused = true)]
    async fn tick_cancels_the_request_at_four_seconds_and_keeps_the_five_second_phase() {
        let origin = Instant::now();
        let stop = CancellationToken::new();
        let (sent, mut sends) = mpsc::unbounded_channel();
        let (reported, mut reports) = mpsc::unbounded_channel();
        let mut first = true;
        let worker = tokio::spawn({
            let stop = stop.clone();
            async move {
                run_ticks(
                    origin,
                    &stop,
                    #[cfg(novarocks_dev_controls)]
                    None,
                    || false,
                    || {
                        sent.send(Instant::now() - origin).unwrap();
                        let hangs = std::mem::replace(&mut first, false);
                        async move {
                            if hangs {
                                std::future::pending().await
                            } else {
                                Ok(StatusCode::NO_CONTENT)
                            }
                        }
                    },
                    |result| reported.send((Instant::now() - origin, result)).unwrap(),
                )
                .await;
            }
        });
        assert_eq!(sends.recv().await, Some(Duration::ZERO));
        assert_eq!(
            reports.recv().await,
            Some((DEADLINE, Err(TickFailure::Deadline)))
        );
        assert_eq!(sends.recv().await, Some(PERIOD));
        assert_eq!(
            reports.recv().await,
            Some((PERIOD, Ok(StatusCode::NO_CONTENT)))
        );
        assert_eq!(sends.recv().await, Some(PERIOD * 2));
        stop.cancel();
        worker.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn blocking_dns_owns_its_slot_until_exit_and_does_not_delay_another_destination() {
        let (release, released) = oneshot::channel();
        let started = Arc::new(Notify::new());
        let entered = Arc::clone(&started);
        let blocked = Mutex::new(Some(released));
        let resolver = Arc::new(TrackedResolver {
            active: Arc::default(),
            lookup: Arc::new(move |_| {
                entered.notify_one();
                blocked
                    .lock()
                    .unwrap()
                    .take()
                    .unwrap()
                    .blocking_recv()
                    .unwrap();
                Ok(vec!["127.0.0.1:0".parse().unwrap()])
            }),
        });
        // Dropping the resolving future models the original request deadline.
        let lookup = resolver.resolve("held.example".parse().unwrap());
        started.notified().await;
        drop(lookup);
        assert!(resolver.is_busy());

        let origin = Instant::now();
        let stop = CancellationToken::new();
        let (stalled, mut stalled_ticks) = mpsc::unbounded_channel();
        let (healthy, mut healthy_ticks) = mpsc::unbounded_channel();
        let task = tokio::spawn({
            let resolver = Arc::clone(&resolver);
            let stop = stop.clone();
            async move {
                tokio::join!(
                    run_ticks(
                        origin,
                        &stop,
                        #[cfg(novarocks_dev_controls)]
                        None,
                        || resolver.is_busy(),
                        || async { Ok(StatusCode::NO_CONTENT) },
                        |result| stalled.send((Instant::now() - origin, result)).unwrap(),
                    ),
                    run_ticks(
                        origin,
                        &stop,
                        #[cfg(novarocks_dev_controls)]
                        None,
                        || false,
                        || async { Ok(StatusCode::NO_CONTENT) },
                        |result| healthy.send((Instant::now() - origin, result)).unwrap(),
                    )
                );
            }
        });
        for tick in [Duration::ZERO, PERIOD] {
            // A live spawn_blocking job disables Tokio's automatic clock advance.
            if tick != Duration::ZERO {
                tokio::time::advance(PERIOD).await;
            }
            assert_eq!(
                stalled_ticks.recv().await,
                Some((tick, Err(TickFailure::DnsBusy)))
            );
            assert_eq!(
                healthy_ticks.recv().await,
                Some((tick, Ok(StatusCode::NO_CONTENT)))
            );
        }

        release.send(()).unwrap();
        // Do not advance the runtime's clock while waiting for the real DNS
        // thread to relinquish the guard.
        let wait_started = std::time::Instant::now();
        while resolver.is_busy() {
            assert!(wait_started.elapsed() < Duration::from_secs(1));
            tokio::task::yield_now().await;
        }
        tokio::time::advance(PERIOD).await;
        assert_eq!(
            stalled_ticks.recv().await,
            Some((PERIOD * 2, Ok(StatusCode::NO_CONTENT)))
        );
        assert_eq!(
            healthy_ticks.recv().await,
            Some((PERIOD * 2, Ok(StatusCode::NO_CONTENT)))
        );
        stop.cancel();
        task.await.unwrap();
    }

    #[tokio::test]
    async fn announcement_uses_the_bare_bound_token_and_never_follows_redirects() {
        use novarocks_rpc_trust::{
            DeploymentId, RpcCallerSubject, RpcProcessIdentity, RpcTransportMode,
            ValidatedSharedSecret,
        };
        use novarocks_secret::SecretValue;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let trust = RpcTrust::new(
            DeploymentId::parse("announce-client-test").unwrap(),
            ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef"))
                .unwrap(),
            RpcCallerSubject::parse("test-worker").unwrap(),
            RpcTransportMode::Disabled,
        );
        let worker = novarocks_cluster_types::testkit::worker_process_id();
        trust
            .bind_process_identity(RpcProcessIdentity::Worker(worker))
            .unwrap();

        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let other = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = format!(
            "http://{}/analytics/novarocks/v1/announce",
            origin.local_addr().unwrap()
        );
        let redirect = format!("http://{}/", other.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut socket, _) = origin.accept().await.unwrap();
            let mut raw = Vec::new();
            let expected_body = "[::1]:19081";
            loop {
                let mut received = [0u8; 2048];
                let count = socket.read(&mut received).await.unwrap();
                assert!(count != 0);
                raw.extend_from_slice(&received[..count]);
                if raw.ends_with(expected_body.as_bytes()) {
                    break;
                }
                assert!(raw.len() < 8192);
            }
            socket
                .write_all(format!(
                    "HTTP/1.1 307 Temporary Redirect\r\nLocation: {redirect}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                ).as_bytes())
                .await
                .unwrap();
            String::from_utf8(raw).unwrap()
        });
        let destination = AnnounceDestination::new(target.parse().unwrap(), None).unwrap();
        let authority =
            novarocks_cluster_types::RpcEndpoint::from_host_port("0:0:0:0:0:0:0:1", 19081)
                .unwrap()
                .to_string();
        let status = tokio::time::timeout(DEADLINE, destination.send(&trust, &authority))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status, StatusCode::TEMPORARY_REDIRECT);
        let request = server.await.unwrap();
        let (headers, body) = request.split_once("\r\n\r\n").unwrap();
        assert!(headers.starts_with("POST /analytics/novarocks/v1/announce HTTP/1.1"));
        assert_eq!(body, "[::1]:19081");
        let headers: std::collections::HashMap<_, _> = headers
            .lines()
            .skip(1)
            .filter_map(|line| line.split_once(": "))
            .map(|(key, value)| (key.to_ascii_lowercase(), value))
            .collect();
        assert_eq!(headers["content-type"], "text/plain");
        assert_eq!(
            trust.verify_worker_announce_token(headers[INTERNAL_ANNOUNCE_BEARER_HEADER]),
            Ok(worker)
        );
        assert!(!headers.contains_key("authorization"));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), other.accept())
                .await
                .is_err()
        );
    }

    #[test]
    fn explicit_root_errors_reject_partial_material_and_platform_keeps_valid_roots() {
        use rustls::pki_types::CertificateDer;

        let ca = rcgen::generate_simple_self_signed(vec!["fixture.example".into()])
            .unwrap()
            .cert
            .der()
            .clone();
        let load_error = || rustls_native_certs::Error {
            context: "test root source could not be loaded",
            kind: rustls_native_certs::ErrorKind::Io {
                inner: std::io::ErrorKind::NotFound.into(),
                path: "missing-roots".into(),
            },
        };
        let mixed = || {
            let mut loaded = rustls_native_certs::CertificateResult::default();
            loaded.certs.push(ca.clone());
            loaded.errors.push(load_error());
            loaded
        };
        let error =
            announce_tls_from_roots(mixed(), Some("SSL_CERT_FILE and SSL_CERT_DIR")).unwrap_err();
        assert!(error.contains("SSL_CERT_FILE and SSL_CERT_DIR"), "{error}");
        assert!(announce_tls_from_roots(mixed(), None).is_ok());

        let wrong_der = || {
            let mut loaded = rustls_native_certs::CertificateResult::default();
            loaded.certs.push(ca.clone());
            loaded.certs.push(CertificateDer::from(vec![0]));
            loaded
        };
        assert!(announce_tls_from_roots(wrong_der(), Some("SSL_CERT_FILE")).is_err());
        assert!(announce_tls_from_roots(wrong_der(), None).is_ok());
        assert!(
            announce_tls_from_roots(rustls_native_certs::CertificateResult::default(), None)
                .is_err()
        );
    }
}

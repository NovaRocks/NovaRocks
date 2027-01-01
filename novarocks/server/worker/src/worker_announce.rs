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

use std::collections::BTreeMap;
use std::net::{SocketAddr, ToSocketAddrs};
use std::pin::Pin;
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicBool, Ordering},
};
use std::task::{Context, Wake, Waker};
use std::time::Duration;

use novarocks_coordination_runtime::{
    CoordinationExecutor, JobExecutor, JobScope, OutstandingJobs,
};
use novarocks_rpc_trust::{INTERNAL_ANNOUNCE_BEARER_HEADER, RpcTrust};
use reqwest::{
    Client, StatusCode, Url,
    dns::{Name, Resolve, Resolving},
};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::time::{Instant, MissedTickBehavior};
use tokio_util::sync::CancellationToken;

#[cfg(novarocks_dev_controls)]
use novarocks_dev_controls::{ROLE_AFTER_ANNOUNCEMENT, scope::SessionScope};

const PERIOD: Duration = Duration::from_secs(5);
const DEADLINE: Duration = Duration::from_secs(4);
const FAILURE_LOG_INTERVAL: Duration = Duration::from_secs(30);

pub struct WorkerAnnounceConfig {
    destinations: Vec<Arc<AnnounceDestination>>,
    requests: mpsc::UnboundedReceiver<LookupRequest>,
    cancel: CancellationToken,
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
        Self::destinations(
            urls,
            tls.as_ref(),
            Arc::new(|host| (host, 0).to_socket_addrs().map(Iterator::collect)),
        )
    }

    fn destinations(
        urls: &[Url],
        tls: Option<&rustls::ClientConfig>,
        lookup: Arc<Lookup>,
    ) -> Result<Self, String> {
        let (submit, requests) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let destinations = urls
            .iter()
            .filter(|url| url.scheme() == "http" || tls.is_some())
            .enumerate()
            .map(|(index, url)| {
                let resolver = Arc::new(TrackedResolver {
                    index,
                    active: Arc::default(),
                    lookup: Arc::clone(&lookup),
                    submit: submit.clone(),
                    cancel: cancel.clone(),
                });
                AnnounceDestination::new(url.clone(), tls, resolver).map(Arc::new)
            })
            .collect::<Result<_, _>>()?;
        Ok(Self {
            destinations,
            requests,
            cancel,
        })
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
    index: usize,
    active: Arc<AtomicBool>,
    lookup: Arc<Lookup>,
    submit: mpsc::UnboundedSender<LookupRequest>,
    cancel: CancellationToken,
}

impl TrackedResolver {
    fn is_busy(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }
}

struct ActiveLookup(Arc<AtomicBool>);

impl Drop for ActiveLookup {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

// A destination has at most one queued or running lookup. The HTTP future
// only owns the reply receiver, never the blocking job or its slot.
struct LookupRequest {
    index: usize,
    host: String,
    lookup: Arc<Lookup>,
    reply: oneshot::Sender<std::io::Result<Vec<SocketAddr>>>,
    _slot: ActiveLookup,
}

impl LookupRequest {
    fn run(self, cancel: CancellationToken) {
        if !cancel.is_cancelled() && !self.reply.is_closed() {
            let result = (self.lookup)(&self.host);
            let _ = self.reply.send(result);
        }
    }
}

impl Resolve for TrackedResolver {
    fn resolve(&self, name: Name) -> Resolving {
        if self.cancel.is_cancelled() || self.active.swap(true, Ordering::AcqRel) {
            return Box::pin(async { Err("worker announcement DNS unavailable".into()) });
        }
        let (reply, response) = oneshot::channel();
        let request = LookupRequest {
            index: self.index,
            host: name.as_str().to_owned(),
            lookup: Arc::clone(&self.lookup),
            reply,
            _slot: ActiveLookup(Arc::clone(&self.active)),
        };
        // Rejection drops the request and closes its reply.
        let _ = self.submit.send(request);
        Box::pin(async move {
            let addresses = response.await??;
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
    fn new(
        url: Url,
        tls: Option<&rustls::ClientConfig>,
        resolver: Arc<TrackedResolver>,
    ) -> Result<Self, String> {
        let builder = Client::builder()
            .use_rustls_tls()
            .no_gzip()
            .no_deflate()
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
        self: Arc<Self>,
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

#[derive(Debug)]
enum AnnounceJob {
    Destination { index: usize, first_tick: Instant },
    Dns(usize),
}

struct Restart {
    previous: Instant,
    reason: &'static str,
}

// Count full periods from the original phase, including an exact boundary.
// A loop exiting at the boundary may only restart one period later.
fn next_tick(origin: Instant, now: Instant) -> Instant {
    let periods = (now - origin).as_secs() / PERIOD.as_secs();
    origin + Duration::from_secs(periods * PERIOD.as_secs()) + PERIOD
}

pub struct WorkerAnnounceSupervisor {
    ready: Arc<Notify>,
    cancel: CancellationToken,
    join: tokio::task::JoinHandle<()>,
    retained: Arc<OnceLock<OutstandingJobs<AnnounceJob, ()>>>,
    deadline: Arc<OnceLock<std::time::Instant>>,
}

impl WorkerAnnounceSupervisor {
    pub(crate) fn start(
        config: WorkerAnnounceConfig,
        endpoint: Arc<str>,
        trust: Arc<RpcTrust>,
        coordination: CoordinationExecutor,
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
        Ok(Self::start_with(
            config,
            coordination,
            #[cfg(novarocks_dev_controls)]
            observe_startup,
            move |destination, first_tick, cancel| {
                destination.run(
                    first_tick,
                    Arc::clone(&trust),
                    Arc::clone(&endpoint),
                    cancel,
                    #[cfg(novarocks_dev_controls)]
                    pause.clone(),
                )
            },
        ))
    }

    fn start_with<F>(
        config: WorkerAnnounceConfig,
        coordination: CoordinationExecutor,
        #[cfg(novarocks_dev_controls)] observe_startup: bool,
        launch: impl Fn(Arc<AnnounceDestination>, Instant, CancellationToken) -> F
        + Send
        + Sync
        + 'static,
    ) -> Self
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let ready = Arc::new(Notify::new());
        let published = Arc::clone(&ready);
        let cancel = config.cancel.clone();
        let deadline = Arc::new(OnceLock::new());
        let until = Arc::clone(&deadline);
        let retained = Arc::new(OnceLock::new());
        let emergency = Arc::clone(&retained);
        let executor = coordination.jobs().clone();
        let join = coordination.spawn_supervisor(async move {
            let _guard = SupervisorGuard;
            tokio::select! {
                biased;
                _ = config.cancel.cancelled() => return,
                _ = published.notified() => {}
            }
            #[cfg(novarocks_dev_controls)]
            if observe_startup {
                println!(
                    "{} pid={}",
                    novarocks_observation_markers::WORKER_FIRST_RUNNING_ANNOUNCE,
                    std::process::id(),
                );
            }
            let mut jobs = JobScope::new(move |originals| {
                let _ = emergency.set(originals);
            });
            supervise(config, &executor, &mut jobs, launch).await;

            // The blocking role owner enforces the deadline. If it runs out
            // of time, this same root and its original scope stay together.
            if let Some(at) = until.get() {
                jobs.close(Instant::from_std(*at));
            }
            while let Some((job, result)) = jobs.next().await {
                if let Err(error) = result {
                    tracing::warn!(?job, %error, "worker announcement job failed during shutdown");
                }
            }
        });
        Self {
            ready,
            cancel,
            join,
            retained,
            deadline,
        }
    }

    pub fn publish_ready(&self) {
        self.ready.notify_one();
    }

    pub(crate) fn request_stop(&self) {
        self.cancel.cancel();
    }

    /// Called by the blocking role shutdown owner, never by a coordination
    /// worker. Wait for the actual root exit without entering another runtime.
    pub(crate) fn shutdown_before(
        &mut self,
        deadline: Option<std::time::Instant>,
    ) -> Option<Result<(), String>> {
        if let Some(at) = deadline {
            let _ = self.deadline.set(at);
        }
        self.request_stop();
        let (signal, wake) = std::sync::mpsc::sync_channel(1);
        let waker = Waker::from(Arc::new(JoinWake(signal)));
        let mut context = Context::from_waker(&waker);
        loop {
            if let std::task::Poll::Ready(result) = Pin::new(&mut self.join).poll(&mut context) {
                if let Some(jobs) = self.retained.get() {
                    tracing::error!(
                        pending = jobs.len(),
                        "worker announcement supervisor lost with outstanding jobs"
                    );
                    return None;
                }
                return Some(
                    result.map_err(|error| format!("worker announcement supervisor: {error}")),
                );
            }
            if let Some(at) = self.deadline.get() {
                wake.recv_timeout(at.saturating_duration_since(std::time::Instant::now()))
                    .ok()?;
            } else {
                wake.recv().ok()?;
            }
        }
    }
}

impl Drop for WorkerAnnounceSupervisor {
    fn drop(&mut self) {
        self.request_stop();
    }
}

struct JoinWake(std::sync::mpsc::SyncSender<()>);

impl Wake for JoinWake {
    fn wake(self: Arc<Self>) {
        let _ = self.0.try_send(());
    }
}

struct SupervisorGuard;

impl Drop for SupervisorGuard {
    fn drop(&mut self) {
        if std::thread::panicking() {
            novarocks_process_stop::stop(
                novarocks_process_stop::Category::SharedCorruption,
                "worker_announcement_supervisor",
                "worker announcement supervisor panicked",
            );
        }
    }
}

async fn supervise<F>(
    config: WorkerAnnounceConfig,
    executor: &JobExecutor,
    jobs: &mut JobScope<AnnounceJob, ()>,
    launch: impl Fn(Arc<AnnounceDestination>, Instant, CancellationToken) -> F + Send + Sync + 'static,
) where
    F: Future<Output = ()> + Send + 'static,
{
    let WorkerAnnounceConfig {
        destinations,
        mut requests,
        cancel,
    } = config;
    let launch = Arc::new(launch);
    let start = |jobs: &mut JobScope<AnnounceJob, ()>, index: usize, first_tick| {
        let launch = Arc::clone(&launch);
        let destination = Arc::clone(&destinations[index]);
        let stop = cancel.clone();
        let task = async move {
            if !stop.is_cancelled() {
                launch(destination, first_tick, stop).await;
            }
        };
        let key = AnnounceJob::Destination { index, first_tick };
        assert!(
            jobs.spawn(executor, key, task).is_ok(),
            "open announcement scope"
        );
    };
    let origin = Instant::now();
    for index in 0..destinations.len() {
        if cancel.is_cancelled() {
            return;
        }
        start(jobs, index, origin);
    }

    let mut restarts = BTreeMap::<(Instant, usize), Restart>::new();
    loop {
        let next = restarts.first_key_value().map(|(&(at, _), _)| at);
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            Some((key, result)) = jobs.next(), if !jobs.is_empty() => {
                let (index, previous) = match key {
                    AnnounceJob::Destination { index, first_tick } => (index, first_tick),
                    AnnounceJob::Dns(index) => {
                        if let Err(error) = result {
                            tracing::warn!(index, %error, "worker announcement DNS job failed");
                        }
                        continue;
                    }
                };
                if cancel.is_cancelled() {
                    return;
                }
                let reason = match result {
                    Ok(()) => "unexpected return",
                    Err(error) if error.is_panic() => "panic",
                    Err(_) => "cancelled",
                };
                let at = next_tick(origin, Instant::now());
                tracing::warn!(index, origin = %destinations[index].url.origin().ascii_serialization(), ?previous, reason, ?at, "worker announcement loop exited");
                restarts.insert((at, index), Restart { previous, reason });
            }
            Some(request) = requests.recv() => {
                if cancel.is_cancelled() {
                    return;
                }
                let key = AnnounceJob::Dns(request.index);
                let stop = cancel.clone();
                assert!(jobs.spawn_blocking(executor, key, move || request.run(stop)).is_ok(), "open announcement scope");
            }
            _ = async { tokio::time::sleep_until(next.expect("pending restart")).await }, if next.is_some() => {
                if cancel.is_cancelled() {
                    return;
                }
                let ((at, index), restart) = restarts.pop_first().expect("pending restart");
                let now = Instant::now();
                if now >= at + DEADLINE {
                    restarts.insert((next_tick(origin, now), index), restart);
                    continue;
                }
                tracing::info!(index, origin = %destinations[index].url.origin().ascii_serialization(), previous = ?restart.previous, reason = restart.reason, ?at, "restarting worker announcement loop");
                start(jobs, index, at);
            }
        }
    }
}

#[cfg(test)]
mod tests;

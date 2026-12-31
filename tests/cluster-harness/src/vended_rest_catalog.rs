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

//! Bounded REST Catalog proxy for vended-S3 acceptance tests.
//!
//! By default the proxy forwards standard catalog operations to a real
//! downstream catalog. It changes successful vended table-load and staged-create
//! responses by attaching standard Iceberg `storage-credentials`, then serves
//! one local refresh endpoint with a rotated credential. A scenario may also
//! configure one test-only answer replacement that applies after the
//! downstream catalog has applied a mutation. Audit state records counters
//! and public key ids only; it never retains HTTP headers, bodies, or secret
//! values. An optional local policy terminates synthetic OAuth requests and
//! can adjust individual responses without replaying the catalog operation.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, ensure};
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::Response;
use axum::routing::any;
use novarocks_secret::SecretValue;
use serde_json::{Value, json};

mod storage;
pub use storage::{FileEvent, StorageIssue, StorageRoute, StorageScope, TableStorage};

const ACCESS_DELEGATION_HEADER: &str = "x-iceberg-access-delegation";
const VENDED_CREDENTIALS: &str = "vended-credentials";
const REFRESH_PATH: &str = "/_fixture/vended-credentials/refresh";
const MAX_BODY_BYTES: usize = 64 * 1024 * 1024;
const MAX_KEY_ID_COUNTERS: usize = 2;
const MAX_SCRIPTED_RESPONSE_HOLDS: usize = 8;

/// Secret material for one response-local test credential.
///
/// It has no `Debug` implementation, so a fixture configuration cannot leak
/// its secret access key or session token through diagnostics.
#[derive(Clone)]
pub struct VendedS3Credential {
    access_key_id: String,
    access_key_secret: SecretValue,
    session_token: SecretValue,
    not_after_unix_ms: Option<u64>,
}

impl VendedS3Credential {
    pub fn new(
        access_key_id: impl Into<String>,
        access_key_secret: SecretValue,
        session_token: SecretValue,
    ) -> Result<Self> {
        let access_key_id = access_key_id.into();
        ensure!(
            !access_key_id.trim().is_empty(),
            "vended REST fixture access key id must not be empty"
        );
        ensure!(
            !access_key_secret.is_empty(),
            "vended REST fixture secret access key must not be empty"
        );
        ensure!(
            !session_token.is_empty(),
            "vended REST fixture session token must not be empty"
        );
        Ok(Self {
            access_key_id,
            access_key_secret,
            session_token,
            not_after_unix_ms: None,
        })
    }

    /// Pins the response's declared expiry to the authority that issued this
    /// temporary credential. Unit fixtures without a real STS issuer leave it
    /// unset and use their configured synthetic TTL instead.
    pub fn with_not_after_unix_ms(mut self, not_after_unix_ms: u64) -> Result<Self> {
        ensure!(
            not_after_unix_ms > unix_ms(),
            "vended REST fixture credential expiration must be in the future"
        );
        self.not_after_unix_ms = Some(not_after_unix_ms);
        Ok(self)
    }

    pub fn access_key_id(&self) -> &str {
        &self.access_key_id
    }
}

impl fmt::Debug for VendedS3Credential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("VendedS3Credential")
            .field("access_key_id", &self.access_key_id)
            .field("access_key_secret", &"REDACTED")
            .field("session_token", &"REDACTED")
            .finish()
    }
}

/// Fixed, bounded input for one vended REST proxy.
#[derive(Clone, Debug)]
pub struct VendedRestCatalogConfig {
    pub downstream: String,
    pub scope_prefix: String,
    pub initial: VendedS3Credential,
    pub rotated: VendedS3Credential,
    pub initial_ttl: Duration,
    pub refresh_ttl: Duration,
    /// Test-only behavior for the fixture-owned refresh endpoint. Production
    /// catalog responses are always forwarded unchanged except for the
    /// standard vended credential injection described by this fixture.
    pub refresh_behavior: VendedRefreshBehavior,
    /// Test-only result after a downstream mutation has succeeded. This
    /// models losing or replacing the response without issuing a replayed
    /// catalog mutation. Every mode except `ReplaceAfterSideEffect` applies to
    /// existing-table commits only.
    pub table_commit_response_behavior: VendedTableCommitResponseBehavior,
    /// Holds exactly one successful existing-table commit response after the
    /// downstream catalog has applied it. This models a response-loss window
    /// without manufacturing or replaying a catalog side effect.
    pub hold_first_table_commit_response: bool,
}

/// Bounded test-only responses from the fixture's local credential refresh
/// endpoint.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum VendedRefreshBehavior {
    #[default]
    IssueRotatedCredential,
    FailUnavailable,
}

/// Bounded test-only result returned after a downstream table commit.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum VendedTableCommitResponseBehavior {
    #[default]
    Forward,
    FailUnavailableAfterSideEffect,
    /// Forwards every request of one mutation class to the downstream catalog
    /// and, only when the downstream answered with success, replaces that
    /// answer. The side effect is real and applied exactly once; only the
    /// response the client observes is replaced. Downstream failures and
    /// every other request are forwarded unchanged.
    ReplaceAfterSideEffect(VendedResponseReplacement),
}

/// One post-side-effect response replacement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VendedResponseReplacement {
    pub request: VendedMutationRequest,
    pub answer: VendedReplacementAnswer,
}

/// A standard Iceberg REST mutation request class, recognized by method and
/// path shape (`/v1[/{prefix}]/namespaces/...`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VendedMutationRequest {
    /// `POST .../namespaces/{namespace}/tables/{table}`.
    TableCommit,
    /// `POST .../namespaces/{namespace}/tables` with `"stage-create": true`.
    StageCreate,
    /// `POST .../namespaces`.
    NamespaceCreate,
}

/// The answer that replaces a downstream success.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VendedReplacementAnswer {
    /// HTTP 404 with a standard Iceberg REST `ErrorModel` body.
    NotFound,
    /// HTTP 400 with a standard Iceberg REST `ErrorModel` body.
    BadRequest,
    /// HTTP 200 whose body is an HTML document instead of a catalog response.
    HtmlOk,
}

impl VendedRestCatalogConfig {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.downstream.starts_with("http://") || self.downstream.starts_with("https://"),
            "vended REST fixture downstream must be an HTTP(S) URL"
        );
        ensure!(
            self.scope_prefix.starts_with("s3://"),
            "vended REST fixture credential scope must be an s3:// prefix"
        );
        ensure!(
            !self.scope_prefix.contains('?') && !self.scope_prefix.contains('#'),
            "vended REST fixture credential scope must not contain query or fragment"
        );
        ensure!(
            !self.initial_ttl.is_zero() && !self.refresh_ttl.is_zero(),
            "vended REST fixture credential TTLs must be positive"
        );
        ensure!(
            self.initial.access_key_id != self.rotated.access_key_id,
            "vended REST fixture initial and rotated key ids must differ"
        );
        ensure!(
            !(self.hold_first_table_commit_response
                && matches!(
                    self.table_commit_response_behavior,
                    VendedTableCommitResponseBehavior::ReplaceAfterSideEffect(
                        VendedResponseReplacement {
                            request: VendedMutationRequest::TableCommit,
                            ..
                        }
                    )
                )),
            "vended REST fixture cannot both hold and replace a table commit response"
        );
        Ok(())
    }
}

/// Non-secret, bounded fixture observations.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct VendedRestCatalogAudit {
    pub table_loads: u64,
    pub staged_creates: u64,
    pub table_commits: u64,
    pub refreshes: u64,
    pub refresh_failures: u64,
    pub issued_key_ids: BTreeMap<String, u64>,
    /// Requests of the configured replacement class that were forwarded to
    /// the downstream catalog, whatever the downstream answered.
    pub replacement_class_requests: u64,
    /// Downstream successes whose response was replaced after the side effect.
    pub replaced_responses: u64,
}

/// One consumer identity bound to this fixture's exact refresh capability.
///
/// The HTTP refresh request carries the bearer principal, but not the catalog
/// generation or storage scope. The caller must bind those facts to the unique
/// BE configuration and this task-private endpoint before arming the hold.
#[derive(Clone)]
pub struct VendedRefreshTarget {
    pub be_index: usize,
    pub authority_id: String,
    pub catalog_generation: String,
    pub scope_prefix: String,
    pub endpoint: String,
    bearer_token: SecretValue,
}

impl VendedRefreshTarget {
    pub fn new(
        be_index: usize,
        authority_id: impl Into<String>,
        catalog_generation: impl Into<String>,
        scope_prefix: impl Into<String>,
        endpoint: impl Into<String>,
        bearer_token: SecretValue,
    ) -> Result<Self> {
        let target = Self {
            be_index,
            authority_id: authority_id.into(),
            catalog_generation: catalog_generation.into(),
            scope_prefix: scope_prefix.into(),
            endpoint: endpoint.into(),
            bearer_token,
        };
        ensure!(
            !target.authority_id.trim().is_empty()
                && !target.catalog_generation.trim().is_empty()
                && !target.bearer_token.is_empty(),
            "target refresh identity and principal must be nonempty"
        );
        Ok(target)
    }
}

impl fmt::Debug for VendedRefreshTarget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("VendedRefreshTarget")
            .field("be_index", &self.be_index)
            .field("authority_id", &self.authority_id)
            .field("catalog_generation", &self.catalog_generation)
            .field("scope_prefix", &"VALIDATED_AT_ARM")
            .field("endpoint", &"VALIDATED_AT_ARM")
            .field("bearer_token", &"REDACTED")
            .finish()
    }
}

/// Non-secret evidence for the one identified acquisition. A nonzero reject
/// count invalidates the target witness, including after its response release.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VendedTargetedRefreshAudit {
    pub be_index: usize,
    pub authority_id: String,
    pub catalog_generation: String,
    pub scope_prefix: String,
    pub endpoint: String,
    pub request_sequence: Option<u64>,
    pub matching_requests: u64,
    pub mismatched_requests: u64,
    pub ambiguous_requests: u64,
    pub released: bool,
    pub response_issued: bool,
}

/// A test authority installed for one private catalog. The borrowed headers
/// and body must never be retained or copied to audit records.
pub trait RestCatalogPolicy: Send + Sync {
    fn decide(
        &self,
        method: &Method,
        uri: &Uri,
        headers: &HeaderMap,
        body: &[u8],
    ) -> CatalogDecision;
}

pub enum CatalogDecision {
    /// An authorization response or refusal. No catalog call is made.
    Respond(StatusCode, Value),
    Forward(CatalogForward),
}

pub type CatalogReply = Box<dyn FnOnce(StatusCode, &mut Value) -> Result<()> + Send>;

#[derive(Clone, Copy, Eq, PartialEq, Default)]
pub enum CredentialDelivery {
    #[default]
    Endpoint,
    Load,
    Reload,
    /// The policy installs its own table-specific credentials.
    Policy,
}

pub struct CatalogForward {
    /// Index in observe_callers, established by the synthetic issuer.
    pub caller: usize,
    /// A published table can require a fresh load instead of a separate GET.
    pub credentials: CredentialDelivery,
    /// Receives the real response status, and JSON on non-empty successes.
    pub reply: CatalogReply,
}

pub struct VendedRestCatalogFixture {
    uri: String,
    audit: Arc<Mutex<VendedRestCatalogAudit>>,
    callers: Arc<Mutex<Option<VendedCallerObservation>>>,
    commit_response_hold: Option<Arc<CommitResponseHold>>,
    table_load_holds: Arc<ResponseHoldSequence>,
    refresh_holds: Arc<RefreshHoldSequence>,
    targeted_refresh: Arc<TargetedRefreshHold>,
    refresh_endpoint_override: Arc<Mutex<Option<String>>>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl VendedRestCatalogFixture {
    pub fn start(config: VendedRestCatalogConfig) -> Result<Self> {
        Self::start_inner(config, None)
    }

    pub fn start_with_policy(
        config: VendedRestCatalogConfig,
        policy: Arc<dyn RestCatalogPolicy>,
    ) -> Result<Self> {
        Self::start_inner(config, Some(policy))
    }

    fn start_inner(
        config: VendedRestCatalogConfig,
        policy: Option<Arc<dyn RestCatalogPolicy>>,
    ) -> Result<Self> {
        config.validate()?;
        let listener = std::net::TcpListener::bind("127.0.0.1:0")
            .context("bind vended REST catalog fixture listener")?;
        listener
            .set_nonblocking(true)
            .context("set vended REST catalog fixture listener nonblocking")?;
        let address = listener
            .local_addr()
            .context("read vended REST catalog fixture address")?;
        ensure!(
            address.ip().is_loopback(),
            "vended REST catalog fixture bound a non-loopback address"
        );
        let uri = format!("http://{address}");
        let audit = Arc::new(Mutex::new(VendedRestCatalogAudit::default()));
        let callers = Arc::new(Mutex::new(None));
        let table_load_holds = Arc::new(ResponseHoldSequence::default());
        let refresh_holds = Arc::new(RefreshHoldSequence::default());
        let targeted_refresh = Arc::new(TargetedRefreshHold::new(config.scope_prefix.clone()));
        let refresh_endpoint_override = Arc::new(Mutex::new(None));
        let state = AppState {
            policy,
            downstream: config.downstream.trim_end_matches('/').to_string(),
            scope_prefix: config.scope_prefix,
            initial: config.initial,
            rotated: config.rotated,
            initial_ttl: config.initial_ttl,
            refresh_ttl: config.refresh_ttl,
            refresh_behavior: config.refresh_behavior,
            table_commit_response_behavior: config.table_commit_response_behavior,
            refresh_endpoint: format!("{uri}{REFRESH_PATH}"),
            client: reqwest::Client::builder()
                .no_proxy()
                .build()
                .context("build vended REST catalog fixture client")?,
            audit: Arc::clone(&audit),
            callers: Arc::clone(&callers),
            table_load_holds: Arc::clone(&table_load_holds),
            refresh_holds: Arc::clone(&refresh_holds),
            targeted_refresh: Arc::clone(&targeted_refresh),
            refresh_endpoint_override: Arc::clone(&refresh_endpoint_override),
            commit_response_hold: config
                .hold_first_table_commit_response
                .then(|| Arc::new(CommitResponseHold::default())),
        };
        let commit_response_hold = state.commit_response_hold.clone();
        let (shutdown, shutdown_rx) = tokio::sync::oneshot::channel();
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
        let thread = std::thread::Builder::new()
            .name("vended-rest-catalog-fixture".to_string())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("build vended REST catalog fixture runtime");
                runtime.block_on(async move {
                    let listener = tokio::net::TcpListener::from_std(listener)
                        .expect("adopt vended REST catalog fixture listener");
                    ready_tx
                        .send(())
                        .expect("signal vended REST catalog fixture ready");
                    axum::serve(listener, router(state))
                        .with_graceful_shutdown(async move {
                            let _ = shutdown_rx.await;
                        })
                        .await
                        .expect("serve vended REST catalog fixture");
                });
            })
            .context("start vended REST catalog fixture thread")?;
        ready_rx
            .recv_timeout(Duration::from_secs(5))
            .context("wait for vended REST catalog fixture readiness")?;
        Ok(Self {
            uri,
            audit,
            callers,
            commit_response_hold,
            table_load_holds,
            refresh_holds,
            targeted_refresh,
            refresh_endpoint_override,
            shutdown: Some(shutdown),
            thread: Some(thread),
        })
    }

    pub fn uri(&self) -> &str {
        &self.uri
    }

    pub fn audit(&self) -> VendedRestCatalogAudit {
        self.audit
            .lock()
            .expect("vended REST catalog fixture audit lock poisoned")
            .clone()
    }

    pub fn observe_callers(&self, principals: Vec<SecretValue>) -> Result<()> {
        ensure!(
            !principals.is_empty(),
            "the catalog fixture needs at least one expected caller"
        );
        let mut slot = self
            .callers
            .lock()
            .map_err(|_| anyhow::anyhow!("vended REST caller observer poisoned"))?;
        ensure!(
            slot.is_none(),
            "the catalog fixture caller list has already been installed"
        );
        let outcomes = vec![VendedCallerRequests::default(); principals.len()];
        *slot = Some(VendedCallerObservation {
            principals,
            outcomes,
            unknown: 0,
        });
        Ok(())
    }

    pub fn caller_audit(&self) -> Result<(Vec<VendedCallerRequests>, u64)> {
        let slot = self
            .callers
            .lock()
            .map_err(|_| anyhow::anyhow!("vended REST caller observer poisoned"))?;
        let observed = slot
            .as_ref()
            .context("missing vended REST caller observer")?;
        Ok((observed.outcomes.clone(), observed.unknown))
    }

    /// Wait until the fixture has forwarded one table commit successfully and
    /// is holding only its response. The table mutation is already durable at
    /// the downstream authority when this returns.
    pub fn wait_for_held_table_commit(&self, timeout: Duration) -> Result<()> {
        let hold = self.commit_response_hold.as_ref().ok_or_else(|| {
            anyhow::anyhow!("vended REST fixture was not configured to hold a table commit")
        })?;
        let deadline = std::time::Instant::now() + timeout;
        while !hold.observed.load(Ordering::SeqCst) {
            ensure!(
                std::time::Instant::now() < deadline,
                "timed out waiting for a successful vended REST table commit to be held; audit={:?}",
                self.audit()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        Ok(())
    }

    /// Releases the one configured response hold. It is idempotent so failure
    /// cleanup can safely call it after an attempt terminalizes.
    pub fn release_held_table_commit_response(&self) {
        if let Some(hold) = &self.commit_response_hold {
            hold.release();
        }
    }

    /// Arms a bounded sequence of table-load response barriers. Each held
    /// response is already counted in the non-secret audit before it waits.
    pub fn arm_table_load_holds(&self, count: usize) -> Result<()> {
        self.table_load_holds.arm(count)
    }

    pub fn wait_for_held_table_load(&self, ordinal: usize, timeout: Duration) -> Result<()> {
        self.table_load_holds.wait_for_observation(ordinal, timeout)
    }

    pub fn release_held_table_load(&self, ordinal: usize) -> Result<()> {
        self.table_load_holds.release(ordinal)
    }

    /// Arms bounded refresh-response barriers with a fixed, non-secret reply
    /// behavior per request. The response is held only after its request is
    /// recorded, so a scenario can prove request ordering without a timer.
    pub fn arm_refresh_holds(&self, behaviors: &[VendedRefreshBehavior]) -> Result<()> {
        ensure!(
            !self.targeted_refresh.is_armed(),
            "targeted refresh hold is already armed"
        );
        self.refresh_holds.arm(behaviors)
    }

    /// Arms one exact consumer acquisition. The fixture checks endpoint and
    /// scope at setup, then matches the bearer principal on the incoming HTTP
    /// request. Any other request poisons the witness and receives no credential.
    pub fn arm_targeted_refresh_hold(
        &self,
        target: VendedRefreshTarget,
        behavior: VendedRefreshBehavior,
    ) -> Result<()> {
        self.arm_targeted_refresh_hold_with_retries(target, behavior, false)
    }

    /// Hold every HTTP retry from the same identified consumer during one
    /// bounded acquisition. The scenario must start only one read while armed.
    pub fn arm_targeted_refresh_retry_hold(&self, target: VendedRefreshTarget) -> Result<()> {
        self.arm_targeted_refresh_hold_with_retries(
            target,
            VendedRefreshBehavior::FailUnavailable,
            true,
        )
    }

    fn arm_targeted_refresh_hold_with_retries(
        &self,
        target: VendedRefreshTarget,
        behavior: VendedRefreshBehavior,
        allow_retries: bool,
    ) -> Result<()> {
        ensure!(
            target.endpoint == format!("{}{REFRESH_PATH}", self.uri),
            "target refresh endpoint does not match this fixture"
        );
        ensure!(
            target.scope_prefix == self.targeted_refresh.scope_prefix(),
            "target refresh scope does not match this fixture"
        );
        ensure!(
            !self.refresh_holds.is_armed(),
            "ordinal refresh holds are already armed"
        );
        self.targeted_refresh.arm(target, behavior, allow_retries)
    }

    pub fn wait_for_targeted_refresh(
        &self,
        timeout: Duration,
    ) -> Result<VendedTargetedRefreshAudit> {
        self.targeted_refresh.wait_for_observation(timeout)
    }

    pub fn release_targeted_refresh(&self) -> Result<()> {
        self.targeted_refresh.release()
    }

    pub fn targeted_refresh_audit(&self) -> Option<VendedTargetedRefreshAudit> {
        self.targeted_refresh.audit()
    }

    /// End a completed targeted observation before unrelated later reads.
    /// An unobserved or poisoned hold cannot be silently disarmed.
    pub fn finish_targeted_refresh_hold(&self) -> Result<VendedTargetedRefreshAudit> {
        self.targeted_refresh.finish()
    }

    /// Advertise an independently observed loopback credentials endpoint.
    /// Consumers must use the announced path and the exact deployment origin policy.
    pub fn advertise_external_refresh_endpoint(&self, endpoint: String) -> Result<()> {
        ensure!(
            endpoint.starts_with("http://127.0.0.1:")
                && endpoint.ends_with(REFRESH_PATH)
                && !endpoint.contains('?')
                && endpoint != format!("{}{REFRESH_PATH}", self.uri),
            "external refresh endpoint must be a distinct loopback fixture path"
        );
        let mut slot = self
            .refresh_endpoint_override
            .lock()
            .expect("vended REST refresh endpoint override lock poisoned");
        ensure!(
            slot.is_none(),
            "refresh endpoint override was already configured"
        );
        *slot = Some(endpoint);
        Ok(())
    }

    pub fn wait_for_held_refresh(&self, ordinal: usize, timeout: Duration) -> Result<()> {
        self.refresh_holds.wait_for_observation(ordinal, timeout)
    }

    pub fn release_held_refresh(&self, ordinal: usize) -> Result<()> {
        self.refresh_holds.release(ordinal)
    }
}

impl fmt::Debug for VendedRestCatalogFixture {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("VendedRestCatalogFixture")
            .field("uri", &self.uri)
            .field("audit", &self.audit())
            .finish()
    }
}

impl Drop for VendedRestCatalogFixture {
    fn drop(&mut self) {
        self.release_held_table_commit_response();
        self.table_load_holds.release_all();
        self.refresh_holds.release_all();
        self.targeted_refresh.release_all();
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

struct AppState {
    policy: Option<Arc<dyn RestCatalogPolicy>>,
    downstream: String,
    scope_prefix: String,
    initial: VendedS3Credential,
    rotated: VendedS3Credential,
    initial_ttl: Duration,
    refresh_ttl: Duration,
    refresh_behavior: VendedRefreshBehavior,
    table_commit_response_behavior: VendedTableCommitResponseBehavior,
    refresh_endpoint: String,
    client: reqwest::Client,
    audit: Arc<Mutex<VendedRestCatalogAudit>>,
    callers: Arc<Mutex<Option<VendedCallerObservation>>>,
    table_load_holds: Arc<ResponseHoldSequence>,
    refresh_holds: Arc<RefreshHoldSequence>,
    targeted_refresh: Arc<TargetedRefreshHold>,
    refresh_endpoint_override: Arc<Mutex<Option<String>>>,
    commit_response_hold: Option<Arc<CommitResponseHold>>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct VendedCallerRequests {
    pub configuration: u64,
    pub table_load: u64,
    pub credential_endpoint: u64,
    pub other: u64,
}

struct VendedCallerObservation {
    principals: Vec<SecretValue>,
    outcomes: Vec<VendedCallerRequests>,
    unknown: u64,
}

impl VendedCallerObservation {
    fn record(&mut self, method: &Method, uri: &Uri, headers: &HeaderMap) {
        let mut authorization = headers.get_all(axum::http::header::AUTHORIZATION).iter();
        let bearer = authorization
            .next()
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "));
        let principal = bearer
            .filter(|_| authorization.next().is_none())
            .and_then(|value| {
                self.principals
                    .iter()
                    .position(|expected| expected.expose_secret() == value)
            });
        self.record_caller(method, uri, principal);
    }

    fn record_caller(&mut self, method: &Method, uri: &Uri, principal: Option<usize>) {
        let Some(counts) = principal.and_then(|i| self.outcomes.get_mut(i)) else {
            self.unknown += 1;
            return;
        };
        let path = uri.path();
        match (method, path) {
            (&Method::GET, "/v1/config") => counts.configuration += 1,
            (_, REFRESH_PATH) => counts.credential_endpoint += 1,
            (&Method::GET, path) if path.contains("/tables/") => counts.table_load += 1,
            _ => counts.other += 1,
        }
    }
}

#[derive(Default)]
struct ResponseHoldSequence {
    state: Mutex<ResponseHoldSequenceState>,
}

#[derive(Default)]
struct ResponseHoldSequenceState {
    holds: Vec<Arc<ResponseHold>>,
    next: usize,
}

impl ResponseHoldSequence {
    fn arm(&self, count: usize) -> Result<()> {
        ensure!(
            (1..=MAX_SCRIPTED_RESPONSE_HOLDS).contains(&count),
            "vended REST fixture table-load hold count must be between 1 and {MAX_SCRIPTED_RESPONSE_HOLDS}"
        );
        let mut state = self
            .state
            .lock()
            .expect("vended REST fixture table-load hold lock poisoned");
        ensure!(
            state.holds.is_empty()
                || (state.next == state.holds.len()
                    && state.holds.iter().all(|hold| hold.is_released())),
            "vended REST fixture table-load holds are already armed"
        );
        state.holds = (0..count)
            .map(|_| Arc::new(ResponseHold::default()))
            .collect();
        state.next = 0;
        Ok(())
    }

    fn next(&self) -> Option<Arc<ResponseHold>> {
        let mut state = self
            .state
            .lock()
            .expect("vended REST fixture table-load hold lock poisoned");
        let hold = state.holds.get(state.next).cloned();
        state.next += usize::from(hold.is_some());
        hold
    }

    fn hold_at(&self, ordinal: usize) -> Result<Arc<ResponseHold>> {
        self.state
            .lock()
            .expect("vended REST fixture table-load hold lock poisoned")
            .holds
            .get(ordinal)
            .cloned()
            .ok_or_else(|| {
                anyhow::anyhow!("vended REST fixture has no armed table-load hold {ordinal}")
            })
    }

    fn wait_for_observation(&self, ordinal: usize, timeout: Duration) -> Result<()> {
        let hold = self.hold_at(ordinal)?;
        ensure!(
            hold.wait_for_observation(timeout),
            "timed out waiting for vended REST table-load hold {ordinal}"
        );
        Ok(())
    }

    fn release(&self, ordinal: usize) -> Result<()> {
        self.hold_at(ordinal)?.release();
        Ok(())
    }

    fn release_all(&self) {
        let holds = self
            .state
            .lock()
            .expect("vended REST fixture table-load hold lock poisoned")
            .holds
            .to_vec();
        for hold in holds {
            hold.release();
        }
    }
}

struct RefreshResponseHold {
    behavior: VendedRefreshBehavior,
    hold: Arc<ResponseHold>,
}

#[derive(Default)]
struct RefreshHoldSequence {
    state: Mutex<RefreshHoldSequenceState>,
}

#[derive(Default)]
struct RefreshHoldSequenceState {
    holds: Vec<RefreshResponseHold>,
    next: usize,
}

impl RefreshHoldSequence {
    fn is_armed(&self) -> bool {
        let state = self
            .state
            .lock()
            .expect("vended REST fixture refresh hold lock poisoned");
        !state.holds.is_empty()
            && (state.next != state.holds.len()
                || state.holds.iter().any(|entry| !entry.hold.is_released()))
    }

    fn arm(&self, behaviors: &[VendedRefreshBehavior]) -> Result<()> {
        ensure!(
            !behaviors.is_empty() && behaviors.len() <= MAX_SCRIPTED_RESPONSE_HOLDS,
            "vended REST fixture refresh hold count must be between 1 and {MAX_SCRIPTED_RESPONSE_HOLDS}"
        );
        let mut state = self
            .state
            .lock()
            .expect("vended REST fixture refresh hold lock poisoned");
        ensure!(
            state.holds.is_empty()
                || (state.next == state.holds.len()
                    && state.holds.iter().all(|entry| entry.hold.is_released())),
            "vended REST fixture refresh holds are already armed"
        );
        state.holds = behaviors
            .iter()
            .copied()
            .map(|behavior| RefreshResponseHold {
                behavior,
                hold: Arc::new(ResponseHold::default()),
            })
            .collect();
        state.next = 0;
        Ok(())
    }

    fn next(&self) -> Option<RefreshResponseHold> {
        let mut state = self
            .state
            .lock()
            .expect("vended REST fixture refresh hold lock poisoned");
        let hold = state
            .holds
            .get(state.next)
            .map(|entry| RefreshResponseHold {
                behavior: entry.behavior,
                hold: Arc::clone(&entry.hold),
            });
        state.next += usize::from(hold.is_some());
        hold
    }

    fn hold_at(&self, ordinal: usize) -> Result<Arc<ResponseHold>> {
        self.state
            .lock()
            .expect("vended REST fixture refresh hold lock poisoned")
            .holds
            .get(ordinal)
            .map(|entry| Arc::clone(&entry.hold))
            .ok_or_else(|| {
                anyhow::anyhow!("vended REST fixture has no armed refresh hold {ordinal}")
            })
    }

    fn wait_for_observation(&self, ordinal: usize, timeout: Duration) -> Result<()> {
        let hold = self.hold_at(ordinal)?;
        ensure!(
            hold.wait_for_observation(timeout),
            "timed out waiting for vended REST refresh hold {ordinal}"
        );
        Ok(())
    }

    fn release(&self, ordinal: usize) -> Result<()> {
        self.hold_at(ordinal)?.release();
        Ok(())
    }

    fn release_all(&self) {
        let holds = self
            .state
            .lock()
            .expect("vended REST fixture refresh hold lock poisoned")
            .holds
            .iter()
            .map(|entry| Arc::clone(&entry.hold))
            .collect::<Vec<_>>();
        for hold in holds {
            hold.release();
        }
    }
}

struct TargetedRefreshEntry {
    target: VendedRefreshTarget,
    behavior: VendedRefreshBehavior,
    hold: Arc<ResponseHold>,
    audit: VendedTargetedRefreshAudit,
    poisoned: bool,
    allow_retries: bool,
}

struct TargetedRefreshHold {
    scope_prefix: String,
    state: Mutex<Option<TargetedRefreshEntry>>,
    changed: Condvar,
}

enum TargetedRefreshDecision {
    Inactive,
    Matched(Arc<ResponseHold>, VendedRefreshBehavior),
    Rejected,
}

impl TargetedRefreshHold {
    fn new(scope_prefix: String) -> Self {
        Self {
            scope_prefix,
            state: Mutex::new(None),
            changed: Condvar::new(),
        }
    }

    fn scope_prefix(&self) -> &str {
        &self.scope_prefix
    }

    fn is_armed(&self) -> bool {
        self.state
            .lock()
            .expect("vended REST targeted refresh lock poisoned")
            .is_some()
    }

    fn arm(
        &self,
        target: VendedRefreshTarget,
        behavior: VendedRefreshBehavior,
        allow_retries: bool,
    ) -> Result<()> {
        let mut state = self
            .state
            .lock()
            .expect("vended REST targeted refresh lock poisoned");
        ensure!(state.is_none(), "targeted refresh hold is already armed");
        let audit = VendedTargetedRefreshAudit {
            be_index: target.be_index,
            authority_id: target.authority_id.clone(),
            catalog_generation: target.catalog_generation.clone(),
            scope_prefix: target.scope_prefix.clone(),
            endpoint: target.endpoint.clone(),
            request_sequence: None,
            matching_requests: 0,
            mismatched_requests: 0,
            ambiguous_requests: 0,
            released: false,
            response_issued: false,
        };
        *state = Some(TargetedRefreshEntry {
            target,
            behavior,
            hold: Arc::new(ResponseHold::default()),
            audit,
            poisoned: false,
            allow_retries,
        });
        Ok(())
    }

    fn select(
        &self,
        headers: &HeaderMap,
        valid_request: bool,
        request_sequence: u64,
    ) -> TargetedRefreshDecision {
        let mut state = self
            .state
            .lock()
            .expect("vended REST targeted refresh lock poisoned");
        let Some(entry) = state.as_mut() else {
            return TargetedRefreshDecision::Inactive;
        };
        let mut authorization = headers.get_all(axum::http::header::AUTHORIZATION).iter();
        let first = authorization.next();
        let unique = first.is_some() && authorization.next().is_none();
        let expected = format!("Bearer {}", entry.target.bearer_token.expose_secret());
        let matches = unique && first.is_some_and(|value| value.as_bytes() == expected.as_bytes());
        if valid_request
            && matches
            && !entry.poisoned
            && !entry.audit.released
            && (entry.audit.request_sequence.is_none() || entry.allow_retries)
        {
            entry.audit.request_sequence.get_or_insert(request_sequence);
            entry.audit.matching_requests += 1;
            self.changed.notify_all();
            return TargetedRefreshDecision::Matched(Arc::clone(&entry.hold), entry.behavior);
        }
        if matches || !unique || !valid_request {
            entry.audit.ambiguous_requests += 1;
        } else {
            entry.audit.mismatched_requests += 1;
        }
        entry.poisoned = true;
        entry.hold.release();
        self.changed.notify_all();
        TargetedRefreshDecision::Rejected
    }

    fn wait_for_observation(&self, timeout: Duration) -> Result<VendedTargetedRefreshAudit> {
        let state = self
            .state
            .lock()
            .expect("vended REST targeted refresh lock poisoned");
        ensure!(state.is_some(), "targeted refresh hold is not armed");
        let (state, _) = self
            .changed
            .wait_timeout_while(state, timeout, |state| {
                state
                    .as_ref()
                    .is_some_and(|entry| entry.audit.request_sequence.is_none() && !entry.poisoned)
            })
            .expect("vended REST targeted refresh lock poisoned");
        let entry = state.as_ref().expect("targeted refresh remains armed");
        ensure!(
            !entry.poisoned,
            "targeted refresh witness rejected a mismatched or ambiguous request: {:?}",
            entry.audit
        );
        ensure!(
            entry.audit.request_sequence.is_some(),
            "timed out waiting for identified consumer refresh: {:?}",
            entry.audit
        );
        Ok(entry.audit.clone())
    }

    fn release(&self) -> Result<()> {
        let mut state = self
            .state
            .lock()
            .expect("vended REST targeted refresh lock poisoned");
        let entry = state
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("targeted refresh hold is not armed"))?;
        ensure!(
            entry.audit.request_sequence.is_some() && !entry.poisoned,
            "targeted refresh has no clean observed request: {:?}",
            entry.audit
        );
        entry.audit.released = true;
        entry.hold.release();
        Ok(())
    }

    fn complete_response(&self, request_sequence: u64, issued: bool) -> bool {
        if let Some(entry) = self
            .state
            .lock()
            .expect("vended REST targeted refresh lock poisoned")
            .as_mut()
            && (entry.audit.request_sequence == Some(request_sequence) || entry.allow_retries)
        {
            if entry.poisoned {
                return false;
            }
            entry.audit.response_issued |= issued;
            return true;
        }
        false
    }

    fn audit(&self) -> Option<VendedTargetedRefreshAudit> {
        self.state
            .lock()
            .expect("vended REST targeted refresh lock poisoned")
            .as_ref()
            .map(|entry| entry.audit.clone())
    }

    fn finish(&self) -> Result<VendedTargetedRefreshAudit> {
        let mut state = self
            .state
            .lock()
            .expect("vended REST targeted refresh lock poisoned");
        let entry = state
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("targeted refresh hold is not armed"))?;
        ensure!(
            !entry.poisoned
                && entry.audit.request_sequence.is_some()
                && entry.audit.released
                && entry.audit.response_issued,
            "targeted refresh cannot finish without a clean issued response: {:?}",
            entry.audit
        );
        Ok(state.take().expect("checked entry").audit)
    }

    fn release_all(&self) {
        if let Some(entry) = self
            .state
            .lock()
            .expect("vended REST targeted refresh lock poisoned")
            .as_ref()
        {
            entry.hold.release();
        }
    }
}

#[derive(Default)]
struct ResponseHold {
    state: Mutex<ResponseHoldState>,
    observed: Condvar,
    released: tokio::sync::Notify,
}

#[derive(Default)]
struct ResponseHoldState {
    observed: bool,
    released: bool,
}

impl ResponseHold {
    async fn hold_after_observation(&self) {
        let should_wait = {
            let mut state = self
                .state
                .lock()
                .expect("vended REST response hold lock poisoned");
            state.observed = true;
            self.observed.notify_all();
            !state.released
        };
        if !should_wait {
            return;
        }
        loop {
            let notified = self.released.notified();
            if self
                .state
                .lock()
                .expect("vended REST response hold lock poisoned")
                .released
            {
                return;
            }
            notified.await;
        }
    }

    fn wait_for_observation(&self, timeout: Duration) -> bool {
        let state = self
            .state
            .lock()
            .expect("vended REST response hold lock poisoned");
        let (state, _) = self
            .observed
            .wait_timeout_while(state, timeout, |state| !state.observed)
            .expect("vended REST response hold lock poisoned");
        state.observed
    }

    fn release(&self) {
        let mut state = self
            .state
            .lock()
            .expect("vended REST response hold lock poisoned");
        state.released = true;
        drop(state);
        self.released.notify_waiters();
    }

    fn is_released(&self) -> bool {
        self.state
            .lock()
            .expect("vended REST response hold lock poisoned")
            .released
    }
}

#[derive(Default)]
struct CommitResponseHold {
    observed: AtomicBool,
    released: AtomicBool,
    release: tokio::sync::Notify,
}

impl CommitResponseHold {
    async fn hold_after_side_effect(&self) {
        if self
            .observed
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }
        while !self.released.load(Ordering::SeqCst) {
            self.release.notified().await;
        }
    }

    fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
        self.release.notify_waiters();
    }
}

fn router(state: AppState) -> Router {
    Router::new()
        .fallback(any(dispatch))
        .with_state(Arc::new(state))
}

async fn dispatch(State(state): State<Arc<AppState>>, request: Request) -> Response {
    let (mut parts, body) = request.into_parts();
    let bytes = match axum::body::to_bytes(body, MAX_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(error) => return temporary_failure(format!("read catalog request body: {error}")),
    };
    let decision = state
        .policy
        .as_ref()
        .map(|policy| policy.decide(&parts.method, &parts.uri, &parts.headers, &bytes));
    if let Some(observed) = state
        .callers
        .lock()
        .expect("vended REST caller observer poisoned")
        .as_mut()
    {
        match &decision {
            None => observed.record(&parts.method, &parts.uri, &parts.headers),
            Some(CatalogDecision::Forward(request)) => {
                observed.record_caller(&parts.method, &parts.uri, Some(request.caller));
            }
            // Token grants and denials have their own local observations.
            Some(CatalogDecision::Respond(..)) => {}
        }
    }
    let policy = match decision {
        Some(CatalogDecision::Respond(status, value)) => {
            let mut response = json_response(value);
            *response.status_mut() = status;
            return response;
        }
        Some(CatalogDecision::Forward(policy)) => Some(policy),
        None => None,
    };
    if parts.uri.path() == REFRESH_PATH {
        let policy_provided = policy
            .as_ref()
            .is_some_and(|p| p.credentials == CredentialDelivery::Policy);
        let response = refresh_response(
            &state,
            &parts.method,
            &parts.uri,
            &parts.headers,
            policy_provided,
        )
        .await;
        return apply_policy(response, policy).await;
    }
    if policy.is_some() {
        // The downstream metadata service does not participate in the exchange.
        parts.headers.remove(axum::http::header::AUTHORIZATION);
        parts.headers.remove(axum::http::header::ACCEPT_ENCODING);
    }
    let policy_load =
        policy.is_some() && parts.method == Method::GET && parts.uri.path().contains("/tables/");
    let credentials = policy
        .as_ref()
        .map(|request| request.credentials)
        .unwrap_or_default();
    let action = vended_action(&parts.method, &parts.uri, &parts.headers, &bytes);
    let is_table_commit = is_existing_table_commit(&parts.method, &parts.uri);
    let hold_table_commit = is_table_commit
        .then(|| state.commit_response_hold.clone())
        .flatten();
    let replacement = match state.table_commit_response_behavior {
        VendedTableCommitResponseBehavior::ReplaceAfterSideEffect(replacement)
            if mutation_request(&parts.method, &parts.uri, &bytes) == Some(replacement.request) =>
        {
            Some(replacement)
        }
        _ => None,
    };
    let response = proxy_request(&state, parts.method, parts.uri, parts.headers, bytes).await;
    let response = apply_policy(response, policy).await;
    if let Some(replacement) = replacement {
        let replaced = response.status().is_success();
        record_replacement(&state.audit, replacement.request, replaced);
        if replaced {
            return replacement_response(replacement);
        }
        return response;
    }
    if response.status().is_success() {
        if let Some(hold) = hold_table_commit {
            record_issue(&state.audit, VendedAction::TableCommit, "");
            hold.hold_after_side_effect().await;
        }
        if is_table_commit
            && state.table_commit_response_behavior
                == VendedTableCommitResponseBehavior::FailUnavailableAfterSideEffect
        {
            record_issue(&state.audit, VendedAction::TableCommit, "");
            return temporary_failure(
                "configured response loss after vended table commit side effect",
            );
        }
    }
    if !response.status().is_success() {
        return response;
    }
    let hold = (policy_load || matches!(action, Some(VendedAction::TableLoad)))
        .then(|| state.table_load_holds.next())
        .flatten();
    let response = match action {
        Some(action) => inject_credentials(&state, action, response, credentials).await,
        None => response,
    };
    if let Some(hold) = hold {
        hold.hold_after_observation().await;
    }
    response
}

async fn apply_policy(response: Response, policy: Option<CatalogForward>) -> Response {
    let Some(policy) = policy else {
        return response;
    };
    let (parts, body) = response.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, MAX_BODY_BYTES).await else {
        return temporary_failure("read controlled catalog response");
    };
    let has_json = parts.status.is_success() && !bytes.is_empty();
    let mut value = if has_json {
        let Ok(value) = serde_json::from_slice(&bytes) else {
            return temporary_failure("decode controlled catalog response");
        };
        value
    } else {
        Value::Null
    };
    if (policy.reply)(parts.status, &mut value).is_err() {
        return temporary_failure("apply catalog response policy");
    }
    let bytes = if has_json {
        Bytes::from(value.to_string())
    } else {
        bytes
    };
    response_with_headers(parts.status, parts.headers, bytes)
}

#[derive(Clone, Copy)]
enum VendedAction {
    TableLoad,
    StagedCreate,
    TableCommit,
}

fn is_existing_table_commit(method: &Method, uri: &Uri) -> bool {
    method == Method::POST && uri.path().contains("/tables/") && !uri.path().ends_with("/tables")
}

fn vended_action(
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
) -> Option<VendedAction> {
    let vended = headers
        .get(ACCESS_DELEGATION_HEADER)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case(VENDED_CREDENTIALS));
    if !vended || !uri.path().contains("/v1/") {
        return None;
    }
    if method == Method::GET && uri.path().contains("/tables/") {
        return Some(VendedAction::TableLoad);
    }
    if method != Method::POST || !uri.path().ends_with("/tables") {
        return None;
    }
    serde_json::from_slice::<Value>(body)
        .ok()
        .filter(|value| value.get("stage-create").and_then(Value::as_bool) == Some(true))
        .map(|_| VendedAction::StagedCreate)
}

/// Classifies one standard Iceberg REST mutation by its exact path shape:
/// `/v1[/{prefix}]/namespaces[/{namespace}/tables[/{table}]]`. Anything else,
/// including `/v1/tables/rename` and table sub-resources such as metrics, is
/// not a replacement candidate.
fn mutation_request(method: &Method, uri: &Uri, body: &[u8]) -> Option<VendedMutationRequest> {
    if method != Method::POST {
        return None;
    }
    let segments = uri.path().strip_prefix('/')?.split('/').collect::<Vec<_>>();
    let tail = match segments.as_slice() {
        ["v1", "namespaces", tail @ ..] => tail,
        ["v1", prefix, "namespaces", tail @ ..] if !prefix.is_empty() => tail,
        _ => return None,
    };
    match tail {
        [] => Some(VendedMutationRequest::NamespaceCreate),
        [namespace, "tables"] if !namespace.is_empty() => serde_json::from_slice::<Value>(body)
            .ok()
            .filter(|value| value.get("stage-create").and_then(Value::as_bool) == Some(true))
            .map(|_| VendedMutationRequest::StageCreate),
        [namespace, "tables", table] if !namespace.is_empty() && !table.is_empty() => {
            Some(VendedMutationRequest::TableCommit)
        }
        _ => None,
    }
}

fn record_replacement(
    audit: &Mutex<VendedRestCatalogAudit>,
    request: VendedMutationRequest,
    replaced: bool,
) {
    let mut audit = audit
        .lock()
        .expect("vended REST catalog fixture audit lock poisoned");
    audit.replacement_class_requests += 1;
    if replaced {
        audit.replaced_responses += 1;
        if request == VendedMutationRequest::TableCommit {
            audit.table_commits += 1;
        }
    }
}

/// The replacement answer for one downstream success. Error answers use the
/// standard Iceberg REST `ErrorModel`, so a client parses them exactly as it
/// would parse a real server rejection.
fn replacement_response(replacement: VendedResponseReplacement) -> Response {
    const MESSAGE: &str = "fixture replaced the answer after the downstream catalog applied it";
    let (status, body, content_type) = match replacement.answer {
        VendedReplacementAnswer::NotFound => {
            let error_type = match replacement.request {
                VendedMutationRequest::TableCommit => "NoSuchTableException",
                VendedMutationRequest::StageCreate | VendedMutationRequest::NamespaceCreate => {
                    "NoSuchNamespaceException"
                }
            };
            (
                StatusCode::NOT_FOUND,
                error_model(StatusCode::NOT_FOUND, error_type, MESSAGE),
                "application/json",
            )
        }
        VendedReplacementAnswer::BadRequest => (
            StatusCode::BAD_REQUEST,
            error_model(StatusCode::BAD_REQUEST, "BadRequestException", MESSAGE),
            "application/json",
        ),
        VendedReplacementAnswer::HtmlOk => (
            StatusCode::OK,
            "<!DOCTYPE html><html><head><title>Gateway</title></head>\
             <body><p>Request accepted.</p></body></html>"
                .to_string(),
            "text/html; charset=utf-8",
        ),
    };
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status;
    response.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static(content_type),
    );
    response
}

fn error_model(status: StatusCode, error_type: &str, message: &str) -> String {
    json!({
        "error": {
            "message": message,
            "type": error_type,
            "code": status.as_u16(),
        }
    })
    .to_string()
}

async fn proxy_request(
    state: &AppState,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    bytes: Bytes,
) -> Response {
    let url = format!(
        "{}{}",
        state.downstream,
        uri.path_and_query().map_or("/", |value| value.as_str())
    );
    let mut outbound = state.client.request(method, url).body(bytes);
    for (name, value) in &headers {
        if name != axum::http::header::HOST && name != axum::http::header::CONTENT_LENGTH {
            outbound = outbound.header(name, value);
        }
    }
    let response = match outbound.send().await {
        Ok(response) => response,
        Err(error) => return temporary_failure(format!("forward catalog request: {error}")),
    };
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = match response.bytes().await {
        Ok(bytes) if bytes.len() <= MAX_BODY_BYTES => bytes,
        Ok(_) => return temporary_failure("downstream catalog response exceeds fixture limit"),
        Err(error) => {
            return temporary_failure(format!("read downstream catalog response: {error}"));
        }
    };
    response_with_headers(status, headers, bytes)
}

async fn inject_credentials(
    state: &AppState,
    action: VendedAction,
    response: Response,
    credentials: CredentialDelivery,
) -> Response {
    if credentials == CredentialDelivery::Policy {
        return response;
    }
    let (parts, body) = response.into_parts();
    let bytes = match axum::body::to_bytes(body, MAX_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(error) => return temporary_failure(format!("read downstream response body: {error}")),
    };
    let mut value = match serde_json::from_slice::<Value>(&bytes) {
        Ok(value) => value,
        Err(error) => return temporary_failure(format!("decode downstream catalog JSON: {error}")),
    };
    let delivery = if matches!(action, VendedAction::TableLoad) {
        credentials
    } else {
        CredentialDelivery::Endpoint
    };
    let (session, ttl) = match delivery {
        CredentialDelivery::Endpoint | CredentialDelivery::Load => {
            (&state.initial, state.initial_ttl)
        }
        CredentialDelivery::Reload => (&state.rotated, state.refresh_ttl),
        CredentialDelivery::Policy => unreachable!(),
    };
    let refresh_endpoint = state
        .refresh_endpoint_override
        .lock()
        .expect("vended REST refresh endpoint override lock poisoned")
        .clone()
        .unwrap_or_else(|| state.refresh_endpoint.clone());
    let credential = storage_credential(
        state,
        session,
        ttl,
        (delivery == CredentialDelivery::Endpoint).then_some(refresh_endpoint.as_str()),
    );
    let Some(object) = value.as_object_mut() else {
        return temporary_failure("downstream catalog response is not a JSON object");
    };
    object.insert(
        "storage-credentials".to_string(),
        Value::Array(vec![credential]),
    );
    let bytes = match serde_json::to_vec(&value) {
        Ok(bytes) => Bytes::from(bytes),
        Err(error) => return temporary_failure(format!("encode vended catalog response: {error}")),
    };
    record_issue(&state.audit, action, session.access_key_id());
    response_with_headers(parts.status, parts.headers, bytes)
}

async fn refresh_response(
    state: &AppState,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    policy_provided: bool,
) -> Response {
    let request_sequence = record_refresh_started(&state.audit);
    let valid_request = method == Method::GET && uri.query().is_none();
    let targeted = state
        .targeted_refresh
        .select(headers, valid_request, request_sequence);
    let behavior = match targeted {
        TargetedRefreshDecision::Rejected => {
            record_refresh_failure(&state.audit);
            return temporary_failure("refresh request did not match the targeted consumer");
        }
        TargetedRefreshDecision::Matched(hold, behavior) => {
            hold.hold_after_observation().await;
            if !state.targeted_refresh.complete_response(
                request_sequence,
                behavior == VendedRefreshBehavior::IssueRotatedCredential,
            ) {
                record_refresh_failure(&state.audit);
                return temporary_failure("targeted refresh witness became ambiguous");
            }
            behavior
        }
        TargetedRefreshDecision::Inactive => {
            if !valid_request {
                record_refresh_failure(&state.audit);
                return temporary_failure("invalid vended credential refresh request");
            }
            let hold = state.refresh_holds.next();
            let behavior = hold
                .as_ref()
                .map(|entry| entry.behavior)
                .unwrap_or(state.refresh_behavior);
            if let Some(hold) = hold {
                hold.hold.hold_after_observation().await;
            }
            behavior
        }
    };
    if behavior == VendedRefreshBehavior::FailUnavailable {
        record_refresh_failure(&state.audit);
        return temporary_failure("configured vended credential refresh failure");
    }
    if policy_provided {
        // The table policy mints a fresh session after the targeted hold.
        return json_response(json!({}));
    }
    let key_id = state.rotated.access_key_id.clone();
    let credential = storage_credential(state, &state.rotated, state.refresh_ttl, None);
    record_refresh_success(&state.audit, &key_id);
    json_response(json!({"storage-credentials": [credential]}))
}

fn record_issue(audit: &Mutex<VendedRestCatalogAudit>, action: VendedAction, key_id: &str) {
    let mut audit = audit
        .lock()
        .expect("vended REST catalog fixture audit lock poisoned");
    match action {
        VendedAction::TableLoad => audit.table_loads += 1,
        VendedAction::StagedCreate => audit.staged_creates += 1,
        VendedAction::TableCommit => audit.table_commits += 1,
    }
    if audit.issued_key_ids.len() < MAX_KEY_ID_COUNTERS || audit.issued_key_ids.contains_key(key_id)
    {
        *audit.issued_key_ids.entry(key_id.to_string()).or_default() += 1;
    }
}

fn record_refresh_failure(audit: &Mutex<VendedRestCatalogAudit>) {
    let mut audit = audit
        .lock()
        .expect("vended REST catalog fixture audit lock poisoned");
    audit.refresh_failures += 1;
}

fn record_refresh_started(audit: &Mutex<VendedRestCatalogAudit>) -> u64 {
    let mut audit = audit
        .lock()
        .expect("vended REST catalog fixture audit lock poisoned");
    audit.refreshes += 1;
    audit.refreshes
}

fn record_refresh_success(audit: &Mutex<VendedRestCatalogAudit>, key_id: &str) {
    let mut audit = audit
        .lock()
        .expect("vended REST catalog fixture audit lock poisoned");
    if audit.issued_key_ids.len() < MAX_KEY_ID_COUNTERS || audit.issued_key_ids.contains_key(key_id)
    {
        *audit.issued_key_ids.entry(key_id.to_string()).or_default() += 1;
    }
}

fn storage_credential(
    state: &AppState,
    credential: &VendedS3Credential,
    ttl: Duration,
    refresh_endpoint: Option<&str>,
) -> Value {
    let expiration = credential.not_after_unix_ms.unwrap_or_else(|| {
        unix_ms().saturating_add(ttl.as_millis().try_into().unwrap_or(u64::MAX))
    });
    let mut config = serde_json::Map::from_iter([
        (
            "s3.access-key-id".to_string(),
            Value::String(credential.access_key_id.clone()),
        ),
        (
            "s3.secret-access-key".to_string(),
            Value::String(credential.access_key_secret.expose_secret().to_string()),
        ),
        (
            "s3.session-token".to_string(),
            Value::String(credential.session_token.expose_secret().to_string()),
        ),
        (
            "s3.session-token-expires-at-ms".to_string(),
            Value::String(expiration.to_string()),
        ),
    ]);
    if let Some(refresh_endpoint) = refresh_endpoint {
        config.insert(
            "client.refresh-credentials-enabled".to_string(),
            Value::String("true".to_string()),
        );
        config.insert(
            "client.refresh-credentials-endpoint".to_string(),
            Value::String(refresh_endpoint.to_string()),
        );
    }
    json!({"prefix": state.scope_prefix, "config": config})
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

fn response_with_headers(status: StatusCode, headers: HeaderMap, bytes: Bytes) -> Response {
    let mut response = Response::new(Body::from(bytes));
    *response.status_mut() = status;
    for (name, value) in &headers {
        if name != axum::http::header::CONTENT_LENGTH
            && name != axum::http::header::TRANSFER_ENCODING
        {
            response.headers_mut().insert(name, value.clone());
        }
    }
    response
}

fn json_response(value: Value) -> Response {
    let mut response = Response::new(Body::from(value.to_string()));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/json"),
    );
    response
}

fn temporary_failure(message: impl Into<String>) -> Response {
    let mut response = Response::new(Body::from(
        json!({"error": {"kind": "fixture", "message": message.into()}}).to_string(),
    ));
    *response.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
    response
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use axum::http::HeaderValue;

    use super::*;

    async fn downstream() -> (String, tokio::sync::oneshot::Sender<()>, Arc<AtomicU64>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind downstream");
        let address = listener.local_addr().expect("downstream address");
        let requests = Arc::new(AtomicU64::new(0));
        let state = Arc::clone(&requests);
        let (shutdown, shutdown_rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let app = Router::new().fallback(any(move |request: Request| {
                let state = Arc::clone(&state);
                async move {
                    state.fetch_add(1, Ordering::Relaxed);
                    let vended = request
                        .headers()
                        .get(ACCESS_DELEGATION_HEADER)
                        .and_then(|value| value.to_str().ok());
                    assert_eq!(vended, Some(VENDED_CREDENTIALS));
                    json_response(json!({"metadata": {"table-uuid": "test"}}))
                }
            }));
            axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.await;
                })
                .await
                .expect("serve downstream");
        });
        (format!("http://{address}"), shutdown, requests)
    }

    fn credential(id: &str) -> VendedS3Credential {
        VendedS3Credential::new(
            id,
            SecretValue::new("fixture-secret"),
            SecretValue::new("fixture-token"),
        )
        .expect("credential")
    }

    fn refresh_fixture(downstream: String) -> VendedRestCatalogFixture {
        VendedRestCatalogFixture::start(VendedRestCatalogConfig {
            downstream,
            scope_prefix: "s3://fixture/warehouse/".to_string(),
            initial: credential("initial-key"),
            rotated: credential("rotated-key"),
            initial_ttl: Duration::from_secs(30),
            refresh_ttl: Duration::from_secs(30),
            refresh_behavior: Default::default(),
            table_commit_response_behavior: Default::default(),
            hold_first_table_commit_response: false,
        })
        .expect("fixture")
    }

    fn refresh_target(fixture: &VendedRestCatalogFixture) -> VendedRefreshTarget {
        VendedRefreshTarget::new(
            2,
            "catalog-vended-execution",
            "generation-7",
            "s3://fixture/warehouse/",
            format!("{}{REFRESH_PATH}", fixture.uri()),
            SecretValue::new("target-be-secret-token"),
        )
        .expect("target")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn targeted_refresh_holds_only_the_identified_consumer() {
        let (downstream, shutdown, _) = downstream().await;
        let fixture = Arc::new(refresh_fixture(downstream));
        fixture
            .arm_targeted_refresh_hold(
                refresh_target(&fixture),
                VendedRefreshBehavior::IssueRotatedCredential,
            )
            .expect("arm target");
        let uri = format!("{}{REFRESH_PATH}", fixture.uri());
        let request = tokio::spawn(async move {
            reqwest::Client::builder()
                .no_proxy()
                .build()
                .unwrap()
                .get(uri)
                .bearer_auth("target-be-secret-token")
                .send()
                .await
                .expect("refresh response")
        });
        let entered = fixture
            .wait_for_targeted_refresh(Duration::from_secs(5))
            .expect("identified request entered");
        assert_eq!(entered.be_index, 2);
        assert_eq!(entered.catalog_generation, "generation-7");
        assert_eq!(entered.request_sequence, Some(1));
        assert!(!entered.released);
        fixture.release_targeted_refresh().expect("release target");
        assert_eq!(
            request.await.expect("request task").status(),
            reqwest::StatusCode::OK
        );
        let audit = fixture.targeted_refresh_audit().expect("target audit");
        assert!(audit.released);
        assert!(audit.response_issued);
        assert_eq!(audit.mismatched_requests, 0);
        assert_eq!(audit.ambiguous_requests, 0);
        assert!(!format!("{audit:?}{fixture:?}").contains("target-be-secret-token"));
        let finished = fixture
            .finish_targeted_refresh_hold()
            .expect("finish clean target hold");
        assert_eq!(finished.request_sequence, Some(1));
        assert!(fixture.targeted_refresh_audit().is_none());
        let subsequent = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .get(format!("{}{REFRESH_PATH}", fixture.uri()))
            .bearer_auth("another-consumer")
            .send()
            .await
            .expect("unrelated subsequent refresh");
        assert_eq!(subsequent.status(), reqwest::StatusCode::OK);
        let _ = shutdown.send(());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn targeted_retry_hold_keeps_same_consumer_attempts_pending() {
        let (downstream, shutdown, _) = downstream().await;
        let fixture = Arc::new(refresh_fixture(downstream));
        fixture
            .arm_targeted_refresh_retry_hold(refresh_target(&fixture))
            .expect("arm retry group");
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let uri = format!("{}{REFRESH_PATH}", fixture.uri());
        let first = tokio::spawn({
            let client = client.clone();
            let uri = uri.clone();
            async move {
                client
                    .get(uri)
                    .bearer_auth("target-be-secret-token")
                    .send()
                    .await
                    .expect("first response")
            }
        });
        fixture
            .wait_for_targeted_refresh(Duration::from_secs(5))
            .expect("first attempt entered");
        let second = tokio::spawn(async move {
            client
                .get(uri)
                .bearer_auth("target-be-secret-token")
                .send()
                .await
                .expect("retry response")
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while fixture
                .targeted_refresh_audit()
                .expect("target audit")
                .matching_requests
                < 2
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("same-consumer retry entered");
        assert!(!first.is_finished());
        assert!(!second.is_finished());
        fixture
            .release_targeted_refresh()
            .expect("release retry group");
        assert_eq!(
            first.await.unwrap().status(),
            reqwest::StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            second.await.unwrap().status(),
            reqwest::StatusCode::SERVICE_UNAVAILABLE
        );
        let audit = fixture.targeted_refresh_audit().expect("target audit");
        assert_eq!(audit.matching_requests, 2);
        assert_eq!(audit.mismatched_requests, 0);
        assert_eq!(audit.ambiguous_requests, 0);
        assert!(!audit.response_issued);
        let _ = shutdown.send(());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn targeted_refresh_rejects_a_mismatched_consumer_without_consuming_the_hold() {
        let (downstream, shutdown, _) = downstream().await;
        let fixture = refresh_fixture(downstream);
        fixture
            .arm_targeted_refresh_hold(
                refresh_target(&fixture),
                VendedRefreshBehavior::IssueRotatedCredential,
            )
            .expect("arm target");
        let response = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .get(format!("{}{REFRESH_PATH}", fixture.uri()))
            .bearer_auth("other-be-token")
            .send()
            .await
            .expect("mismatched response");
        assert_eq!(response.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
        let error = fixture
            .wait_for_targeted_refresh(Duration::from_secs(1))
            .expect_err("mismatched request invalidates witness");
        assert!(!format!("{error:#}").contains("other-be-token"));
        let later_target = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .get(format!("{}{REFRESH_PATH}", fixture.uri()))
            .bearer_auth("target-be-secret-token")
            .send()
            .await
            .expect("later target response");
        assert_eq!(
            later_target.status(),
            reqwest::StatusCode::SERVICE_UNAVAILABLE,
            "a later match must not repair a poisoned witness"
        );
        let audit = fixture.targeted_refresh_audit().expect("target audit");
        assert_eq!(audit.request_sequence, None);
        assert_eq!(audit.mismatched_requests, 1);
        assert_eq!(audit.ambiguous_requests, 1);
        assert!(!audit.response_issued);
        assert!(fixture.release_targeted_refresh().is_err());
        let _ = shutdown.send(());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn targeted_refresh_rejects_ambiguous_concurrent_requests() {
        let (downstream, shutdown, _) = downstream().await;
        let fixture = Arc::new(refresh_fixture(downstream));
        fixture
            .arm_targeted_refresh_hold(
                refresh_target(&fixture),
                VendedRefreshBehavior::IssueRotatedCredential,
            )
            .expect("arm target");
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let uri = format!("{}{REFRESH_PATH}", fixture.uri());
        let first = tokio::spawn({
            let client = client.clone();
            let uri = uri.clone();
            async move {
                client
                    .get(uri)
                    .bearer_auth("target-be-secret-token")
                    .send()
                    .await
                    .expect("first response")
            }
        });
        fixture
            .wait_for_targeted_refresh(Duration::from_secs(5))
            .expect("first request entered");
        let second = client
            .get(uri)
            .bearer_auth("target-be-secret-token")
            .send()
            .await
            .expect("second response");
        assert_eq!(second.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            first.await.expect("first task").status(),
            reqwest::StatusCode::SERVICE_UNAVAILABLE
        );
        let audit = fixture.targeted_refresh_audit().expect("target audit");
        assert_eq!(audit.request_sequence, Some(1));
        assert_eq!(audit.ambiguous_requests, 1);
        assert!(!audit.response_issued);
        assert!(fixture.release_targeted_refresh().is_err());
        let _ = shutdown.send(());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn targeted_refresh_rejects_an_extra_request_after_release() {
        let (downstream, shutdown, _) = downstream().await;
        let fixture = Arc::new(refresh_fixture(downstream));
        fixture
            .arm_targeted_refresh_hold(
                refresh_target(&fixture),
                VendedRefreshBehavior::IssueRotatedCredential,
            )
            .expect("arm target");
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let uri = format!("{}{REFRESH_PATH}", fixture.uri());
        let first = tokio::spawn({
            let client = client.clone();
            let uri = uri.clone();
            async move {
                client
                    .get(uri)
                    .bearer_auth("target-be-secret-token")
                    .send()
                    .await
                    .expect("first response")
            }
        });
        fixture
            .wait_for_targeted_refresh(Duration::from_secs(5))
            .expect("first request entered");
        fixture.release_targeted_refresh().expect("release target");
        assert_eq!(first.await.unwrap().status(), reqwest::StatusCode::OK);
        let extra = client
            .get(uri)
            .bearer_auth("target-be-secret-token")
            .send()
            .await
            .expect("extra response");
        assert_eq!(extra.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
        let audit = fixture.targeted_refresh_audit().expect("target audit");
        assert_eq!(audit.request_sequence, Some(1));
        assert_eq!(audit.ambiguous_requests, 1);
        assert!(audit.response_issued);
        let _ = shutdown.send(());
    }

    #[tokio::test]
    async fn targeted_refresh_requires_the_fixture_endpoint_and_scope() {
        let (downstream, shutdown, _) = downstream().await;
        let fixture = refresh_fixture(downstream);
        let mut target = refresh_target(&fixture);
        target.endpoint = "http://127.0.0.1:1/_fixture/vended-credentials/refresh".to_string();
        assert!(
            fixture
                .arm_targeted_refresh_hold(target, VendedRefreshBehavior::IssueRotatedCredential)
                .is_err()
        );
        let mut target = refresh_target(&fixture);
        target.scope_prefix = "s3://different/warehouse/".to_string();
        assert!(
            fixture
                .arm_targeted_refresh_hold(target, VendedRefreshBehavior::IssueRotatedCredential)
                .is_err()
        );
        assert!(fixture.targeted_refresh_audit().is_none());
        let _ = shutdown.send(());
    }

    // The observer must attribute an issued bearer to the private role
    // selected by the authority, not compare it with the deployment token.
    #[tokio::test]
    async fn controlled_load_keeps_role_counts_and_omits_only_the_selected_endpoint() {
        struct Policy(AtomicBool);
        impl RestCatalogPolicy for Policy {
            fn decide(
                &self,
                _method: &Method,
                uri: &Uri,
                headers: &HeaderMap,
                _body: &[u8],
            ) -> CatalogDecision {
                if headers
                    .get(axum::http::header::AUTHORIZATION)
                    .is_none_or(|v| v != "Bearer issued")
                {
                    return CatalogDecision::Respond(StatusCode::FORBIDDEN, json!({}));
                }
                CatalogDecision::Forward(CatalogForward {
                    caller: 1,
                    credentials: if !uri.path().ends_with("/orders") {
                        CredentialDelivery::Endpoint
                    } else if self.0.swap(true, Ordering::Relaxed) {
                        CredentialDelivery::Reload
                    } else {
                        CredentialDelivery::Load
                    },
                    reply: Box::new(|status, value| {
                        ensure!(status == StatusCode::OK, "unexpected downstream response");
                        value["config"] = json!({"token": "object"});
                        Ok(())
                    }),
                })
            }
        }
        let (downstream, shutdown, requests) = downstream().await;
        let fixture = VendedRestCatalogFixture::start_with_policy(
            VendedRestCatalogConfig {
                downstream,
                scope_prefix: "s3://fixture/warehouse/".to_owned(),
                initial: credential("initial-key"),
                rotated: credential("rotated-key"),
                initial_ttl: Duration::from_secs(30),
                refresh_ttl: Duration::from_secs(30),
                refresh_behavior: Default::default(),
                table_commit_response_behavior: Default::default(),
                hold_first_table_commit_response: false,
            },
            Arc::new(Policy(AtomicBool::new(false))),
        )
        .unwrap();
        fixture
            .observe_callers(vec![SecretValue::new("fe"), SecretValue::new("be")])
            .unwrap();
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let url = format!("{}/v1/namespaces/db/tables", fixture.uri());
        let denied = client.get(format!("{url}/orders")).send().await.unwrap();
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        assert_eq!(requests.load(Ordering::Relaxed), 0);
        for (table, expected_key) in [
            ("orders", "initial-key"),
            ("inventory", "initial-key"),
            ("orders", "rotated-key"),
        ] {
            let data: Value = client
                .get(format!("{url}/{table}"))
                .bearer_auth("issued")
                .header(ACCESS_DELEGATION_HEADER, VENDED_CREDENTIALS)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(data["metadata"]["table-uuid"], "test");
            assert!(data["config"]["token"] == "object");
            let file = &data["storage-credentials"][0]["config"];
            assert_eq!(file["s3.access-key-id"], expected_key);
            assert_eq!(
                file.get("client.refresh-credentials-endpoint").is_some(),
                table == "inventory"
            );
            assert_eq!(
                file.get("client.refresh-credentials-enabled").is_some(),
                table == "inventory"
            );
        }
        assert_eq!(requests.load(Ordering::Relaxed), 3);
        assert_eq!(fixture.audit().table_loads, 3);
        {
            let observer = fixture.callers.lock().unwrap();
            let observed = observer.as_ref().unwrap();
            assert_eq!(observed.unknown, 0);
            assert_eq!(observed.outcomes[0], VendedCallerRequests::default());
            assert_eq!(observed.outcomes[1].table_load, 3);
            assert!(!format!("{:?}", observed.outcomes).contains("issued"));
        }
        let address = fixture.uri().strip_prefix("http://").unwrap().to_owned();
        drop(fixture);
        assert!(tokio::net::TcpStream::connect(address).await.is_err());
        let _ = shutdown.send(());
    }

    #[tokio::test]
    async fn vended_table_load_is_forwarded_and_receives_a_redacted_audit_only() {
        let (downstream, shutdown, requests) = downstream().await;
        let fixture = VendedRestCatalogFixture::start(VendedRestCatalogConfig {
            downstream,
            scope_prefix: "s3://fixture/warehouse/".to_string(),
            initial: credential("initial-key"),
            rotated: credential("rotated-key"),
            initial_ttl: Duration::from_secs(30),
            refresh_ttl: Duration::from_secs(30),
            refresh_behavior: Default::default(),
            table_commit_response_behavior: Default::default(),
            hold_first_table_commit_response: false,
        })
        .expect("fixture");
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let response: Value = client
            .get(format!("{}/v1/namespaces/db/tables/t", fixture.uri()))
            .header(
                ACCESS_DELEGATION_HEADER,
                HeaderValue::from_static(VENDED_CREDENTIALS),
            )
            .send()
            .await
            .expect("table response")
            .error_for_status()
            .expect("table status")
            .json()
            .await
            .expect("table JSON");
        assert_eq!(requests.load(Ordering::Relaxed), 1);
        assert_eq!(
            response.pointer("/storage-credentials/0/config/s3.access-key-id"),
            Some(&Value::String("initial-key".to_string()))
        );
        assert_eq!(
            response.pointer("/storage-credentials/0/config/client.refresh-credentials-enabled"),
            Some(&Value::String("true".to_string()))
        );
        let audit = fixture.audit();
        assert_eq!(audit.table_loads, 1);
        assert_eq!(audit.staged_creates, 0);
        assert_eq!(audit.refreshes, 0);
        assert_eq!(
            audit.issued_key_ids,
            BTreeMap::from([("initial-key".to_string(), 1)])
        );
        assert!(!format!("{fixture:?}").contains("fixture-secret"));
        let _ = shutdown.send(());
    }

    #[tokio::test]
    async fn unreachable_refresh_endpoint_is_announced_before_a_consumer_connects() {
        let (downstream, shutdown, _) = downstream().await;
        let fixture = refresh_fixture(downstream);
        let unreachable = "http://127.0.0.1:1/_fixture/vended-credentials/refresh";
        fixture
            .advertise_external_refresh_endpoint(unreachable.to_string())
            .expect("configure target endpoint");
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        for bearer in ["be-0-principal", "be-1-principal"] {
            let response: Value = client
                .get(format!("{}/v1/namespaces/db/tables/t", fixture.uri()))
                .header(ACCESS_DELEGATION_HEADER, VENDED_CREDENTIALS)
                .bearer_auth(bearer)
                .send()
                .await
                .expect("table response")
                .error_for_status()
                .expect("table status")
                .json()
                .await
                .expect("table JSON");
            assert_eq!(
                response
                    .pointer("/storage-credentials/0/config/client.refresh-credentials-endpoint"),
                Some(&Value::String(unreachable.to_string()))
            );
        }
        let _ = shutdown.send(());
    }

    #[tokio::test]
    async fn staged_create_and_refresh_return_the_rotated_key_without_forwarding_refresh() {
        let (downstream, shutdown, requests) = downstream().await;
        let fixture = VendedRestCatalogFixture::start(VendedRestCatalogConfig {
            downstream,
            scope_prefix: "s3://fixture/warehouse/".to_string(),
            initial: credential("initial-key"),
            rotated: credential("rotated-key"),
            initial_ttl: Duration::from_secs(30),
            refresh_ttl: Duration::from_secs(30),
            refresh_behavior: Default::default(),
            table_commit_response_behavior: Default::default(),
            hold_first_table_commit_response: false,
        })
        .expect("fixture");
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let staged: Value = client
            .post(format!("{}/v1/namespaces/db/tables", fixture.uri()))
            .header(ACCESS_DELEGATION_HEADER, VENDED_CREDENTIALS)
            .json(&json!({"stage-create": true}))
            .send()
            .await
            .expect("stage response")
            .error_for_status()
            .expect("stage status")
            .json()
            .await
            .expect("stage JSON");
        assert_eq!(
            staged.pointer("/storage-credentials/0/config/s3.access-key-id"),
            Some(&Value::String("initial-key".to_string()))
        );
        let refresh: Value = client
            .get(format!("{}{}", fixture.uri(), REFRESH_PATH))
            .send()
            .await
            .expect("refresh response")
            .error_for_status()
            .expect("refresh status")
            .json()
            .await
            .expect("refresh JSON");
        assert_eq!(
            requests.load(Ordering::Relaxed),
            1,
            "refresh must not reach downstream"
        );
        assert_eq!(
            refresh.pointer("/storage-credentials/0/config/s3.access-key-id"),
            Some(&Value::String("rotated-key".to_string()))
        );
        let audit = fixture.audit();
        assert_eq!(audit.staged_creates, 1);
        assert_eq!(audit.refreshes, 1);
        assert_eq!(
            audit.issued_key_ids,
            BTreeMap::from([
                ("initial-key".to_string(), 1),
                ("rotated-key".to_string(), 1)
            ])
        );
        let _ = shutdown.send(());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn response_holds_record_each_request_before_releasing_its_reply() {
        let (downstream, shutdown, _requests) = downstream().await;
        let fixture = Arc::new(
            VendedRestCatalogFixture::start(VendedRestCatalogConfig {
                downstream,
                scope_prefix: "s3://fixture/warehouse/".to_string(),
                initial: credential("initial-key"),
                rotated: credential("rotated-key"),
                initial_ttl: Duration::from_secs(30),
                refresh_ttl: Duration::from_secs(30),
                refresh_behavior: Default::default(),
                table_commit_response_behavior: Default::default(),
                hold_first_table_commit_response: false,
            })
            .expect("fixture"),
        );
        let client = reqwest::Client::builder().no_proxy().build().unwrap();

        fixture.arm_table_load_holds(1).expect("arm table hold");
        let table_uri = format!("{}/v1/namespaces/db/tables/t", fixture.uri());
        let table_request = tokio::spawn(async move {
            client
                .get(table_uri)
                .header(ACCESS_DELEGATION_HEADER, VENDED_CREDENTIALS)
                .send()
                .await
                .expect("table response")
                .error_for_status()
                .expect("table status")
        });
        fixture
            .wait_for_held_table_load(0, Duration::from_secs(5))
            .expect("observe table hold");
        assert_eq!(fixture.audit().table_loads, 1);
        fixture
            .release_held_table_load(0)
            .expect("release table hold");
        table_request.await.expect("table task");

        fixture
            .arm_refresh_holds(&[VendedRefreshBehavior::FailUnavailable])
            .expect("arm refresh hold");
        let refresh_uri = format!("{}{}", fixture.uri(), REFRESH_PATH);
        let refresh_request = tokio::spawn(async move {
            reqwest::Client::builder()
                .no_proxy()
                .build()
                .unwrap()
                .get(refresh_uri)
                .send()
                .await
                .expect("refresh response")
        });
        fixture
            .wait_for_held_refresh(0, Duration::from_secs(5))
            .expect("observe refresh hold");
        assert_eq!(fixture.audit().refreshes, 1);
        fixture
            .release_held_refresh(0)
            .expect("release refresh hold");
        assert_eq!(
            refresh_request.await.expect("refresh task").status(),
            reqwest::StatusCode::SERVICE_UNAVAILABLE
        );
        let audit = fixture.audit();
        assert_eq!(audit.refreshes, 1);
        assert_eq!(audit.refresh_failures, 1);
        let _ = shutdown.send(());
    }

    #[tokio::test]
    async fn table_commit_response_loss_preserves_one_downstream_side_effect() {
        let (downstream, shutdown, requests) = downstream().await;
        let fixture = VendedRestCatalogFixture::start(VendedRestCatalogConfig {
            downstream,
            scope_prefix: "s3://fixture/warehouse/".to_string(),
            initial: credential("initial-key"),
            rotated: credential("rotated-key"),
            initial_ttl: Duration::from_secs(30),
            refresh_ttl: Duration::from_secs(30),
            refresh_behavior: Default::default(),
            table_commit_response_behavior:
                VendedTableCommitResponseBehavior::FailUnavailableAfterSideEffect,
            hold_first_table_commit_response: false,
        })
        .expect("fixture");
        let response = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(format!("{}/v1/namespaces/db/tables/t", fixture.uri()))
            .header(ACCESS_DELEGATION_HEADER, VENDED_CREDENTIALS)
            .send()
            .await
            .expect("commit response");
        assert_eq!(response.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(requests.load(Ordering::Relaxed), 1);
        let audit = fixture.audit();
        assert_eq!(audit.table_commits, 1);
        assert_eq!(audit.table_loads, 0);
        assert_eq!(audit.refreshes, 0);
        assert_eq!(audit.refresh_failures, 0);
        let _ = shutdown.send(());
    }

    /// A downstream catalog that answers every request with one fixed status
    /// and records the method and path it received.
    async fn scripted_downstream(
        status: StatusCode,
    ) -> (
        String,
        tokio::sync::oneshot::Sender<()>,
        Arc<Mutex<Vec<(Method, String)>>>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind scripted downstream");
        let address = listener.local_addr().expect("scripted downstream address");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&requests);
        let (shutdown, shutdown_rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let app = Router::new().fallback(any(move |request: Request| {
                let observed = Arc::clone(&observed);
                async move {
                    observed
                        .lock()
                        .unwrap()
                        .push((request.method().clone(), request.uri().path().to_string()));
                    let mut response = json_response(json!({
                        "metadata-location": "s3://fixture/warehouse/db/t/metadata/v2.json",
                        "metadata": {"table-uuid": "downstream"},
                        "namespace": ["db"],
                    }));
                    *response.status_mut() = status;
                    response
                }
            }));
            axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.await;
                })
                .await
                .expect("serve scripted downstream");
        });
        (format!("http://{address}"), shutdown, requests)
    }

    fn replacement_fixture(
        downstream: String,
        request: VendedMutationRequest,
        answer: VendedReplacementAnswer,
    ) -> VendedRestCatalogFixture {
        VendedRestCatalogFixture::start(VendedRestCatalogConfig {
            downstream,
            scope_prefix: "s3://fixture/warehouse/".to_string(),
            initial: credential("initial-key"),
            rotated: credential("rotated-key"),
            initial_ttl: Duration::from_secs(30),
            refresh_ttl: Duration::from_secs(30),
            refresh_behavior: Default::default(),
            table_commit_response_behavior:
                VendedTableCommitResponseBehavior::ReplaceAfterSideEffect(
                    VendedResponseReplacement { request, answer },
                ),
            hold_first_table_commit_response: false,
        })
        .expect("replacement fixture")
    }

    fn uri(path: &str) -> Uri {
        path.parse().expect("test URI")
    }

    #[test]
    fn mutation_requests_are_classified_by_standard_rest_path_shape() {
        let stage = br#"{"name":"t","stage-create":true}"#;
        let create = br#"{"name":"t"}"#;
        for (method, path, body, expected) in [
            (
                Method::POST,
                "/v1/namespaces/db/tables/t",
                &b"{}"[..],
                Some(VendedMutationRequest::TableCommit),
            ),
            (
                Method::POST,
                "/v1/warehouse-prefix/namespaces/db/tables/t",
                &b"{}"[..],
                Some(VendedMutationRequest::TableCommit),
            ),
            (
                Method::POST,
                "/v1/namespaces/db/tables",
                &stage[..],
                Some(VendedMutationRequest::StageCreate),
            ),
            (
                Method::POST,
                "/v1/warehouse-prefix/namespaces/db/tables",
                &stage[..],
                Some(VendedMutationRequest::StageCreate),
            ),
            (Method::POST, "/v1/namespaces/db/tables", &create[..], None),
            (
                Method::POST,
                "/v1/namespaces",
                &b"{}"[..],
                Some(VendedMutationRequest::NamespaceCreate),
            ),
            (
                Method::POST,
                "/v1/warehouse-prefix/namespaces",
                &b"{}"[..],
                Some(VendedMutationRequest::NamespaceCreate),
            ),
            (Method::POST, "/v1/tables/rename", &b"{}"[..], None),
            (
                Method::POST,
                "/v1/namespaces/db/tables/t/metrics",
                &b"{}"[..],
                None,
            ),
            (
                Method::POST,
                "/v1/namespaces/db/properties",
                &b"{}"[..],
                None,
            ),
            (Method::POST, "/v1/namespaces/db/views/v", &b"{}"[..], None),
            (Method::POST, "/v1/transactions/commit", &b"{}"[..], None),
            (Method::GET, "/v1/namespaces/db/tables/t", &b""[..], None),
            (Method::GET, "/v1/namespaces", &b""[..], None),
            (Method::DELETE, "/v1/namespaces/db/tables/t", &b""[..], None),
            (Method::POST, "/v2/namespaces/db/tables/t", &b"{}"[..], None),
        ] {
            assert_eq!(
                mutation_request(&method, &uri(path), body),
                expected,
                "{method} {path}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn successful_mutation_is_applied_once_before_its_answer_is_replaced() {
        let stage = json!({"name": "t", "stage-create": true});
        for (request, method_path, body) in [
            (
                VendedMutationRequest::TableCommit,
                "/v1/namespaces/db/tables/t",
                json!({"requirements": [], "updates": []}),
            ),
            (
                VendedMutationRequest::StageCreate,
                "/v1/namespaces/db/tables",
                stage.clone(),
            ),
            (
                VendedMutationRequest::NamespaceCreate,
                "/v1/namespaces",
                json!({"namespace": ["db"], "properties": {}}),
            ),
        ] {
            for answer in [
                VendedReplacementAnswer::NotFound,
                VendedReplacementAnswer::BadRequest,
                VendedReplacementAnswer::HtmlOk,
            ] {
                let (downstream, shutdown, requests) = scripted_downstream(StatusCode::OK).await;
                let fixture = replacement_fixture(downstream, request, answer);
                let response = reqwest::Client::builder()
                    .no_proxy()
                    .build()
                    .unwrap()
                    .post(format!("{}{method_path}", fixture.uri()))
                    .header(ACCESS_DELEGATION_HEADER, VENDED_CREDENTIALS)
                    .json(&body)
                    .send()
                    .await
                    .expect("replaced response");
                let status = response.status();
                let content_type = response
                    .headers()
                    .get(reqwest::header::CONTENT_TYPE)
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or_default()
                    .to_string();
                let text = response.text().await.expect("replaced body");
                match answer {
                    VendedReplacementAnswer::NotFound | VendedReplacementAnswer::BadRequest => {
                        let expected = if answer == VendedReplacementAnswer::NotFound {
                            reqwest::StatusCode::NOT_FOUND
                        } else {
                            reqwest::StatusCode::BAD_REQUEST
                        };
                        assert_eq!(status, expected, "{request:?} {answer:?}");
                        assert_eq!(content_type, "application/json");
                        let model: Value = serde_json::from_str(&text).expect("ErrorModel JSON");
                        assert_eq!(
                            model.pointer("/error/code"),
                            Some(&json!(expected.as_u16())),
                            "{model}"
                        );
                        let error_type = model
                            .pointer("/error/type")
                            .and_then(Value::as_str)
                            .expect("ErrorModel type");
                        let expected_type = match (answer, request) {
                            (VendedReplacementAnswer::BadRequest, _) => "BadRequestException",
                            (_, VendedMutationRequest::TableCommit) => "NoSuchTableException",
                            _ => "NoSuchNamespaceException",
                        };
                        assert_eq!(error_type, expected_type);
                        assert!(
                            model
                                .pointer("/error/message")
                                .and_then(Value::as_str)
                                .is_some_and(|message| !message.is_empty())
                        );
                        assert!(model.get("metadata-location").is_none());
                    }
                    VendedReplacementAnswer::HtmlOk => {
                        assert_eq!(status, reqwest::StatusCode::OK);
                        assert!(content_type.starts_with("text/html"), "{content_type}");
                        assert!(text.starts_with("<!DOCTYPE html>"), "{text}");
                        assert!(serde_json::from_str::<Value>(&text).is_err());
                    }
                }
                assert_eq!(
                    requests.lock().unwrap().as_slice(),
                    &[(Method::POST, method_path.to_string())],
                    "the replaced mutation must reach downstream exactly once"
                );
                let audit = fixture.audit();
                assert_eq!(audit.replacement_class_requests, 1);
                assert_eq!(audit.replaced_responses, 1);
                assert_eq!(
                    audit.table_commits,
                    u64::from(request == VendedMutationRequest::TableCommit)
                );
                assert_eq!(audit.staged_creates, 0, "a replaced stage issues no lease");
                assert!(audit.issued_key_ids.is_empty());
                drop(fixture);
                let _ = shutdown.send(());
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn downstream_failure_of_the_replacement_class_is_forwarded_unchanged() {
        let (downstream, shutdown, requests) = scripted_downstream(StatusCode::CONFLICT).await;
        let fixture = replacement_fixture(
            downstream,
            VendedMutationRequest::TableCommit,
            VendedReplacementAnswer::NotFound,
        );
        let response = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(format!("{}/v1/namespaces/db/tables/t", fixture.uri()))
            .json(&json!({"requirements": [], "updates": []}))
            .send()
            .await
            .expect("conflict response");
        assert_eq!(response.status(), reqwest::StatusCode::CONFLICT);
        let body: Value = response.json().await.expect("downstream body");
        assert_eq!(
            body.pointer("/metadata/table-uuid"),
            Some(&json!("downstream"))
        );
        assert_eq!(requests.lock().unwrap().len(), 1);
        let audit = fixture.audit();
        assert_eq!(audit.replacement_class_requests, 1);
        assert_eq!(audit.replaced_responses, 0);
        assert_eq!(audit.table_commits, 0);
        drop(fixture);
        let _ = shutdown.send(());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replacement_leaves_other_request_classes_untouched() {
        let (downstream, shutdown, requests) = scripted_downstream(StatusCode::OK).await;
        let fixture = replacement_fixture(
            downstream,
            VendedMutationRequest::NamespaceCreate,
            VendedReplacementAnswer::BadRequest,
        );
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let commit: Value = client
            .post(format!("{}/v1/namespaces/db/tables/t", fixture.uri()))
            .json(&json!({"requirements": [], "updates": []}))
            .send()
            .await
            .expect("commit response")
            .error_for_status()
            .expect("forwarded commit status")
            .json()
            .await
            .expect("forwarded commit body");
        assert_eq!(
            commit.get("metadata-location"),
            Some(&json!("s3://fixture/warehouse/db/t/metadata/v2.json"))
        );
        let load: Value = client
            .get(format!("{}/v1/namespaces/db/tables/t", fixture.uri()))
            .header(ACCESS_DELEGATION_HEADER, VENDED_CREDENTIALS)
            .send()
            .await
            .expect("load response")
            .error_for_status()
            .expect("forwarded load status")
            .json()
            .await
            .expect("vended load body");
        assert_eq!(
            load.pointer("/storage-credentials/0/config/s3.access-key-id"),
            Some(&json!("initial-key"))
        );
        let staged: Value = client
            .post(format!("{}/v1/namespaces/db/tables", fixture.uri()))
            .header(ACCESS_DELEGATION_HEADER, VENDED_CREDENTIALS)
            .json(&json!({"name": "t", "stage-create": true}))
            .send()
            .await
            .expect("stage response")
            .error_for_status()
            .expect("forwarded stage status")
            .json()
            .await
            .expect("vended stage body");
        assert_eq!(
            staged.pointer("/storage-credentials/0/config/s3.access-key-id"),
            Some(&json!("initial-key"))
        );
        assert_eq!(requests.lock().unwrap().len(), 3);
        let audit = fixture.audit();
        assert_eq!(audit.replacement_class_requests, 0);
        assert_eq!(audit.replaced_responses, 0);
        assert_eq!(audit.table_commits, 0);
        assert_eq!(audit.table_loads, 1);
        assert_eq!(audit.staged_creates, 1);
        drop(fixture);
        let _ = shutdown.send(());
    }

    #[test]
    fn a_table_commit_cannot_be_both_held_and_replaced() {
        let config = VendedRestCatalogConfig {
            downstream: "http://127.0.0.1:1".to_string(),
            scope_prefix: "s3://fixture/warehouse/".to_string(),
            initial: credential("initial-key"),
            rotated: credential("rotated-key"),
            initial_ttl: Duration::from_secs(30),
            refresh_ttl: Duration::from_secs(30),
            refresh_behavior: Default::default(),
            table_commit_response_behavior:
                VendedTableCommitResponseBehavior::ReplaceAfterSideEffect(
                    VendedResponseReplacement {
                        request: VendedMutationRequest::TableCommit,
                        answer: VendedReplacementAnswer::NotFound,
                    },
                ),
            hold_first_table_commit_response: true,
        };
        let error = config
            .validate()
            .expect_err("hold and replace are exclusive");
        assert!(
            error.to_string().contains("both hold and replace"),
            "{error:#}"
        );
        let namespace = VendedRestCatalogConfig {
            table_commit_response_behavior:
                VendedTableCommitResponseBehavior::ReplaceAfterSideEffect(
                    VendedResponseReplacement {
                        request: VendedMutationRequest::NamespaceCreate,
                        answer: VendedReplacementAnswer::NotFound,
                    },
                ),
            ..config
        };
        namespace
            .validate()
            .expect("holding a table commit does not conflict with a namespace replacement");
    }
}

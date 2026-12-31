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

//! A loopback, path-style S3 endpoint for the private REST warehouse. MinIO
//! authenticates the original signed request. The observer does not sign or
//! rewrite it and never exports credentials, HTTP messages or object names.

use super::{MAX_BODY_BYTES, unix_ms};
use crate::isolated_iceberg_rest::{IsolatedIcebergRestFixture, TableIssuer};
use anyhow::{Context, Result, ensure};
use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::response::Response;
use axum::routing::any;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum StorageRoute {
    Load,
    Relative,
    Absolute,
    FeOnly,
}

#[derive(Clone)]
pub struct StorageScope {
    /// None denotes the table's root config, not a synthetic bucket prefix.
    pub prefix: Option<String>,
    pub route: StorageRoute,
    pub ttl: Option<Duration>,
    pub refresh: bool,
    pub prefix_token: bool,
    pub credential_only: bool,
}

impl StorageScope {
    pub fn new(prefix: &str, route: StorageRoute) -> Self {
        Self {
            prefix: Some(prefix.into()),
            route,
            ttl: None,
            refresh: true,
            prefix_token: false,
            credential_only: false,
        }
    }

    pub fn root(route: StorageRoute) -> Self {
        Self {
            prefix: None,
            ..Self::new("", route)
        }
    }

    /// Only the last entry covers actual warehouse files.
    pub fn many(prefix: &str, count: usize, route: StorageRoute) -> Vec<Self> {
        (0..count)
            .map(|index| {
                if index + 1 == count {
                    Self::new(prefix, route)
                } else {
                    Self::new(&format!("{prefix}unused-{index}/"), StorageRoute::Load)
                }
            })
            .collect()
    }
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct StorageIssue {
    pub table: String,
    pub role: usize,
    pub user: Option<String>,
    pub generation: usize,
    pub scope: usize,
    pub source: &'static str,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct FileEvent {
    pub table: Option<String>,
    pub role: Option<usize>,
    pub user: Option<String>,
    pub generation: Option<usize>,
    pub scope: Option<usize>,
    pub operation: &'static str,
    pub data: bool,
    /// A known grant targeted its own physical table, even if later revoked.
    pub matched: bool,
    pub status: u16,
}

type Fingerprint = [u8; 32];

struct Grant {
    root: String,
    issue: StorageIssue,
}

#[derive(Default)]
struct Ledger {
    plans: BTreeMap<String, Vec<StorageScope>>,
    local: BTreeMap<(String, usize), Vec<StorageScope>>,
    stage: BTreeMap<String, Vec<StorageScope>>,
    uuids: BTreeMap<(String, usize), String>,
    denied: BTreeSet<(String, usize)>,
    revoked: BTreeSet<String>,
    unavailable: BTreeSet<String>,
    issued: BTreeMap<Fingerprint, Grant>,
    issues: Vec<StorageIssue>,
    generation: usize,
    files: Vec<FileEvent>,
    locations: BTreeMap<String, String>,
}

struct Backend {
    issuer: TableIssuer,
    endpoint: String,
    warehouse: String,
    client: reqwest::Client,
    ledger: Mutex<Ledger>,
}

pub struct TableStorage {
    endpoint: String,
    prefix: String,
    backend: Arc<Backend>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Drop for TableStorage {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

impl TableStorage {
    pub fn shutdown(&mut self) -> Result<()> {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(thread) = self.thread.take() {
            thread
                .join()
                .map_err(|_| anyhow::anyhow!("S3 observer failed"))?;
        }
        Ok(())
    }

    pub fn start(lake: &IsolatedIcebergRestFixture, prefix: String) -> Result<Self> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let backend = Arc::new(Backend {
            warehouse: format!(
                "{}/",
                lake.endpoints()
                    .rest_warehouse
                    .strip_prefix("s3://")
                    .context("invalid warehouse")?
                    .trim_end_matches('/')
            ),
            issuer: lake.table_issuer()?,
            endpoint: lake.endpoints().minio_endpoint.trim_end_matches('/').into(),
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .no_proxy()
                .build()?,
            ledger: Mutex::new(Ledger::default()),
        });
        let (shutdown, stop) = tokio::sync::oneshot::channel();
        let (ready, started) = std::sync::mpsc::sync_channel(1);
        let state = backend.clone();
        let thread = std::thread::Builder::new()
            .name("vended-table-s3".into())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("build S3 observer runtime");
                runtime.block_on(async move {
                    let listener = tokio::net::TcpListener::from_std(listener)
                        .expect("adopt S3 observer listener");
                    let router = Router::new().fallback(any(observe)).with_state(state);
                    let _ = ready.send(());
                    axum::serve(listener, router)
                        .with_graceful_shutdown(async move {
                            let _ = stop.await;
                        })
                        .await
                        .expect("serve S3 observer");
                });
            })?;
        let storage = Self {
            endpoint,
            prefix,
            backend,
            shutdown: Some(shutdown),
            thread: Some(thread),
        };
        started.recv_timeout(storage.backend.issuer.timeout()?)?;
        Ok(storage)
    }

    fn ledger(&self) -> std::sync::MutexGuard<'_, Ledger> {
        self.backend.ledger.lock().expect("storage ledger poisoned")
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn files(&self) -> Vec<FileEvent> {
        self.ledger().files.clone()
    }

    pub fn issuances(&self) -> Vec<StorageIssue> {
        self.ledger().issues.clone()
    }

    pub fn location(&self, table: &str) -> Option<String> {
        self.ledger().locations.get(table).cloned()
    }

    pub fn set_scopes(&self, table: &str, scopes: Vec<StorageScope>) {
        self.ledger().plans.insert(table.into(), scopes);
    }

    pub fn scopes(&self, table: &str) -> Vec<StorageScope> {
        self.ledger()
            .plans
            .get(table)
            .cloned()
            .unwrap_or_else(|| vec![StorageScope::new(&self.prefix, StorageRoute::Absolute)])
    }

    pub fn set_role_scopes(&self, table: &str, role: usize, scopes: Option<Vec<StorageScope>>) {
        let key = (table.into(), role);
        if let Some(scopes) = scopes {
            self.ledger().local.insert(key, scopes);
        } else {
            self.ledger().local.remove(&key);
        }
    }

    pub fn set_stage_scopes(&self, table: &str, scopes: Vec<StorageScope>) {
        self.ledger().stage.insert(table.into(), scopes);
    }

    pub fn response_scopes(&self, table: &str, role: usize, stage: bool) -> Vec<StorageScope> {
        let ledger = self.ledger();
        if stage && let Some(scopes) = ledger.stage.get(table) {
            return scopes.clone();
        }
        if let Some(scopes) = ledger.local.get(&(table.to_owned(), role)) {
            return scopes.clone();
        }
        drop(ledger);
        self.scopes(table)
    }

    pub fn replace_uuid(&self, table: &str, role: usize, replace: bool) {
        let key = (table.into(), role);
        if replace {
            self.ledger()
                .uuids
                .insert(key, uuid::Uuid::now_v7().to_string());
        } else {
            self.ledger().uuids.remove(&key);
        }
    }

    pub fn replacement_uuid(&self, table: &str, role: usize) -> Option<String> {
        self.ledger().uuids.get(&(table.into(), role)).cloned()
    }

    /// Refuse new acquisitions from a specific deployment role.
    pub fn deny(&self, table: &str, role: usize, deny: bool) {
        toggle(&mut self.ledger().denied, (table.into(), role), deny);
    }

    /// Reject even previously issued material at the storage boundary.
    pub fn revoke(&self, table: &str, revoke: bool) {
        toggle(&mut self.ledger().revoked, table.into(), revoke);
    }

    pub fn unavailable(&self, table: &str, unavailable: bool) {
        toggle(&mut self.ledger().unavailable, table.into(), unavailable);
    }

    pub fn refusal(&self, table: &str, role: usize) -> Option<StatusCode> {
        self.ledger().refusal(table, role)
    }

    /// One distinct STS session per entry. The only link from subsequent
    /// signatures to these observations is a digest of the ID and token.
    pub fn issue(
        &self,
        table: &str,
        role: usize,
        user: Option<String>,
        source: &'static str,
        location: &str,
        scopes: &[(usize, &StorageScope)],
    ) -> Result<Vec<Value>> {
        let root = location
            .strip_prefix("s3://")
            .or_else(|| location.strip_prefix("s3a://"))
            .context("table is outside S3")?
            .trim_end_matches('/');
        let warehouse = self.backend.warehouse.as_str();
        ensure!(
            root.starts_with(warehouse) && root.len() > warehouse.len(),
            "table is outside warehouse"
        );
        // The catalog listener runs a current-thread Tokio runtime. The
        // isolated fixture's blocking STS client must live outside it.
        let material = std::thread::scope(|threads| {
            threads
                .spawn(|| {
                    scopes
                        .iter()
                        .map(|_| self.backend.issuer.issue(root))
                        .collect::<Result<Vec<_>>>()
                })
                .join()
                .map_err(|_| anyhow::anyhow!("table issuer stopped"))?
        })?;
        let mut ledger = self.ledger();
        ledger.locations.insert(table.into(), location.into());
        ledger.generation += 1;
        let generation = ledger.generation;
        let mut configs = Vec::with_capacity(scopes.len());
        for (&(scope, plan), session) in scopes.iter().zip(material) {
            let key = fingerprint(&session.access_key_id, &session.session_token);
            let issue = StorageIssue {
                table: table.into(),
                role,
                user: user.clone(),
                generation,
                scope,
                source,
            };
            let grant = Grant {
                root: root.into(),
                issue: issue.clone(),
            };
            ensure!(
                ledger.issued.insert(key, grant).is_none(),
                "repeated STS identity"
            );
            ledger.issues.push(issue);
            let mut config = json!({
                "s3.access-key-id": session.access_key_id,
                "s3.secret-access-key": session.secret_access_key,
                "s3.session-token": session.session_token,
                "client.refresh-credentials-enabled": plan.refresh.to_string(),
            });
            if let Some(ttl) = plan.ttl {
                let expires = unix_ms()
                    .saturating_add(u64::try_from(ttl.as_millis())?)
                    .min(session.not_after_unix_ms);
                config["s3.session-token-expires-at-ms"] = json!(expires.to_string());
            }
            configs.push(config);
        }
        Ok(configs)
    }
}

fn toggle<T: Ord>(set: &mut BTreeSet<T>, value: T, enabled: bool) {
    if enabled {
        set.insert(value);
    } else {
        set.remove(&value);
    }
}

fn fingerprint(id: &str, token: &str) -> Fingerprint {
    Sha256::new()
        .chain_update(id)
        .chain_update([0])
        .chain_update(token)
        .finalize()
        .into()
}

fn signed_session(headers: &HeaderMap) -> Option<Fingerprint> {
    let authorization = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let id = authorization
        .strip_prefix("AWS4-HMAC-SHA256 ")?
        .split(',')
        .find_map(|part| part.trim().strip_prefix("Credential="))?
        .split_once('/')?
        .0;
    Some(fingerprint(
        id,
        headers.get("x-amz-security-token")?.to_str().ok()?,
    ))
}

fn object_key(uri: &Uri) -> Option<String> {
    let path = percent_encoding::percent_decode_str(uri.path().strip_prefix('/')?)
        .decode_utf8()
        .ok()?;
    let bucket = path.trim_end_matches('/');
    if bucket.contains('/') {
        return Some(path.into_owned());
    }
    let mut url = reqwest::Url::parse("http://localhost").ok()?;
    url.set_query(uri.query());
    let (_, prefix) = url.query_pairs().find(|(name, _)| name == "prefix")?;
    Some(format!("{bucket}/{prefix}"))
}

impl Ledger {
    fn refusal(&self, table: &str, role: usize) -> Option<StatusCode> {
        if self.unavailable.contains(table) {
            Some(StatusCode::SERVICE_UNAVAILABLE)
        } else if self.denied.contains(&(table.to_owned(), role)) {
            Some(StatusCode::FORBIDDEN)
        } else {
            None
        }
    }

    fn evaluate(&self, method: &Method, uri: &Uri, headers: &HeaderMap) -> (FileEvent, bool) {
        let grant = signed_session(headers).and_then(|key| self.issued.get(&key));
        let path = object_key(uri);
        let suffix = grant.and_then(|grant| {
            let suffix = path.as_deref()?.strip_prefix(grant.root.as_str())?;
            (suffix.is_empty() || suffix.starts_with('/')).then_some(suffix)
        });
        let issue = grant.map(|grant| &grant.issue);
        let allowed =
            suffix.is_some() && issue.is_some_and(|issue| !self.revoked.contains(&issue.table));
        let event = FileEvent {
            table: issue.map(|i| i.table.clone()),
            role: issue.map(|i| i.role),
            user: issue.and_then(|i| i.user.clone()),
            generation: issue.map(|i| i.generation),
            scope: issue.map(|i| i.scope),
            operation: match *method {
                Method::GET => "GET",
                Method::HEAD => "HEAD",
                Method::PUT => "PUT",
                Method::POST => "POST",
                Method::DELETE => "DELETE",
                _ => "other",
            },
            data: suffix.is_some_and(|s| s.starts_with("/data/")),
            matched: suffix.is_some(),
            status: 0,
        };
        (event, allowed)
    }
}

async fn observe(State(state): State<Arc<Backend>>, request: Request) -> Response {
    let (mut event, allowed) = state
        .ledger
        .lock()
        .expect("storage ledger poisoned")
        .evaluate(request.method(), request.uri(), request.headers());
    let response = if allowed {
        forward(&state, request)
            .await
            .unwrap_or_else(|_| failure(StatusCode::BAD_GATEWAY))
    } else {
        failure(StatusCode::FORBIDDEN)
    };
    event.status = response.status().as_u16();
    state
        .ledger
        .lock()
        .expect("storage ledger poisoned")
        .files
        .push(event);
    response
}

fn failure(status: StatusCode) -> Response {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = status;
    response
}

async fn forward(state: &Backend, request: Request) -> Result<Response> {
    let (parts, body) = request.into_parts();
    let path = parts
        .uri
        .path_and_query()
        .context("missing object target")?;
    let bytes = axum::body::to_bytes(body, MAX_BODY_BYTES).await?;
    // Keep Host, Range, signed headers and the request target intact. No
    // credentials are available on this path to repair a bad signature.
    let upstream = state
        .client
        .request(parts.method, format!("{}{path}", state.endpoint))
        .headers(parts.headers)
        .body(bytes)
        .timeout(state.issuer.timeout()?)
        .send()
        .await?;
    let status = upstream.status();
    if status.is_client_error() && status != StatusCode::NOT_FOUND {
        return Ok(failure(status));
    }
    let mut headers = upstream.headers().clone();
    headers.remove(header::TRANSFER_ENCODING);
    let mut response = Response::new(Body::from(upstream.bytes().await?));
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    Ok(response)
}

#[cfg(test)]
mod tests;

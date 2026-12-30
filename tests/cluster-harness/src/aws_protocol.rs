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

//! Scripted loopback responses for credential selection, expiration and lost replies.
//! No upstream calls. Principal observations identify declared keys and session
//! tokens, not signature validity. The authenticated emulator tests the latter.

use anyhow::{Context, Result, ensure};
use axum::body::{Body, to_bytes};
use http::{HeaderMap, Method, Request, Response, StatusCode, header};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use novarocks_secret::SecretValue;
use serde::Serialize;
use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use time::OffsetDateTime;
use tokio::sync::oneshot;
use tokio::task::JoinSet;

#[derive(Clone)]
pub struct Identity {
    alias: u32,
    id: SecretValue,
    secret: SecretValue,
    token: Option<SecretValue>,
}

impl Identity {
    pub fn new(alias: u32, id: &str, secret: &str, token: Option<&str>) -> Self {
        Self {
            alias,
            id: SecretValue::new(id),
            secret: SecretValue::new(secret),
            token: token.map(SecretValue::new),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum Principal {
    Anonymous,
    Known(u32),
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StsAction {
    AssumeRole,
    AssumeRoleWithWebIdentity,
}

impl StsAction {
    fn name(self) -> &'static str {
        match self {
            Self::AssumeRole => "AssumeRole",
            Self::AssumeRoleWithWebIdentity => "AssumeRoleWithWebIdentity",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum Loss {
    BeforeProcessing,
    AfterProcessing,
}

#[derive(Clone, Debug, Serialize)]
pub struct Event {
    pub principal: Principal,
    pub role_arn: Option<String>,
    pub session: Option<String>,
    pub region: Option<String>,
    pub service: Option<String>,
    pub endpoint: String,
    pub matched: bool,
    /// A server-side result can exist even if no bytes reached the caller.
    pub status: Option<u16>,
    pub loss: Option<Loss>,
}

/// Bodies may contain test keys. Never include them in diagnostics.
pub enum Reply {
    Http(Response<Body>),
    Object,
}

impl Reply {
    pub fn http(status: StatusCode, content_type: &'static str, body: impl Into<Body>) -> Self {
        let mut response = Response::new(body.into());
        *response.status_mut() = status;
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            http::HeaderValue::from_static(content_type),
        );
        Self::Http(response)
    }

    pub fn denied() -> Self {
        Self::http(
            StatusCode::FORBIDDEN,
            "text/xml",
            r#"<ErrorResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><Error><Type>Sender</Type><Code>AccessDenied</Code><Message>Fixture denial</Message></Error><RequestId>fixture</RequestId></ErrorResponse>"#,
        )
    }

    pub fn sts(action: StsAction, identity: &Identity, expires: OffsetDateTime) -> Result<Self> {
        let action = action.name();
        let token = identity
            .token
            .as_ref()
            .context("STS reply requires a session token")?;
        let escape = |value: &SecretValue| {
            value
                .expose_secret()
                .replace('&', "&amp;")
                .replace('<', "&lt;")
                .replace('>', "&gt;")
        };
        let t = expires.to_offset(time::UtcOffset::UTC);
        let expiry = format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
            t.year(),
            u8::from(t.month()),
            t.day(),
            t.hour(),
            t.minute(),
            t.second()
        );
        Ok(Self::http(
            StatusCode::OK,
            "text/xml",
            format!(
                r#"<{action}Response xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><{action}Result><Credentials><AccessKeyId>{}</AccessKeyId><SecretAccessKey>{}</SecretAccessKey><SessionToken>{}</SessionToken><Expiration>{expiry}</Expiration></Credentials></{action}Result><ResponseMetadata><RequestId>fixture</RequestId></ResponseMetadata></{action}Response>"#,
                escape(&identity.id),
                escape(&identity.secret),
                escape(token)
            ),
        ))
    }
}

pub struct Step {
    method: Method,
    path: String,
    form: BTreeMap<String, SecretValue>,
    reply: Reply,
    loss: Option<Loss>,
    release: Option<oneshot::Receiver<()>>,
}

impl Step {
    pub fn new(method: Method, path: &str, reply: Reply) -> Self {
        Self {
            method,
            path: path.to_owned(),
            form: BTreeMap::new(),
            reply,
            loss: None,
            release: None,
        }
    }

    pub fn sts(action: StsAction, role_arn: &str, session: &str, reply: Reply) -> Self {
        Self::new(Method::POST, "/", reply)
            .expect_form("Action", action.name())
            .expect_form("RoleArn", role_arn)
            .expect_form("RoleSessionName", session)
    }

    pub fn expect_form(mut self, name: &str, value: &str) -> Self {
        self.form.insert(name.to_owned(), SecretValue::new(value));
        self
    }

    pub fn disconnect(mut self, loss: Loss) -> Self {
        self.loss = Some(loss);
        self
    }

    /// The reply stays pending after recording the server-side outcome.
    pub fn hold(mut self) -> (Self, oneshot::Sender<()>) {
        let (release, held) = oneshot::channel();
        self.release = Some(held);
        (self, release)
    }

    fn matches(&self, request: &http::request::Parts, body: &[u8]) -> bool {
        if request.method != self.method || request.uri.path() != self.path {
            return false;
        }
        if self.form.is_empty() {
            return true;
        }
        let Ok(text) = std::str::from_utf8(body) else {
            return false;
        };
        let decode = |value: &str| {
            percent_encoding::percent_decode_str(&value.replace('+', " "))
                .decode_utf8()
                .ok()
                .map(|value| value.into_owned())
        };
        let fields = text
            .split('&')
            .filter_map(|entry| {
                let (key, value) = entry.split_once('=')?;
                Some((decode(key)?, decode(value)?))
            })
            .collect::<BTreeMap<_, _>>();
        self.form.iter().all(|(name, expected)| {
            fields
                .get(name)
                .is_some_and(|value| value == expected.expose_secret())
        })
    }
}

/// Script a short first session and its replacement independently for each
/// role. The order in which the cluster's workers contact STS is unspecified.
pub struct RoleSessions {
    pub caller: Identity,
    pub initial: Identity,
    pub renewed: Identity,
}

struct AssumeRole {
    arn: String,
    session: String,
    external_id: SecretValue,
    sessions: BTreeMap<u32, (Option<Identity>, Identity)>,
}

impl AssumeRole {
    fn issue(&mut self, principal: Principal) -> Option<Step> {
        let Principal::Known(alias) = principal else {
            return None;
        };
        let (initial, renewed) = self.sessions.get_mut(&alias)?;
        // Start the session clock on dispatch, never at cluster startup.
        let first = initial.take();
        let duration = if first.is_some() {
            time::Duration::seconds(8)
        } else {
            time::Duration::hours(1)
        };
        let reply = Reply::sts(
            StsAction::AssumeRole,
            first.as_ref().unwrap_or(renewed),
            OffsetDateTime::now_utc() + duration,
        )
        .ok()?;
        Some(
            Step::sts(StsAction::AssumeRole, &self.arn, &self.session, reply)
                .expect_form("ExternalId", self.external_id.expose_secret()),
        )
    }
}

type GlueResponder =
    Box<dyn FnMut(&str, serde_json::Value) -> Option<(u16, serde_json::Value)> + Send>;
struct Script {
    glue: Option<GlueResponder>,
    assume_role: Option<AssumeRole>,
    endpoint: String,
    identities: Vec<Identity>,
    steps: VecDeque<Step>,
    events: Vec<Event>,
    objects: BTreeMap<String, Vec<u8>>,
}

impl Script {
    fn observe(&self, headers: &HeaderMap) -> Event {
        let mut event = Event {
            principal: Principal::Unknown,
            role_arn: None,
            session: None,
            region: None,
            service: None,
            endpoint: self.endpoint.clone(),
            matched: false,
            status: None,
            loss: None,
        };
        let Some(auth) = headers.get(header::AUTHORIZATION) else {
            if !headers.contains_key("x-amz-security-token") {
                event.principal = Principal::Anonymous;
            }
            return event;
        };
        let Some(scope) = auth
            .to_str()
            .ok()
            .and_then(|value| value.strip_prefix("AWS4-HMAC-SHA256 Credential="))
            .and_then(|value| value.split_once(','))
            .map(|(scope, _)| scope)
        else {
            return event;
        };
        let fields = scope.split('/').collect::<Vec<_>>();
        let [id, _, region, service, "aws4_request"] = fields.as_slice() else {
            return event;
        };
        let safe = |s: &str| {
            s.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        };
        if safe(region) && safe(service) {
            event.region = Some((*region).to_owned());
            event.service = Some((*service).to_owned());
        }
        let token = headers
            .get("x-amz-security-token")
            .map(|value| value.as_bytes());
        if let Some(identity) = self.identities.iter().find(|identity| {
            identity.id.expose_secret() == *id
                && identity
                    .token
                    .as_ref()
                    .map(|t| t.expose_secret().as_bytes())
                    == token
        }) {
            event.principal = Principal::Known(identity.alias);
        }
        event
    }

    fn object(&mut self, method: Method, path: String, body: Vec<u8>) -> Response<Body> {
        let mut response = Response::new(Body::empty());
        *response.status_mut() = match method {
            Method::PUT => {
                self.objects.insert(path, body);
                response
                    .headers_mut()
                    .insert(header::ETAG, http::HeaderValue::from_static("\"fixture\""));
                StatusCode::OK
            }
            Method::DELETE => {
                self.objects.remove(&path);
                StatusCode::NO_CONTENT
            }
            Method::GET | Method::HEAD => match self.objects.get(&path) {
                Some(bytes) => {
                    response
                        .headers_mut()
                        .insert(header::CONTENT_LENGTH, bytes.len().into());
                    if method == Method::GET {
                        *response.body_mut() = Body::from(bytes.clone());
                    }
                    StatusCode::OK
                }
                None => StatusCode::NOT_FOUND,
            },
            _ => StatusCode::METHOD_NOT_ALLOWED,
        };
        response
    }

    fn handle(&mut self, parts: http::request::Parts, body: Vec<u8>) -> Pending {
        let mut event = self.observe(&parts.headers);
        if let Some(glue) = &mut self.glue {
            let operation = parts
                .headers
                .get("x-amz-target")
                .and_then(|h| h.to_str().ok())
                .and_then(|t| t.strip_prefix("AWSGlue."));
            let body = serde_json::from_slice(&body).ok();
            let outcome = if let (Some(operation), Some(body)) = (operation, body)
                && parts.method == Method::POST
                && parts.uri.path() == "/"
                && event.service.as_deref() == Some("glue")
                && matches!(event.principal, Principal::Known(_))
            {
                event.matched = true;
                glue(operation, body)
            } else {
                Some((400, serde_json::json!({"__type":"InvalidInputException"})))
            };
            event.status = outcome.as_ref().map(|v| v.0);
            if outcome.is_none() {
                event.loss = Some(Loss::AfterProcessing);
            }
            self.events.push(event);
            let response = outcome.map(|(status, json)| {
                Response::builder()
                    .status(status)
                    .header(header::CONTENT_TYPE, "application/x-amz-json-1.1")
                    .body(Body::from(json.to_string()))
                    .expect("scripted Glue response")
            });
            return Pending {
                release: None,
                response,
            };
        }
        let Some(step) = self
            .steps
            .pop_front()
            .or_else(|| self.assume_role.as_mut()?.issue(event.principal))
            .filter(|step| step.matches(&parts, &body))
        else {
            event.status = Some(400);
            self.events.push(event);
            let mut response = Response::new(Body::empty());
            *response.status_mut() = StatusCode::BAD_REQUEST;
            return Pending {
                release: None,
                response: Some(response),
            };
        };
        event.matched = true;
        event.loss = step.loss;
        let field = |name: &str| {
            step.form
                .get(name)
                .map(|value| value.expose_secret().to_owned())
        };
        event.role_arn = field("RoleArn");
        event.session = field("RoleSessionName");
        let mut response = None;
        if step.loss != Some(Loss::BeforeProcessing) {
            let outcome = match step.reply {
                Reply::Http(response) => response,
                Reply::Object => self.object(step.method, step.path, body),
            };
            event.status = Some(outcome.status().as_u16());
            if step.loss.is_none() {
                response = Some(outcome);
            }
        }
        self.events.push(event);
        Pending {
            release: step.release,
            response,
        }
    }
}

struct Pending {
    release: Option<oneshot::Receiver<()>>,
    response: Option<Response<Body>>,
}

async fn serve(
    script: Arc<Mutex<Script>>,
    request: Request<Incoming>,
) -> io::Result<Response<Body>> {
    let (parts, body) = request.into_parts();
    // Same small-object test corpus as the vended-credentials fixture.
    let body = to_bytes(Body::new(body), 64 * 1024 * 1024)
        .await
        .map_err(io::Error::other)?;
    let pending = script
        .lock()
        .expect("AWS script lock")
        .handle(parts, body.to_vec());
    if let Some(release) = pending.release {
        let _ = release.await;
    }
    pending
        .response
        .ok_or_else(|| io::Error::new(io::ErrorKind::ConnectionAborted, "scripted AWS reply loss"))
}

pub struct AwsProtocol {
    endpoint: String,
    script: Arc<Mutex<Script>>,
    stop: Option<oneshot::Sender<()>>,
    worker: Option<JoinHandle<Result<()>>>,
}

impl AwsProtocol {
    /// The observer sees decoded Glue operations, never authorization headers.
    pub fn glue(
        identity: Identity,
        responder: impl FnMut(&str, serde_json::Value) -> Option<(u16, serde_json::Value)>
        + Send
        + 'static,
    ) -> Result<Self> {
        let fixture = Self::start(vec![identity], vec![])?;
        fixture.script.lock().expect("Glue script").glue = Some(Box::new(responder));
        Ok(fixture)
    }
    pub fn start(identities: Vec<Identity>, steps: Vec<Step>) -> Result<Self> {
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        listener.set_nonblocking(true)?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let script = Arc::new(Mutex::new(Script {
            endpoint: endpoint.clone(),
            identities,
            steps: steps.into(),
            assume_role: None,
            glue: None,
            events: vec![],
            objects: BTreeMap::new(),
        }));
        let state = script.clone();
        let (stop, mut stopped) = oneshot::channel();
        let worker = std::thread::Builder::new().name("aws-protocol".into()).spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
            runtime.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener)?;
                let mut connections = JoinSet::new();
                loop {
                    tokio::select! {
                        biased;
                        _ = &mut stopped => break,
                        Some(result) = connections.join_next(), if !connections.is_empty() => result?,
                        stream = listener.accept() => {
                            let (stream, _) = stream?;
                            let shared = state.clone();
                            connections.spawn(async move {
                                let service = service_fn(move |request| serve(shared.clone(), request));
                                let _ = http1::Builder::new().serve_connection(TokioIo::new(stream), service).await;
                            });
                        }
                    }
                }
                connections.abort_all();
                while let Some(result) = connections.join_next().await {
                    if let Err(error) = result && !error.is_cancelled() {
                        return Err(error.into());
                    }
                }
                Ok(())
            })
        })?;
        Ok(Self {
            endpoint,
            script,
            stop: Some(stop),
            worker: Some(worker),
        })
    }

    pub fn assume_role(
        arn: &str,
        session: &str,
        external_id: &str,
        roles: Vec<RoleSessions>,
    ) -> Result<Self> {
        let mut callers = Vec::new();
        let mut sessions = BTreeMap::new();
        for role in roles {
            let previous = sessions.insert(role.caller.alias, (Some(role.initial), role.renewed));
            ensure!(previous.is_none(), "duplicate caller alias");
            callers.push(role.caller);
        }
        let server = Self::start(callers, vec![])?;
        server.script.lock().expect("AWS script lock").assume_role = Some(AssumeRole {
            arn: arn.to_owned(),
            session: session.to_owned(),
            external_id: SecretValue::new(external_id),
            sessions,
        });
        Ok(server)
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn events(&self) -> Vec<Event> {
        self.script.lock().expect("AWS script lock").events.clone()
    }

    pub fn object(&self, path: &str) -> Option<Vec<u8>> {
        self.script
            .lock()
            .expect("AWS script lock")
            .objects
            .get(path)
            .cloned()
    }

    fn shutdown(&mut self) -> Result<()> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(worker) = self.worker.take() {
            worker
                .join()
                .map_err(|_| anyhow::anyhow!("AWS fixture worker panicked"))??;
        }
        Ok(())
    }

    pub fn finish(mut self) -> Result<Vec<Event>> {
        self.shutdown()?;
        let script = self.script.lock().expect("AWS script lock");
        ensure!(script.steps.is_empty(), "unused AWS script steps");
        ensure!(
            script.events.iter().all(|event| event.matched),
            "unexpected AWS request"
        );
        Ok(script.events.clone())
    }
}

impl Drop for AwsProtocol {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

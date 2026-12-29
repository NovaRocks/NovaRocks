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

struct Script {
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
        let Some(step) = self
            .steps
            .pop_front()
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
    pub fn start(identities: Vec<Identity>, steps: Vec<Step>) -> Result<Self> {
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        listener.set_nonblocking(true)?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let script = Arc::new(Mutex::new(Script {
            endpoint: endpoint.clone(),
            identities,
            steps: steps.into(),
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

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::blocking::Client;
    use std::time::Duration;

    fn client() -> Client {
        Client::builder()
            .no_proxy()
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap()
    }

    #[test]
    fn records_alias_and_scope_but_never_credentials_or_external_id() -> Result<()> {
        let principal = Identity::new(1, "base-id", "base-secret", None);
        let session = Identity::new(2, "session-id", "session-secret", Some("session-token"));
        let action = StsAction::AssumeRole;
        let issue = Reply::sts(action, &session, OffsetDateTime::UNIX_EPOCH)?;
        let fixture = AwsProtocol::start(
            vec![principal, session],
            vec![
                Step::sts(action, "arn:fixture", "session", issue)
                    .expect_form("ExternalId", "private-value"),
                Step::new(Method::GET, "/bucket/key", Reply::denied()),
                Step::sts(
                    StsAction::AssumeRoleWithWebIdentity,
                    "arn:fixture",
                    "session",
                    Reply::denied(),
                )
                .expect_form("WebIdentityToken", "private-token"),
            ],
        )?;
        let client = client();
        let response = client.post(fixture.endpoint())
            .header("authorization", "AWS4-HMAC-SHA256 Credential=base-id/20261229/eu-west-1/sts/aws4_request, SignedHeaders=host, Signature=private-signature")
            .body("Action=AssumeRole&RoleArn=arn%3Afixture&RoleSessionName=session&ExternalId=private-value")
            .send()?.error_for_status()?.text()?;
        assert!(response.contains("<Expiration>1970-01-01T00:00:00Z</Expiration>"));
        let denied = client.get(format!("{}/bucket/key", fixture.endpoint()))
            .header("authorization", "AWS4-HMAC-SHA256 Credential=session-id/20261229/us-east-2/s3/aws4_request, SignedHeaders=host, Signature=private-signature")
            .header("x-amz-security-token", "session-token").send()?;
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        let denied = client.post(fixture.endpoint())
            .body("Action=AssumeRoleWithWebIdentity&RoleArn=arn%3Afixture&RoleSessionName=session&WebIdentityToken=private-token")
            .send()?;
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        let events = fixture.finish()?;
        assert_eq!(events[0].principal, Principal::Known(1));
        assert_eq!(events[0].role_arn.as_deref(), Some("arn:fixture"));
        assert_eq!(events[0].session.as_deref(), Some("session"));
        assert_eq!(events[0].region.as_deref(), Some("eu-west-1"));
        assert_eq!(events[1].service.as_deref(), Some("s3"));
        assert_eq!(events[1].principal, Principal::Known(2));
        assert_eq!(events[2].principal, Principal::Anonymous);
        let audit = serde_json::to_string(&events)?;
        for value in [
            "base-id",
            "base-secret",
            "session-id",
            "session-secret",
            "session-token",
            "private-value",
            "private-signature",
            "private-token",
        ] {
            assert!(!audit.contains(value));
        }
        Ok(())
    }

    #[test]
    fn distinguishes_transport_loss_before_and_after_the_effect() -> Result<()> {
        let path = "/bucket/object";
        let fixture = AwsProtocol::start(
            vec![],
            vec![
                Step::new(Method::PUT, path, Reply::Object).disconnect(Loss::BeforeProcessing),
                Step::new(Method::PUT, path, Reply::Object).disconnect(Loss::AfterProcessing),
                Step::new(Method::GET, path, Reply::Object),
                Step::new(Method::DELETE, path, Reply::Object).disconnect(Loss::AfterProcessing),
            ],
        )?;
        let url = format!("{}{path}", fixture.endpoint());
        let client = client();
        assert!(client.put(&url).body("first").send().is_err());
        assert!(fixture.object(path).is_none());
        assert!(client.put(&url).body("second").send().is_err());
        assert_eq!(
            client.get(&url).send()?.error_for_status()?.text()?,
            "second"
        );
        assert!(client.delete(&url).send().is_err());
        assert!(fixture.object(path).is_none());
        let events = fixture.finish()?;
        assert_eq!(events[0].status, None);
        assert_eq!(events[1].status, Some(200));
        assert_eq!(events[3].status, Some(204));
        Ok(())
    }

    #[test]
    fn one_held_reply_does_not_block_a_new_request() -> Result<()> {
        let (held, release) = Step::new(
            Method::GET,
            "/a",
            Reply::http(StatusCode::OK, "text/plain", "a"),
        )
        .hold();
        let fixture = AwsProtocol::start(
            vec![],
            vec![held, Step::new(Method::GET, "/b", Reply::denied())],
        )?;
        let url = format!("{}/a", fixture.endpoint());
        let pending = std::thread::spawn(move || client().get(url).send()?.text());
        let until = std::time::Instant::now() + Duration::from_secs(5);
        while fixture.events().is_empty() {
            ensure!(
                std::time::Instant::now() < until,
                "fixture did not receive the first request"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            client()
                .get(format!("{}/b", fixture.endpoint()))
                .send()?
                .status(),
            StatusCode::FORBIDDEN
        );
        release.send(()).unwrap();
        assert_eq!(pending.join().unwrap()?, "a");
        fixture.finish()?;
        Ok(())
    }
}

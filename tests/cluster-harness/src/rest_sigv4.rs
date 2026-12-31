// SPDX-License-Identifier: Apache-2.0
//! Loopback Iceberg REST receiver. Verify each delivery before running the
//! scenario or replaying an applied response. Keep only safe observations.

mod exchange;
mod signature;
#[cfg(test)]
mod tests;

use crate::aws_protocol::{Loss, Principal};
use crate::isolated_iceberg_rest::sha256_hex;
use anyhow::{Result, ensure};
use axum::body::{Body, to_bytes};
pub use exchange::UserClaims;
use http::{HeaderMap, Response, StatusCode, header, request::Parts};
use hyper::{body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use serde::Serialize;
use serde_json::{Value, json};
pub use signature::SigningKey;
use signature::Verifier;
use std::collections::HashMap;
use std::io;
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;
use tokio::task::JoinSet;

// These fixed fixture values are never deployment credentials.
pub const USER_TOKEN: &str = "fixture-rest-user-grant";
pub const TABLE_TOKEN: &str = "fixture-rest-object-grant";
pub const TABLE_SUBJECT: &str = "fixture-rest-object-subject";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum Authorization {
    None,
    User,
    Table,
    Exchange,
}

#[derive(Clone, Debug, Serialize)]
pub struct Event {
    pub ordinal: usize,
    pub logical_request: usize,
    pub attempt: usize,
    pub principal: Principal,
    pub authorization: Authorization,
    pub delegated: bool,
    pub has_key: bool,
    pub matched: bool,
    pub applied: bool,
    pub replayed: bool,
    pub status: Option<u16>,
    pub loss: Option<Loss>,
}

/// In-memory input only. A scenario can compare routes, parsed claims and
/// bodies without receiving Authorization, form data or AWS credentials.
pub struct Request {
    pub principal: Principal,
    pub method: String,
    pub path: String,
    pub path_and_query: String,
    pub query: Vec<(String, String)>,
    pub body: Vec<u8>,
    pub authorization: Authorization,
    pub user: Option<UserClaims>,
    pub actor: Authorization,
    pub subject: Authorization,
    pub refresh: bool,
    pub delegated: bool,
    pub has_key: bool,
    pub logical_request: usize,
    pub attempt: usize,
}

impl Request {
    pub fn json(&self) -> Option<Value> {
        serde_json::from_slice(&self.body).ok()
    }

    pub fn namespace(&self) -> Option<Vec<String>> {
        let encoded = self.path.split_once("/namespaces/")?.1.split('/').next()?;
        let decoded = percent_encoding::percent_decode_str(encoded)
            .decode_utf8()
            .ok()?;
        Some(decoded.split('\u{1f}').map(str::to_owned).collect())
    }

    pub fn table(&self) -> Option<String> {
        let encoded = self.path.split_once("/tables/")?.1.split('/').next()?;
        Some(
            percent_encoding::percent_decode_str(encoded)
                .decode_utf8()
                .ok()?
                .into_owned(),
        )
    }
}

fn pairs(text: &str) -> Option<Vec<(String, String)>> {
    let decode = |s: &str| {
        percent_encoding::percent_decode_str(&s.replace('+', " "))
            .decode_utf8()
            .ok()
            .map(|s| s.into_owned())
    };
    text.split('&')
        .filter(|p| !p.is_empty())
        .map(|pair| {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            Some((decode(k)?, decode(v)?))
        })
        .collect()
}

#[derive(Clone)]
struct Saved {
    status: u16,
    body: Option<Value>,
    retry_after: Option<String>,
}

pub struct Reply {
    saved: Saved,
    applied: bool,
    matched: bool,
    loss: Option<Loss>,
    release: Option<oneshot::Receiver<()>>,
}

impl Reply {
    pub fn empty(status: u16) -> Self {
        Self {
            saved: Saved {
                status,
                body: None,
                retry_after: None,
            },
            applied: false,
            matched: true,
            loss: None,
            release: None,
        }
    }

    pub fn json(status: u16, body: Value) -> Self {
        let mut reply = Self::empty(status);
        reply.saved.body = Some(body);
        reply
    }

    pub fn user_token() -> Self {
        Self::token(USER_TOKEN, 3600)
    }

    pub fn table_token() -> Self {
        Self::token(TABLE_TOKEN, 3600)
    }

    pub fn token(value: &str, lifetime_seconds: u64) -> Self {
        Self::json(
            200,
            json!({
                "access_token":value, "token_type":"Bearer", "expires_in":lifetime_seconds
            }),
        )
    }

    pub fn retry_after(mut self, delay: &str) -> Self {
        self.saved.retry_after = Some(delay.into());
        self
    }

    pub fn applied(mut self) -> Self {
        self.applied = true;
        self
    }

    pub fn disconnect() -> Self {
        Self {
            loss: Some(Loss::BeforeProcessing),
            ..Self::empty(0)
        }
    }

    pub fn lose_reply(mut self) -> Self {
        self.loss = Some(Loss::AfterProcessing);
        self
    }

    pub fn hold(mut self) -> (Self, oneshot::Sender<()>) {
        let (tx, rx) = oneshot::channel();
        self.release = Some(rx);
        (self, tx)
    }

    pub fn reject() -> Self {
        Self {
            matched: false,
            ..Self::empty(403)
        }
    }
}

struct Delivery {
    fingerprint: String,
    first: usize,
    attempts: usize,
    applied: Option<Saved>,
}

type Responder = Box<dyn FnMut(&Request) -> Reply + Send>;

struct Receiver {
    host: String,
    verifier: Verifier,
    respond: Responder,
    by_key: HashMap<String, Delivery>,
    events: Vec<Event>,
}

impl Receiver {
    fn handle(&mut self, parts: Parts, body: Vec<u8>) -> Reply {
        let ordinal = self.events.len() + 1;
        let mut event = Event {
            ordinal,
            logical_request: ordinal,
            attempt: 1,
            principal: Principal::Unknown,
            authorization: Authorization::None,
            delegated: false,
            has_key: false,
            matched: false,
            applied: false,
            replayed: false,
            status: None,
            loss: None,
        };
        let reply = self
            .dispatch(parts, body, &mut event)
            .unwrap_or_else(Reply::reject);
        event.matched = reply.matched;
        event.applied = reply.applied;
        event.loss = reply.loss;
        if reply.loss != Some(Loss::BeforeProcessing) {
            event.status = Some(reply.saved.status);
        }
        self.events.push(event);
        reply
    }

    fn dispatch(&mut self, parts: Parts, body: Vec<u8>, event: &mut Event) -> Option<Reply> {
        let headers = &parts.headers;
        if headers.get("host")?.as_bytes() != self.host.as_bytes() {
            return None;
        }
        for name in [
            "host",
            "authorization",
            "original-authorization",
            "x-amz-date",
            "x-amz-content-sha256",
            "x-amz-security-token",
            "idempotency-key",
            "x-iceberg-access-delegation",
        ] {
            if headers.get_all(name).iter().count() > 1 {
                return None;
            }
        }
        event.delegated = match headers.get("x-iceberg-access-delegation") {
            Some(h) if h == "vended-credentials" => true,
            Some(_) => return None,
            None => false,
        };
        event.has_key = headers.contains_key("idempotency-key");
        let mut request = Request {
            principal: Principal::Anonymous,
            method: parts.method.to_string(),
            path: parts.uri.path().into(),
            path_and_query: parts.uri.path_and_query()?.to_string(),
            query: pairs(parts.uri.query().unwrap_or(""))?,
            body,
            authorization: Authorization::None,
            user: None,
            actor: Authorization::None,
            subject: Authorization::None,
            refresh: false,
            delegated: event.delegated,
            has_key: event.has_key,
            logical_request: event.logical_request,
            attempt: 1,
        };
        if request.path.ends_with("/v1/oauth/tokens") {
            exchange::verify(&mut request, &parts)?;
            event.principal = Principal::Anonymous;
        } else {
            if request.body.is_empty() && !headers.contains_key("x-amz-content-sha256") {
                return None;
            }
            let alias = self
                .verifier
                .verify(&parts, &request.query, &request.body)?;
            event.principal = Principal::Known(alias);
            request.authorization = exchange::bearer(headers, "original-authorization")?;
        }
        request.principal = event.principal;
        event.authorization = request.authorization;
        self.deliver(headers, request, event)
    }

    fn deliver(
        &mut self,
        headers: &HeaderMap,
        mut request: Request,
        event: &mut Event,
    ) -> Option<Reply> {
        let Some(key) = headers.get("idempotency-key") else {
            return Some((self.respond)(&request));
        };
        if key.is_empty() {
            return None;
        }
        // Rotation can change the AWS session or signing time, never the
        // request target, precondition, payload or delegation class.
        let fingerprint = format!(
            "{} {} {:?} {:?} {:?} {} {}",
            request.method,
            request.path_and_query,
            headers.get("if-match"),
            headers.get("if-none-match"),
            request.authorization,
            request.delegated,
            sha256_hex(&request.body)
        );
        let delivery = self
            .by_key
            .entry(sha256_hex(key.as_bytes()))
            .or_insert_with(|| Delivery {
                fingerprint: fingerprint.clone(),
                first: event.ordinal,
                attempts: 0,
                applied: None,
            });
        delivery.attempts += 1;
        request.logical_request = delivery.first;
        event.logical_request = delivery.first;
        event.attempt = delivery.attempts;
        request.attempt = event.attempt;
        if fingerprint != delivery.fingerprint {
            return None;
        }
        if let Some(saved) = &delivery.applied {
            event.replayed = true;
            return Some(Reply {
                saved: saved.clone(),
                ..Reply::empty(saved.status)
            });
        }
        let reply = (self.respond)(&request);
        if reply.applied {
            delivery.applied = Some(reply.saved.clone());
        }
        Some(reply)
    }
}

async fn serve(
    state: Arc<Mutex<Receiver>>,
    request: http::Request<Incoming>,
) -> io::Result<Response<Body>> {
    let (parts, body) = request.into_parts();
    let bytes = to_bytes(Body::new(body), usize::MAX)
        .await
        .map_err(|_| io::Error::other("REST request body failed"))?;
    let reply = state
        .lock()
        .expect("REST receiver")
        .handle(parts, bytes.to_vec());
    if let Some(release) = reply.release {
        let _ = release.await;
    }
    if reply.loss.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "scripted REST reply loss",
        ));
    }
    let mut response = Response::builder()
        .status(StatusCode::from_u16(reply.saved.status).map_err(io::Error::other)?);
    if let Some(value) = reply.saved.retry_after {
        response = response.header(header::RETRY_AFTER, value);
    }
    match reply.saved.body {
        Some(body) => response
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string())),
        None => response.body(Body::empty()),
    }
    .map_err(io::Error::other)
}

/// Callbacks must not block. To pause a response, return a held Reply.
pub struct RestSigV4 {
    endpoint: String,
    state: Arc<Mutex<Receiver>>,
    stop: Option<oneshot::Sender<()>>,
    worker: Option<std::thread::JoinHandle<Result<()>>>,
}

impl RestSigV4 {
    pub fn start(
        region: &str,
        service: &str,
        keys: Vec<SigningKey>,
        responder: impl FnMut(&Request) -> Reply + Send + 'static,
    ) -> Result<Self> {
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        listener.set_nonblocking(true)?;
        let host = listener.local_addr()?.to_string();
        let endpoint = format!("http://{host}");
        let state = Arc::new(Mutex::new(Receiver {
            host,
            verifier: Verifier {
                region: region.into(),
                service: service.into(),
                keys,
            },
            respond: Box::new(responder),
            by_key: HashMap::new(),
            events: vec![],
        }));
        let shared = state.clone();
        let (stop, mut stopped) = oneshot::channel();
        let worker = std::thread::Builder::new().name("rest-sigv4".into()).spawn(move || {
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
                            let state = shared.clone();
                            connections.spawn(async move {
                                let service = service_fn(move |r| serve(state.clone(),r));
                                let _ = http1::Builder::new().serve_connection(TokioIo::new(stream),service).await;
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
            state,
            stop: Some(stop),
            worker: Some(worker),
        })
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn events(&self) -> Vec<Event> {
        self.state.lock().expect("REST receiver").events.clone()
    }

    pub fn shutdown(&mut self) -> Result<()> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(worker) = self.worker.take() {
            worker
                .join()
                .map_err(|_| anyhow::anyhow!("REST receiver thread panicked"))??;
        }
        Ok(())
    }

    pub fn finish(mut self) -> Result<Vec<Event>> {
        self.shutdown()?;
        let events = self.events();
        ensure!(
            events.iter().all(|e| e.matched),
            "unexpected request at REST SigV4 receiver"
        );
        Ok(events)
    }
}

impl Drop for RestSigV4 {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

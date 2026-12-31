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

//! One authorization code, with independent driver and browser delivery.
// Design: ADR-0447 (docs/adr/ADR-0447-deliver-browser-login-results-on-the-original-coordinator.md)
use super::{Provider, results::LoginResults};
use crate::jwt::SignedClaimsKey;
use axum::{
    Extension, Json, Router,
    extract::{Path, Query, State},
    response::{Html, IntoResponse, Response},
    routing::get,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use novarocks_http_access::{AccessLevel, HttpAccess, PublicOrigin};
use ring::digest;
use serde::Deserialize;
use serde_json::json;
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;

const AUDIENCE: &str = "trino_oauth_ui";
const NONCE: &str = "__Secure-Trino-Nonce";
const CALLBACK: &str = "/oauth2/callback";
const FAILED: &str = "Authentication response could not be verified";
const FAILURE_PAGE: &str = include_str!("failure.html");
const SUCCESS_PAGE: &str = include_str!("success.html");

fn sensitive(bytes: &[u8]) -> Option<HeaderValue> {
    let mut value = HeaderValue::from_bytes(bytes).ok()?;
    value.set_sensitive(true);
    Some(value)
}

fn hash(input: &str) -> String {
    hex::encode(digest::digest(&digest::SHA256, input.as_bytes()))
}

fn valid_hash(key: &str) -> bool {
    key.len() == 64
        && key
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}

fn public_base(origin: &PublicOrigin) -> Option<&str> {
    (origin.secure && origin.base.starts_with("https://")).then_some(&origin.base)
}

/// The UI owns cookie layout. The callback owns exchange, publication and errors.
pub type OAuth2CookieIssuer =
    fn(&HeaderMap, &str, Option<&str>, SystemTime) -> Option<Vec<HeaderValue>>;

#[derive(Clone, Copy)]
struct Destinations {
    client: bool,
    ui: Option<OAuth2CookieIssuer>,
}

pub(crate) struct BrowserLogin {
    provider: Arc<Provider>,
    state: SignedClaimsKey,
    results: LoginResults,
}

impl BrowserLogin {
    pub(crate) fn new(provider: Arc<Provider>) -> Self {
        let s = &provider.settings;
        Self {
            state: s
                .state_key
                .as_ref()
                .map_or_else(SignedClaimsKey::random, SignedClaimsKey::from_secret),
            results: LoginResults::new(s.challenge_timeout),
            provider,
        }
    }

    pub(crate) fn stop(&self) {
        self.results.stop.cancel();
    }
    pub(crate) async fn run(&self) {
        self.results.run().await
    }

    pub(crate) fn challenge(&self, origin: &PublicOrigin) -> Option<HeaderValue> {
        let base = public_base(origin)?;
        let id = Uuid::new_v4();
        let key = hash(&id.to_string());
        let hints = self
            .provider
            .challenge()?
            .as_bytes()
            .strip_prefix(b"Bearer ")?;
        let redirect = format!("{base}/oauth2/token/initiate/{key}");
        let poll = format!("{base}/oauth2/token/{id}");
        let mut challenge =
            format!(r#"Bearer x_redirect_server="{redirect}", x_token_server="{poll}", "#)
                .into_bytes();
        challenge.extend_from_slice(hints);
        sensitive(&challenge)
    }

    pub(crate) async fn renew_challenge(
        &self,
        origin: &PublicOrigin,
        renewal: super::refresh::Renewal,
    ) -> Result<Option<HeaderValue>, novarocks_http_access::AuthenticationError> {
        use novarocks_http_access::AuthenticationError::{InvalidOrigin, Unavailable};
        let base = public_base(origin).ok_or(InvalidOrigin)?;
        let outcome = tokio::select! {
            biased;
            _=self.results.stop.cancelled()=>return Err(Unavailable),
            result=self.provider.renew(renewal)=>result,
        };
        let Some(outcome) = outcome else {
            return Ok(None);
        };
        let id = Uuid::new_v4().to_string();
        let header =
            sensitive(format!(r#"Bearer x_token_server="{base}/oauth2/token/{id}""#).as_bytes())
                .ok_or(InvalidOrigin)?;
        self.results.publish(&hash(&id), outcome);
        Ok(Some(header))
    }

    pub(crate) fn routes(
        self: &Arc<Self>,
        access: HttpAccess,
        client: bool,
        ui: Option<OAuth2CookieIssuer>,
    ) -> Router {
        let mut router = access.route(Router::new(), CALLBACK, AccessLevel::Public, get(callback));
        if client {
            router = access.route(
                router,
                "/oauth2/token/initiate/:key",
                AccessLevel::Public,
                get(initiate),
            );
            router = access.route(
                router,
                "/oauth2/token/:id",
                AccessLevel::Public,
                get(token).delete(token),
            );
        }
        router
            .layer(Extension(Destinations { client, ui }))
            .layer(axum::middleware::from_fn(protect))
            .with_state(self.clone())
    }

    pub(crate) fn ui_login(&self, origin: &PublicOrigin) -> Option<Response> {
        self.start(None, public_base(origin)?)
    }

    pub(crate) async fn ui_access(&self, token: &str) -> super::OAuth2UiAccess {
        tokio::select! {
            biased;
            _ = self.results.stop.cancelled() => super::OAuth2UiAccess::Login,
            result = self.provider.ui_access(token, SystemTime::now()) => result,
        }
    }

    pub(crate) fn ui_logout(&self, origin: &PublicOrigin, id: Option<&str>) -> Option<HeaderValue> {
        let landing = format!("{}/ui/logout/logout.html", public_base(origin)?);
        let Some(mut target) = self.provider.active.get()?.end_session.clone() else {
            return sensitive(landing.as_bytes());
        };
        target
            .query_pairs_mut()
            .append_pair("post_logout_redirect_uri", &landing);
        if let Some(id) = id {
            target.query_pairs_mut().append_pair("id_token_hint", id);
        }
        sensitive(target.as_str().as_bytes())
    }

    fn start(&self, key: Option<String>, base: &str) -> Option<Response> {
        if key.as_deref().is_some_and(|k| !valid_hash(k)) {
            return None;
        }
        let s = &self.provider.settings;
        let expires = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()?
            .checked_add(s.challenge_timeout)?;
        let mut claims = json!({"aud":[AUDIENCE],"exp":expires.as_secs_f64()});
        if let Some(key) = key {
            claims["handler_state"] = key.into();
        } else {
            claims["ui"] = true.into();
        }
        let state = self.state.sign(claims);
        let mut url = self.provider.active.get()?.authorization.clone();
        let mut fields = url.query_pairs_mut();
        fields
            .append_pair("response_type", "code")
            .append_pair("client_id", &s.client_id)
            .append_pair("scope", &s.scopes.join(" "))
            .append_pair("redirect_uri", &format!("{base}{CALLBACK}"))
            .append_pair("state", &state);
        if let Some(domain) = &s.domain_hint {
            fields
                .append_pair("domain_hint", domain)
                .append_pair("prompt", "select_account");
        }
        let mut response = StatusCode::SEE_OTHER.into_response();
        if self.provider.oidc() {
            let nonce = URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>());
            fields.append_pair("nonce", &hash(&nonce));
            let seconds = s.challenge_timeout.as_millis().div_ceil(1000);
            response
                .headers_mut()
                .insert(header::SET_COOKIE, cookie(base, &nonce, seconds)?);
        }
        drop(fields);
        response
            .headers_mut()
            .insert(header::LOCATION, sensitive(url.as_str().as_bytes())?);
        Some(response)
    }

    async fn complete(
        &self,
        query: Callback,
        headers: &HeaderMap,
        base: &str,
        destinations: Destinations,
    ) -> Option<Response> {
        let claims = self
            .state
            .verified_claims(&query.state, SystemTime::now(), AUDIENCE)?;
        let key = match (claims.get("handler_state"), claims.get("ui")) {
            (Some(value), None) if destinations.client => {
                Some(value.as_str().filter(|k| valid_hash(k))?)
            }
            (None, Some(serde_json::Value::Bool(true))) if destinations.ui.is_some() => None,
            _ => return None,
        };
        if query.error.is_some() {
            if let Some(key) = key {
                self.results.publish(key, Err("Authorization was denied"));
            }
            return Some(Html(FAILURE_PAGE).into_response());
        }
        let exchange = async {
            let nonce = if self.provider.oidc() {
                Some(read_nonce(headers)?)
            } else {
                None
            };
            let code = query.code.filter(|v| !v.is_empty())?;
            self.provider
                .redeem(&code, &format!("{base}{CALLBACK}"), nonce.as_deref())
                .await
        };
        let deliver = async {
            let authorization = exchange.await;
            if let Some(key) = key {
                let result = match &authorization {
                    Some(auth) => self.provider.deliver(&auth.grant).await,
                    None => None,
                };
                let success = result.is_some();
                self.results.publish(key, result.ok_or(FAILED));
                if !success {
                    return None;
                }
            }
            let auth = authorization?;
            let mut response = if key.is_some() {
                Html(SUCCESS_PAGE).into_response()
            } else {
                axum::response::Redirect::to(&format!("{base}/ui/")).into_response()
            };
            // Never amend an already published poll, even when the UI issuance fails.
            if let Some(issue) = destinations.ui {
                let (session, expires) = self.provider.issue(&auth.grant).await?;
                let cookies = issue(
                    headers,
                    session.expose_secret(),
                    auth.id.as_deref(),
                    expires,
                )?;
                for cookie in cookies {
                    response.headers_mut().append(header::SET_COOKIE, cookie);
                }
            }
            Some(response)
        };
        tokio::select! {
            biased;
            _=self.results.stop.cancelled()=>Some((StatusCode::SERVICE_UNAVAILABLE,Html(FAILURE_PAGE)).into_response()),
            result=deliver=>result,
        }
    }
}

async fn protect(request: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let mut response = if request
        .extensions()
        .get::<PublicOrigin>()
        .and_then(public_base)
        .is_some()
    {
        next.run(request).await
    } else {
        StatusCode::BAD_REQUEST.into_response()
    };
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response.headers_mut().insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    response
}

fn cookie(base: &str, value: &str, seconds: u128) -> Option<HeaderValue> {
    let prefix = base
        .strip_prefix("https://")?
        .split_once('/')
        .map_or(String::new(), |(_, path)| format!("/{path}"));
    if prefix.contains(';') {
        return None;
    }
    sensitive(
        format!("{NONCE}={value}; Path={prefix}{CALLBACK}; Max-Age={seconds}; Secure; HttpOnly")
            .as_bytes(),
    )
}

fn read_nonce(headers: &HeaderMap) -> Option<String> {
    let mut cookies = headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|s| s.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .filter(|(name, _)| *name == NONCE);
    let (_, value) = cookies.next()?;
    (!value.is_empty() && cookies.next().is_none()).then(|| hash(value))
}

async fn initiate(
    State(login): State<Arc<BrowserLogin>>,
    Extension(origin): Extension<PublicOrigin>,
    Path(key): Path<String>,
) -> Response {
    login
        .start(Some(key), &origin.base)
        .unwrap_or_else(|| StatusCode::BAD_REQUEST.into_response())
}

#[derive(Deserialize)]
struct Callback {
    state: String,
    code: Option<String>,
    error: Option<String>,
}

async fn callback(
    State(login): State<Arc<BrowserLogin>>,
    Extension(origin): Extension<PublicOrigin>,
    Extension(destinations): Extension<Destinations>,
    headers: HeaderMap,
    query: Result<Query<Callback>, axum::extract::rejection::QueryRejection>,
) -> Response {
    let mut response = match query {
        Ok(Query(query)) => {
            login
                .complete(query, &headers, &origin.base, destinations)
                .await
        }
        Err(_) => None,
    }
    .unwrap_or_else(|| (StatusCode::BAD_REQUEST, Html(FAILURE_PAGE)).into_response());
    if login.provider.oidc()
        && let Some(clear) = cookie(&origin.base, "", 0)
    {
        response.headers_mut().append(header::SET_COOKIE, clear);
    }
    response
}

async fn token(
    State(login): State<Arc<BrowserLogin>>,
    Extension(origin): Extension<PublicOrigin>,
    method: Method,
    Path(id): Path<String>,
) -> Response {
    let Ok(id) = Uuid::parse_str(&id) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let key = hash(&id.to_string());
    if method == Method::DELETE {
        login
            .results
            .publish(&key, Err("Authentication has been finished by the client"));
        return StatusCode::OK.into_response();
    }
    Json(match login.results.poll(&key).await {
        Some(Ok(token)) => json!({"token":token.expose_secret()}),
        Some(Err(error)) => json!({"error":error}),
        None => json!({"nextUri":format!("{}/oauth2/token/{id}",origin.base)}),
    })
    .into_response()
}

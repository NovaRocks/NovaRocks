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

//! Login state, form login and logout of the 484 page. Credentials come only
//! from the configured UI mode and never become an SQL authentication attempt.

use crate::{
    config::{FormKind, LoginMode},
    routes::WebUi,
    session::{self, Sessions},
};
use axum::{
    Extension, Json, Router,
    body::Bytes,
    extract::{FromRequest, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{AppendHeaders, IntoResponse, Response},
    routing::{get, post},
};
use novarocks_access_control::AccessSubject;
use novarocks_http_access::{AccessLevel, HttpAccess, PublicOrigin};
use novarocks_http_security::PasswordFailure;
use novarocks_secret::SecretValue;
use serde::{Deserialize, Serialize};
use std::time::SystemTime;

/// Paths are relative to `/ui/auth`.
pub(crate) fn login_routes(access: HttpAccess, ui: WebUi) -> Router {
    let public = AccessLevel::Public;
    if ui.prepared.uses_oauth2() {
        return crate::oauth2::auth_routes(access, ui);
    }
    let mut router = access.route(Router::new(), "/info", public, get(info));
    if matches!(ui.prepared.mode, LoginMode::Form { .. }) {
        router = access.route(router, "/login", public, post(login));
        router = access.route(router, "/logout", public, get(logout));
    }
    router.with_state(ui)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AuthInfo {
    auth_type: &'static str,
    password_allowed: bool,
    authenticated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    username: Option<String>,
}

async fn info(
    State(ui): State<WebUi>,
    Extension(origin): Extension<PublicOrigin>,
    headers: HeaderMap,
) -> Response {
    let (auth_type, password_allowed) = match &ui.prepared.mode {
        LoginMode::OAuth2 => unreachable!("OAuth2 has its own authentication routes"),
        LoginMode::Fixed(_) => ("fixed", false),
        LoginMode::Form { kind, .. } => ("form", *kind == FormKind::Password && origin.secure),
    };
    let username = if ui.uses_jwt(&origin) {
        match ui.jwt_viewer(&headers).await {
            Ok(viewer) => Some(viewer.user),
            Err(response) => return response,
        }
    } else {
        ui.prepared.local_viewer(&headers).map(|viewer| viewer.user)
    };
    Json(AuthInfo {
        auth_type,
        password_allowed,
        authenticated: username.is_some(),
        username,
    })
    .into_response()
}

#[derive(Deserialize)]
struct LoginForm {
    username: Option<String>,
    password: Option<String>,
}

async fn login(
    State(ui): State<WebUi>,
    Extension(origin): Extension<PublicOrigin>,
    request: Request,
) -> Response {
    // Reject a secure JWT login before the form body can be read or limited.
    if ui.uses_jwt(&origin) {
        return match ui.jwt_viewer(request.headers()).await {
            Ok(_) => StatusCode::FORBIDDEN.into_response(),
            Err(response) => response,
        };
    }
    let headers = request.headers().clone();
    let body = match Bytes::from_request(request, &ui).await {
        Ok(body) => body,
        Err(error) => return error.into_response(),
    };
    let LoginMode::Form { kind, sessions } = &ui.prepared.mode else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if !is_json(&headers) {
        return StatusCode::UNSUPPORTED_MEDIA_TYPE.into_response();
    }
    // The decoder's message could repeat the submitted credentials.
    let Ok(form) = serde_json::from_slice::<LoginForm>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    match ui.verify(*kind, form, origin.secure).await {
        Ok(user) => signed_in(sessions, &headers, &user, origin.secure),
        Err(status) => status.into_response(),
    }
}

/// Parameters are allowed. A structured `+json` suffix is another type.
fn is_json(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<mime::Mime>().ok())
        .is_some_and(|value| value.essence_str() == mime::APPLICATION_JSON.essence_str())
}

fn signed_in(sessions: &Sessions, headers: &HeaderMap, user: &str, secure: bool) -> Response {
    let cookies = sessions.start(headers, user, secure, SystemTime::now());
    no_content(cookies)
}

async fn logout(
    State(ui): State<WebUi>,
    Extension(origin): Extension<PublicOrigin>,
    headers: HeaderMap,
) -> Response {
    if ui.uses_jwt(&origin)
        && let Err(response) = ui.jwt_viewer(&headers).await
    {
        return response;
    }
    no_content(session::clear(&headers, origin.secure))
}

fn no_content(cookies: Vec<HeaderValue>) -> Response {
    let cookies = cookies.into_iter().map(|value| (header::SET_COOKIE, value));
    (
        StatusCode::NO_CONTENT,
        AppendHeaders(cookies.collect::<Vec<_>>()),
    )
        .into_response()
}

impl WebUi {
    pub(crate) fn login_enabled(&self, secure: bool) -> bool {
        secure || self.authentication.allows_insecure_http()
    }

    /// Map the submitted name exactly once and return the session's user.
    async fn verify(
        &self,
        kind: FormKind,
        form: LoginForm,
        secure: bool,
    ) -> Result<String, StatusCode> {
        const DENIED: StatusCode = StatusCode::FORBIDDEN;
        let password = form
            .password
            .filter(|value| !value.is_empty())
            .map(SecretValue::new);
        let username = form
            .username
            .filter(|value| !value.is_empty())
            .ok_or(DENIED)?;
        if !self.login_enabled(secure) {
            return Err(DENIED);
        }
        let user = match (kind, secure, password) {
            (FormKind::Insecure, _, None) | (FormKind::Jwt, false, None) => {
                self.authentication.map_insecure_user(&username)
            }
            // Trino 484 keeps the asserted name on plaintext password forms.
            (FormKind::Password, false, None) => Some(username),
            (FormKind::Password, true, Some(password)) => self
                .authentication
                .password_user(&username, &password)
                .await
                .map_err(|failure| match failure {
                    PasswordFailure::Directory => {
                        tracing::warn!("Web UI login rejected because a directory did not answer");
                        DENIED
                    }
                    PasswordFailure::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
                })?,
            _ => None,
        };
        user.filter(|user| AccessSubject::new(user.as_str(), vec![]).is_ok())
            .ok_or(DENIED)
    }
}

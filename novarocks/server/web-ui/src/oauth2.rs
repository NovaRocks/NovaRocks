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

//! Browser login, replay before dispatch, and the two authenticated logout paths.
// Design: ADR-0432 (docs/adr/ADR-0432-serve-the-trino-web-ui-from-the-coordinator.md)
use crate::{
    routes::{DISABLED_PATH, WebUi, no_store, see_other},
    session::{self, oauth2},
};
use axum::{
    Extension, Json, Router,
    extract::{OriginalUri, State},
    http::{HeaderMap, HeaderValue, StatusCode, Uri, header},
    middleware::map_response,
    response::{Html, IntoResponse, Response},
    routing::get,
};
use novarocks_http_access::{AccessLevel, HttpAccess, PublicOrigin, WebUiViewer};
use novarocks_http_security::OAuth2UiAccess;
use serde_json::json;

pub(super) fn auth_routes(access: HttpAccess, ui: WebUi) -> Router {
    let router = access.route(Router::new(), "/info", AccessLevel::Public, get(info));
    access
        .route(router, "/logout", AccessLevel::Public, get(logout))
        .with_state(ui)
}

pub(super) fn page_routes(access: HttpAccess, router: Router<WebUi>) -> Router<WebUi> {
    let router = access.route(
        router,
        "/ui/logout",
        AccessLevel::Public,
        get(logout).layer(map_response(no_store)),
    );
    access.route(router, "/ui/logout/logout.html", AccessLevel::Public,
        get(|| async { Html("<!doctype html><html lang=en><title>Signed out</title><p>You have signed out of the NovaRocks Web UI.</p><a href=\"/ui/\">Sign in</a></html>") }))
}

pub(super) struct Session {
    pub viewer: WebUiViewer,
    pub stale: Vec<HeaderValue>,
    id: Option<String>,
}

fn append(mut response: Response, cookies: Vec<HeaderValue>) -> Response {
    for cookie in cookies {
        response.headers_mut().append(header::SET_COOKIE, cookie);
    }
    response
}

fn challenge() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, "Trino-Form-Login")],
    )
        .into_response()
}

impl WebUi {
    pub(super) async fn oauth_session(
        &self,
        origin: &PublicOrigin,
        uri: &Uri,
        headers: &HeaderMap,
        api: bool,
    ) -> Result<Session, Response> {
        if !origin.secure {
            return Err(if api {
                challenge()
            } else {
                see_other(origin, DISABLED_PATH)
            });
        }
        if !origin.base.starts_with("https://") {
            return Err(StatusCode::BAD_REQUEST.into_response());
        }
        if let Some(current) = oauth2::read(headers) {
            let result = self
                .authentication
                .oauth2_ui_access(&current.token)
                .await
                .ok_or_else(|| StatusCode::SERVICE_UNAVAILABLE.into_response())?;
            match result {
                OAuth2UiAccess::Viewer(viewer) => {
                    return Ok(Session {
                        viewer,
                        id: current.id,
                        stale: current.stale,
                    });
                }
                OAuth2UiAccess::Denied => return Err(StatusCode::UNAUTHORIZED.into_response()),
                OAuth2UiAccess::Renewed(credential, expires) => {
                    let cookies = oauth2::issue(
                        headers,
                        credential.expose_secret(),
                        current.id.as_deref(),
                        expires,
                    )
                    .ok_or_else(|| StatusCode::SERVICE_UNAVAILABLE.into_response())?;
                    let target = format!(
                        "{}{}",
                        origin.base,
                        uri.path_and_query()
                            .map_or(uri.path(), |value| value.as_str())
                    );
                    return Err(append(
                        (StatusCode::TEMPORARY_REDIRECT, [(header::LOCATION, target)])
                            .into_response(),
                        cookies,
                    ));
                }
                OAuth2UiAccess::Login => {}
            }
        }
        if api {
            return Err(challenge());
        }
        Err(self
            .authentication
            .oauth2_ui_login(origin)
            .unwrap_or_else(|| StatusCode::SERVICE_UNAVAILABLE.into_response()))
    }

    pub(super) async fn oauth_page(
        &self,
        origin: &PublicOrigin,
        uri: &Uri,
        headers: &HeaderMap,
        page: impl FnOnce() -> Response,
    ) -> Response {
        match self.oauth_session(origin, uri, headers, false).await {
            Ok(session) => append(page(), session.stale),
            Err(response) => response,
        }
    }
}

async fn info(
    State(ui): State<WebUi>,
    Extension(origin): Extension<PublicOrigin>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
) -> Result<Response, Response> {
    let session = ui.oauth_session(&origin, &uri, &headers, false).await?;
    let info = json!({"authType":"oauth2", "passwordAllowed":false,
        "authenticated":true,"username":session.viewer.user});
    Ok(append(Json(info).into_response(), session.stale))
}

async fn logout(
    State(ui): State<WebUi>,
    Extension(origin): Extension<PublicOrigin>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
) -> Result<Response, Response> {
    let session = ui.oauth_session(&origin, &uri, &headers, false).await?;
    let target = ui
        .authentication
        .oauth2_ui_logout(&origin, session.id.as_deref())
        .ok_or_else(|| StatusCode::SERVICE_UNAVAILABLE.into_response())?;
    let mut cookies = oauth2::clear(&headers);
    if uri.path() == "/ui/auth/logout" {
        cookies.extend(session::clear(&headers, true));
    }
    Ok(append(
        (
            StatusCode::SEE_OTHER,
            [
                (header::LOCATION, target),
                (
                    header::REFERRER_POLICY,
                    HeaderValue::from_static("no-referrer"),
                ),
            ],
        )
            .into_response(),
        cookies,
    ))
}

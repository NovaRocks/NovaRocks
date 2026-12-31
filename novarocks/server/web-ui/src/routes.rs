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

//! Composition of the page, static files, login and protected business routes.

use crate::{
    AssetTable, PreparedWebUi,
    access::QueryAuthorization,
    compression::{GZIP, VARY_BY_ENCODING, accepts_gzip, compress_json},
    config::LoginMode,
    login::login_routes,
};
use axum::{
    Extension, Router,
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, StatusCode, Uri, header},
    middleware::{from_fn, map_response},
    response::{IntoResponse, Redirect, Response},
    routing::{any, get},
};
use novarocks_access_control::UserGroups;
use novarocks_http_access::{
    AccessLevel, Authenticator, Challenges, HttpAccess, Method, PublicOrigin, WebUiViewer,
    WebUiViewers, unauthorized,
};
use novarocks_http_security::RoleAuthentication;
use std::sync::Arc;

pub(crate) const DISABLED_PATH: &str = "/ui/static/disabled.html";

#[derive(Clone)]
pub(crate) struct WebUi {
    pub(crate) prepared: Arc<PreparedWebUi>,
    pub(crate) authentication: Arc<RoleAuthentication>,
}

/// The routes of an enabled UI on one primary listener. Merge them before the
/// listener's fallback and [`HttpAccess::finish`].
///
/// `business` registers its handlers relative to `/ui/api` under
/// [`AccessLevel::WebUi`]. Unregistered paths below the login and business
/// prefixes answer 404 here and never reach the listener's fallback.
// Design: ADR-0432 (docs/adr/ADR-0432-serve-the-trino-web-ui-from-the-coordinator.md)
pub fn ui_routes(
    access: HttpAccess,
    prepared: Arc<PreparedWebUi>,
    authentication: Arc<RoleAuthentication>,
    groups: Arc<dyn UserGroups>,
    business: Router,
) -> Router {
    let authorization = QueryAuthorization {
        groups,
        policy: authentication.access_control(),
    };
    let ui = WebUi {
        prepared,
        authentication,
    };
    let viewers: Arc<dyn WebUiViewers> = Arc::new(ui.clone());
    let auth = login_routes(access, ui.clone())
        .fallback(not_found)
        .layer(map_response(no_store));
    let api = business
        .fallback(not_found)
        .layer(Extension(authorization))
        .layer(Extension(viewers))
        .layer(from_fn(compress_json))
        .layer(map_response(no_store));

    let mut pages = Router::new();
    for (path, methods) in [
        ("/", get(to_entry)),
        ("/ui", get(to_entry)),
        (AssetTable::ENTRY_PATH, get(entry)),
        ("/ui/assets/*path", get(asset)),
        ("/ui/static/*path", get(asset)),
    ] {
        pages = access.route(pages, path, AccessLevel::Public, methods);
    }
    if ui.prepared.uses_oauth2() {
        pages = crate::oauth2::page_routes(access, pages);
    }
    pages
        .with_state(ui)
        .nest_service("/ui/auth", auth)
        // One router decides about HEAD, after it has seen the whole answer.
        .nest("/ui/api", api)
        // Nesting leaves the bare prefix to the listener.
        .route("/ui/api/", any(not_found).layer(map_response(no_store)))
}

async fn not_found() -> StatusCode {
    StatusCode::NOT_FOUND
}

pub(crate) async fn no_store(response: Response) -> Response {
    with_cache_control(response, "no-store")
}

fn with_cache_control(mut response: Response, policy: &'static str) -> Response {
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static(policy));
    response
}

/// The public base keeps a prefix that a trusted proxy removed.
pub(crate) fn see_other(origin: &PublicOrigin, path: &str) -> Response {
    Redirect::to(&format!("{}{path}", origin.base)).into_response()
}

async fn to_entry(Extension(origin): Extension<PublicOrigin>) -> Response {
    see_other(&origin, AssetTable::ENTRY_PATH)
}

async fn entry(
    axum::extract::OriginalUri(uri): axum::extract::OriginalUri,
    State(ui): State<WebUi>,
    Extension(origin): Extension<PublicOrigin>,
    headers: HeaderMap,
) -> Response {
    if ui.prepared.uses_oauth2() {
        return no_store(
            ui.oauth_page(&origin, &uri, &headers, || {
                serve(&ui, &headers, AssetTable::ENTRY_PATH)
            })
            .await,
        )
        .await;
    }
    if ui.uses_jwt(&origin) {
        if let Err(response) = ui.jwt_viewer(&headers).await {
            return no_store(response).await;
        }
        return with_cache_control(serve(&ui, &headers, AssetTable::ENTRY_PATH), "no-cache");
    }
    let usable = matches!(ui.prepared.mode, LoginMode::Fixed(_))
        || ui.login_enabled(origin.secure)
        || ui.prepared.local_viewer(&headers).is_some();
    if !usable {
        return see_other(&origin, DISABLED_PATH);
    }
    with_cache_control(serve(&ui, &headers, AssetTable::ENTRY_PATH), "no-cache")
}

async fn asset(
    State(ui): State<WebUi>,
    Path(path): Path<String>,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    // The table holds decoded names. The matched prefix contains no escapes.
    let tree = if uri.path().starts_with("/ui/assets/") {
        "assets"
    } else {
        "static"
    };
    serve(&ui, &headers, &format!("/ui/{tree}/{path}"))
}

fn serve(ui: &WebUi, headers: &HeaderMap, public_path: &str) -> Response {
    let Some(asset) = ui.prepared.assets.get(public_path) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let gzip = asset.gzip.as_ref().filter(|_| accepts_gzip(headers));
    let media = [
        (header::CONTENT_TYPE, asset.media_type.clone()),
        (header::VARY, VARY_BY_ENCODING),
    ];
    match gzip {
        Some(body) => (media, [(header::CONTENT_ENCODING, GZIP)], body.clone()).into_response(),
        None => (media, asset.body.clone()).into_response(),
    }
}

impl WebUi {
    pub(crate) fn uses_jwt(&self, origin: &PublicOrigin) -> bool {
        origin.secure && self.prepared.requires_jwt()
    }

    pub(crate) async fn jwt_viewer(&self, headers: &HeaderMap) -> Result<WebUiViewer, Response> {
        match self.authentication.jwt_viewer(headers).await {
            Ok(Some(viewer)) => Ok(viewer),
            Ok(None) => Err(unauthorized(Challenges::for_methods(&[Method::Jwt], None))),
            Err(_) => Err(StatusCode::SERVICE_UNAVAILABLE.into_response()),
        }
    }
}

#[async_trait::async_trait]
impl WebUiViewers for WebUi {
    async fn viewer(
        &self,
        origin: &PublicOrigin,
        _method: &axum::http::Method,
        uri: &Uri,
        headers: &HeaderMap,
    ) -> Result<(WebUiViewer, Vec<HeaderValue>), Response> {
        if self.prepared.uses_oauth2() {
            let session = self.oauth_session(origin, uri, headers, true).await?;
            return Ok((session.viewer, session.stale));
        }
        if self.uses_jwt(origin) {
            return self
                .jwt_viewer(headers)
                .await
                .map(|viewer| (viewer, vec![]));
        }
        self.prepared
            .local_viewer(headers)
            .map(|viewer| (viewer, vec![]))
            .ok_or_else(|| {
                (
                    StatusCode::UNAUTHORIZED,
                    [(header::WWW_AUTHENTICATE, "Trino-Form-Login")],
                )
                    .into_response()
            })
    }
}

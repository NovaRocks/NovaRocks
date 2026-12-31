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

//! One UI composed like a primary listener, driven without a socket.

use axum::{
    Router,
    body::{Body, Bytes, to_bytes},
    http::{HeaderMap, Method, Request, StatusCode, header},
    response::Response,
};
use novarocks_access_control::UserGroups;
use novarocks_access_control_testkit::TestPolicy;
use novarocks_http_access::{ForwardedPolicy, HttpAccess, HttpRole, Method as AuthMethod};
use novarocks_http_security::{PreparedAuthentication, RoleAuthentication, config::*};
use novarocks_secret::SecretValue;
use novarocks_web_ui::{AssetTable, FormKind, PreparedWebUi, ui_routes};
use std::{fs, sync::Arc, time::Duration};
use tower::ServiceExt;

pub const INDEX: &[u8] = b"<html>entry</html>";
pub const DISABLED: &[u8] = b"<html>disabled</html>";
pub const SCRIPT: &[u8] = b"run()";
/// Repeats itself, so compression pays off.
pub const STYLE: &[u8] = &[b'x'; 4096];

pub fn assets() -> Arc<AssetTable> {
    let dir = tempfile::tempdir().unwrap();
    for (path, body) in [
        ("index.html", INDEX),
        ("assets/app one.js", SCRIPT),
        ("assets/app.css", STYLE),
        ("static/disabled.html", DISABLED),
    ] {
        let path = dir.path().join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, body).unwrap();
    }
    Arc::new(AssetTable::load(dir.path()).unwrap())
}

pub fn form(kind: FormKind, secret: &str) -> PreparedWebUi {
    let secret = SecretValue::new(secret.to_owned());
    PreparedWebUi::form(assets(), kind, Duration::from_secs(3600), Some(&secret))
}

pub fn authentication() -> AuthenticationConfig {
    AuthenticationConfig {
        https_methods: vec![AuthMethod::Insecure],
        allow_insecure_http: true,
        management_user: None,
        management_https: false,
        insecure_mapping: Mapping::Identity,
        password_mapping: Mapping::Identity,
        oauth2: None,
        jwt: None,
        passwords: vec![],
        groups: None,
    }
}

pub struct Ui {
    router: Router,
    role: Arc<RoleAuthentication>,
    pub policy: Arc<TestPolicy>,
}

pub struct Answer {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
}

impl Answer {
    pub fn header(&self, name: header::HeaderName) -> Option<&str> {
        self.headers.get(name).map(|value| value.to_str().unwrap())
    }

    pub fn json(&self) -> serde_json::Value {
        serde_json::from_slice(&self.body).unwrap()
    }

    /// The `Cookie` header a browser would send next.
    pub fn cookies(&self) -> String {
        self.headers
            .get_all(header::SET_COOKIE)
            .iter()
            .map(|cookie| cookie.to_str().unwrap().split(';').next().unwrap())
            .collect::<Vec<_>>()
            .join("; ")
    }
}

impl Ui {
    pub fn new(config: AuthenticationConfig, prepared: PreparedWebUi) -> Self {
        Self::with(config, prepared, None, |_| Router::new())
    }

    pub fn with(
        config: AuthenticationConfig,
        prepared: PreparedWebUi,
        groups: Option<Arc<dyn UserGroups>>,
        business: impl FnOnce(HttpAccess) -> Router,
    ) -> Self {
        let policy = Arc::new(TestPolicy::default());
        let authentication = PreparedAuthentication::prepare(config)
            .unwrap()
            .with_access_control(policy.clone());
        Self::assemble(authentication, prepared, groups, business, policy)
    }

    pub fn assemble(
        authentication: PreparedAuthentication,
        prepared: PreparedWebUi,
        groups: Option<Arc<dyn UserGroups>>,
        business: impl FnOnce(HttpAccess) -> Router,
        policy: Arc<TestPolicy>,
    ) -> Self {
        let role = authentication.start(1).unwrap();
        // The proxy headers stand in for the HTTPS listener.
        let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Accept);
        let callback = role.oauth2_routes(access, prepared.oauth2_cookies());
        let ui = ui_routes(
            access,
            Arc::new(prepared),
            role.clone(),
            groups.unwrap_or_else(|| Arc::new(authentication.clone())),
            business(access),
        );
        Self {
            router: access.finish(ui.merge(callback).fallback(|| async { "sql" })),
            role,
            policy,
        }
    }

    pub async fn respond(
        &self,
        method: Method,
        path: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> Response {
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header("host", "node.test:8080");
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let request = request.body(Body::from(body.to_owned())).unwrap();
        self.router.clone().oneshot(request).await.unwrap()
    }

    pub async fn send(
        &self,
        method: Method,
        path: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> Answer {
        let response = self.respond(method, path, headers, body).await;
        let (parts, body) = response.into_parts();
        Answer {
            status: parts.status,
            headers: parts.headers,
            body: to_bytes(body, usize::MAX).await.unwrap(),
        }
    }

    pub async fn get(&self, path: &str, headers: &[(&str, &str)]) -> Answer {
        self.send(Method::GET, path, headers, "").await
    }

    pub async fn login(&self, headers: &[(&str, &str)], body: serde_json::Value) -> Answer {
        let mut headers = headers.to_vec();
        headers.push(("content-type", "application/json"));
        self.send(Method::POST, "/ui/auth/login", &headers, &body.to_string())
            .await
    }

    pub async fn stop(self) {
        self.role.shutdown().await;
    }
}

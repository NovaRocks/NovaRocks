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

use axum::{
    Extension, Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
    routing::get,
};
use novarocks_http_access::{ForwardedPolicy, HttpAccess, HttpRole, PublicOrigin};
use tower::ServiceExt;

#[tokio::test]
async fn only_trusted_forwarding_changes_the_public_callback() {
    use ForwardedPolicy::{Accept, Ignore, Reject};
    for (policy, prefix, status, callback) in [
        (Reject, "/lake", StatusCode::NOT_ACCEPTABLE, None),
        (
            Ignore,
            "/lake",
            StatusCode::OK,
            Some("http://fe.test/oauth2/callback"),
        ),
        (
            Accept,
            "/lake/",
            StatusCode::OK,
            Some("https://sql.test:8443/lake/oauth2/callback"),
        ),
        (Accept, "//other.test", StatusCode::BAD_REQUEST, None),
    ] {
        let access = HttpAccess::primary(HttpRole::Coordinator, policy);
        let router = Router::new().route(
            "/oauth2/callback",
            get(|Extension(origin): Extension<PublicOrigin>| async move {
                format!("{}/oauth2/callback", origin.base)
            }),
        );
        let response = access
            .finish(router)
            .oneshot(
                Request::get("/oauth2/callback")
                    .header("Host", "fe.test")
                    .header("X-Forwarded-Host", "sql.test")
                    .header("X-Forwarded-Host", "gateway.test")
                    .header("X-Forwarded-Proto", "https, http")
                    .header("X-Forwarded-Port", "8443, 8080")
                    .header("X-Forwarded-Prefix", prefix)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), status);
        if let Some(expected) = callback {
            assert_eq!(
                to_bytes(response.into_body(), usize::MAX).await.unwrap(),
                expected
            );
        }
    }
}

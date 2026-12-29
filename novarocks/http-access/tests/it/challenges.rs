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
    body::Body,
    http::{HeaderMap, HeaderValue, Request, StatusCode, header},
    routing::get,
};
use novarocks_http_access::{
    AccessLevel, AuthenticationError, Authenticator, Challenges, ForwardedPolicy, HttpAccess,
    HttpRole, IdentityUse, Method, RequestIdentity,
};
use std::sync::Arc;
use tower::ServiceExt;

struct Reject(Challenges);

#[async_trait::async_trait]
impl Authenticator for Reject {
    fn access_control(&self) -> Arc<dyn novarocks_access_control::SystemAccessControl> {
        unreachable!("unauthenticated request")
    }

    async fn authenticate(
        &self,
        _: &HeaderMap,
        _: &novarocks_http_access::PublicOrigin,
        _: IdentityUse,
    ) -> Result<RequestIdentity, AuthenticationError> {
        Err(AuthenticationError::Unauthorized(self.0.clone()))
    }
}

#[tokio::test]
async fn rejection_preserves_the_order_of_distinct_challenges() {
    use Method::{Insecure, Jwt, OAuth2, Password};
    let oauth = r#"Bearer x_token_endpoint="https://provider/token", scope="openid email""#;
    let value = HeaderValue::from_static(oauth);
    let basic = "Basic realm=\"Trino\"";
    let bearer = "Bearer realm=\"Trino\", token_type=\"JWT\"";
    for (methods, expected) in [
        (vec![Insecure, Password, Jwt], vec![basic, bearer]),
        (vec![Jwt, Password, Insecure], vec![bearer, basic]),
        (vec![Jwt], vec![bearer]),
        (vec![Jwt, OAuth2, Jwt], vec![bearer, oauth]),
        (
            vec![OAuth2, Jwt, Password, OAuth2],
            vec![oauth, bearer, basic],
        ),
    ] {
        let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject);
        let auth: Arc<dyn Authenticator> =
            Arc::new(Reject(Challenges::for_methods(&methods, Some(&value))));
        let router = access.route(
            Router::new(),
            "/",
            AccessLevel::Statement,
            get(|| async { "unexpected" }),
        );
        let response = access
            .finish(router)
            .layer(Extension(auth))
            .oneshot(
                Request::get("/")
                    .header(header::HOST, "node.test")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            response
                .headers()
                .get_all(header::WWW_AUTHENTICATE)
                .iter()
                .collect::<Vec<_>>(),
            expected
        );
    }
}

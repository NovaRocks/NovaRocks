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

//! One exact development-only observation of a management response in flight.

use axum::Router;
use axum::body::{Body, Bytes, HttpBody};
use axum::extract::Request;
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::Response;
use novarocks_dev_controls::scope::{GrantHandle, ProcessBinding, SessionScope};
use tokio_stream::{self as stream, StreamExt};

pub const MANAGEMENT_RESPONSE_DOMAIN: &str = "management-response-write";
const BEARER_HEADER: &str = "x-novarocks-management-response";
const PADDING: &[u8] = &[b'\n'; 16 * 1024];
const PADDING_CHUNKS: usize = 2048;

#[derive(Clone)]
pub struct ManagementResponseObservation {
    process: ProcessBinding,
    grant: GrantHandle,
    bearer: HeaderValue,
}

impl ManagementResponseObservation {
    pub fn from_scope(scope: &SessionScope) -> Result<Option<Self>, String> {
        let grants = scope.grants_for(MANAGEMENT_RESPONSE_DOMAIN);
        let grant = match grants.as_slice() {
            [] => return Ok(None),
            [grant] => grant,
            _ => return Err("management response observation requires one exact grant".into()),
        };
        let parameters = grant
            .parameters()
            .as_object()
            .filter(|parameters| parameters.len() == 2)
            .ok_or("invalid management response observation grant")?;
        if parameters.get("action").and_then(serde_json::Value::as_str) != Some("pad-metrics") {
            return Err("invalid management response observation action".into());
        }
        let bearer = parameters
            .get("token")
            .and_then(serde_json::Value::as_str)
            .filter(|token| !token.is_empty())
            .and_then(|token| HeaderValue::from_str(token).ok())
            .ok_or("invalid management response observation bearer")?;
        Ok(Some(Self {
            process: scope.process(),
            grant: grant.clone(),
            bearer,
        }))
    }

    pub fn install(observation: Option<Self>, router: Router) -> Router {
        match observation {
            Some(observation) => {
                router.layer(middleware::from_fn(move |request: Request, next: Next| {
                    let observation = observation.clone();
                    async move { observation.observe(request, next).await }
                }))
            }
            None => router,
        }
    }

    async fn observe(self, request: Request, next: Next) -> Response {
        let mut bearer = request.headers().get_all(BEARER_HEADER).iter();
        let selected = request.method() == Method::GET
            && request
                .uri()
                .path_and_query()
                .is_some_and(|target| target.as_str() == "/metrics")
            && bearer.next() == Some(&self.bearer)
            && bearer.next().is_none();

        // The original route guard and renderer decide the response first. The
        // finite padding is pulled by the same HTTP connection as the metrics.
        let response = next.run(request).await;
        if !selected || response.status() != StatusCode::OK {
            return response;
        }
        let Some(length) = response.body().size_hint().exact() else {
            return response;
        };
        let Ok(mut claim) = self.grant.claim_once(self.process) else {
            return response;
        };
        let (mut parts, body) = response.into_parts();
        let length = length + (PADDING.len() * PADDING_CHUNKS) as u64;
        parts
            .headers
            .insert(header::CONTENT_LENGTH, HeaderValue::from(length));
        let padding = stream::iter(
            (0..PADDING_CHUNKS).map(|_| Ok::<_, axum::Error>(Bytes::from_static(PADDING))),
        );
        let response = Response::from_parts(
            parts,
            Body::from_stream(body.into_data_stream().chain(padding)),
        );
        if let Err(error) = claim.record_hit() {
            tracing::error!(%error, "record development management response observation");
        }
        response
    }
}

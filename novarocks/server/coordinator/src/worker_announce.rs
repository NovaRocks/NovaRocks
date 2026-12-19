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

use std::sync::Arc;

use axum::{
    Router,
    body::to_bytes,
    extract::Request,
    http::{HeaderMap, StatusCode, header},
    routing::post,
};
use novarocks_cluster_types::{RpcEndpoint, WorkerProcessId};
use novarocks_http_access::HttpAccess;
use novarocks_rpc_trust::{
    INTERNAL_ANNOUNCE_BEARER_HEADER, RpcTrust, is_unspecified_rpc_reference_host,
};

/// 253 ASCII DNS bytes, the colon separator, and up to five port digits.
const MAX_ENDPOINT_BYTES: usize = 259;

pub(crate) fn routes<F: Future<Output = Result<(), String>> + Send + 'static>(
    access: HttpAccess,
    trust: Arc<RpcTrust>,
    register: impl Fn(RpcEndpoint, WorkerProcessId) -> F + Clone + Send + Sync + 'static,
) -> Router {
    access.worker_announce_route(
        Router::new(),
        post(move |request: Request| async move {
            let Some(process_id) = authenticate(request.headers(), &trust) else {
                return StatusCode::UNAUTHORIZED;
            };
            if !has_plain_text_content_type(request.headers()) {
                return StatusCode::UNSUPPORTED_MEDIA_TYPE;
            }
            let Ok(body) = to_bytes(request.into_body(), MAX_ENDPOINT_BYTES).await else {
                return StatusCode::BAD_REQUEST;
            };
            let Some(endpoint) = parse_control_endpoint(&body) else {
                return StatusCode::BAD_REQUEST;
            };
            match register(endpoint, process_id).await {
                Ok(()) => StatusCode::NO_CONTENT,
                Err(error) => {
                    tracing::warn!(%error, "could not register worker announcement");
                    StatusCode::SERVICE_UNAVAILABLE
                }
            }
        }),
    )
}

fn authenticate(headers: &HeaderMap, trust: &RpcTrust) -> Option<WorkerProcessId> {
    let mut values = headers.get_all(INTERNAL_ANNOUNCE_BEARER_HEADER).iter();
    let token = values.next()?.to_str().ok()?;
    if values.next().is_some() {
        return None;
    }
    trust.verify_worker_announce_token(token).ok()
}

fn has_plain_text_content_type(headers: &HeaderMap) -> bool {
    let mut values = headers.get_all(header::CONTENT_TYPE).iter();
    let mime = values
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<mime::Mime>().ok());
    values.next().is_none() && mime.is_some_and(|value| value.essence_str() == "text/plain")
}

fn parse_control_endpoint(body: &[u8]) -> Option<RpcEndpoint> {
    let endpoint = std::str::from_utf8(body)
        .ok()?
        .parse::<RpcEndpoint>()
        .ok()?;
    (!is_unspecified_rpc_reference_host(endpoint.reference_host())).then_some(endpoint)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use novarocks_http_access::{ForwardedPolicy, HttpRole, WORKER_ANNOUNCE_PATH};
    use novarocks_rpc_trust::{
        DeploymentId, RpcCallerSubject, RpcProcessIdentity, RpcTransportMode, ValidatedSharedSecret,
    };
    use novarocks_secret::SecretValue;
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    use tower::ServiceExt;

    fn trust(deployment: &str) -> RpcTrust {
        RpcTrust::new(
            DeploymentId::parse(deployment).unwrap(),
            ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef"))
                .unwrap(),
            RpcCallerSubject::parse("announcement-test").unwrap(),
            RpcTransportMode::Disabled,
        )
    }

    fn request(body: Body) -> Request {
        Request::builder()
            .method("POST")
            .uri(WORKER_ANNOUNCE_PATH)
            .header(header::CONTENT_TYPE, "text/plain")
            .body(body)
            .unwrap()
    }

    fn with_token(mut request: Request, token: &str) -> Request {
        request
            .headers_mut()
            .append(INTERNAL_ANNOUNCE_BEARER_HEADER, token.parse().unwrap());
        request
    }

    #[tokio::test]
    async fn primary_routes_authenticate_before_reading_and_register_the_signed_announcer() {
        let membership = Arc::new(Mutex::new(Vec::new()));
        let register = {
            let membership = Arc::clone(&membership);
            move |endpoint, process| {
                let membership = membership.clone();
                async move {
                    membership.lock().unwrap().push((endpoint, process));
                    Ok(())
                }
            }
        };
        let coordinator = Arc::new(trust("registration-test"));
        let worker = trust("registration-test");
        let worker_id = novarocks_cluster_types::testkit::worker_process_id();
        worker
            .bind_process_identity(RpcProcessIdentity::Worker(worker_id))
            .unwrap();
        let token = worker.worker_announce_token().unwrap();

        let ignore = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Ignore);
        let app = ignore.finish(routes(ignore, Arc::clone(&coordinator), register.clone()));
        let polls = Arc::new(AtomicUsize::new(0));
        let unread = {
            let polls = Arc::clone(&polls);
            Body::from_stream(futures::stream::poll_fn(move |_| {
                polls.fetch_add(1, Ordering::Relaxed);
                std::task::Poll::<Option<Result<bytes::Bytes, std::io::Error>>>::Pending
            }))
        };
        let mut wrong_header = request(unread);
        wrong_header
            .headers_mut()
            .insert("X-Trino-Internal-Bearer", token.parse().unwrap());
        assert_eq!(
            app.clone().oneshot(wrong_header).await.unwrap().status(),
            401
        );
        assert_eq!(polls.load(Ordering::Relaxed), 0);

        let duplicate = with_token(with_token(request(Body::empty()), &token), &token);
        assert_eq!(app.clone().oneshot(duplicate).await.unwrap().status(), 401);
        let other_deployment = trust("another-deployment");
        other_deployment
            .bind_process_identity(RpcProcessIdentity::Worker(worker_id))
            .unwrap();
        let wrong_token = other_deployment.worker_announce_token().unwrap();
        let unauthorized = with_token(request(Body::from("worker:9081")), &wrong_token);
        assert_eq!(
            app.clone().oneshot(unauthorized).await.unwrap().status(),
            401
        );

        let reject = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject);
        let rejecting = reject.finish(routes(reject, Arc::clone(&coordinator), register.clone()));
        let forwarded = || {
            let mut request = with_token(request(Body::from("WORKER.example:9081")), &token);
            request
                .headers_mut()
                .insert("X-Forwarded-For", "192.0.2.8".parse().unwrap());
            request
        };
        assert_eq!(rejecting.oneshot(forwarded()).await.unwrap().status(), 406);
        assert!(membership.lock().unwrap().is_empty());

        let response = app.clone().oneshot(forwarded()).await.unwrap();
        assert_eq!(response.status(), 204);
        assert!(to_bytes(response.into_body(), 0).await.unwrap().is_empty());
        assert_eq!(
            *membership.lock().unwrap(),
            vec![("worker.example:9081".parse().unwrap(), worker_id)]
        );

        let too_long = Body::from_stream(futures::stream::iter([
            Ok::<_, std::io::Error>(bytes::Bytes::from(vec![b'a'; 200])),
            Ok(bytes::Bytes::from(vec![b'b'; 60])),
        ]));
        let over_limit = with_token(request(too_long), &token);
        assert_eq!(app.clone().oneshot(over_limit).await.unwrap().status(), 400);

        let mut wrong_media = with_token(request(Body::from("worker.example:9081")), &token);
        wrong_media
            .headers_mut()
            .insert(header::CONTENT_TYPE, "application/json".parse().unwrap());
        assert_eq!(app.oneshot(wrong_media).await.unwrap().status(), 415);

        for access in [HttpAccess::primary(
            HttpRole::Worker,
            ForwardedPolicy::Ignore,
        )] {
            let router = access.finish(routes(access, Arc::clone(&coordinator), register.clone()));
            let mut valid = forwarded();
            valid
                .headers_mut()
                .insert(header::HOST, "localhost".parse().unwrap());
            assert_eq!(router.oneshot(valid).await.unwrap().status(), 404);
        }
    }

    #[test]
    fn endpoint_admission_checks_wildcards_ports_and_boundaries() {
        for endpoint in [
            "0.0.0.0:9081",
            "[::]:9081",
            "[::ffff:0.0.0.0]:9081",
            "0:9081",
            "0x0:9081",
            "0-0-0-0.ip:9081",
            "worker:0",
            "worker:65536",
            "worker.example:9081\n",
            "%30:9081",
        ] {
            assert!(
                parse_control_endpoint(endpoint.as_bytes()).is_none(),
                "{endpoint}"
            );
        }
        let name = [
            "a".repeat(63),
            "b".repeat(63),
            "c".repeat(63),
            "d".repeat(61),
        ]
        .join(".");
        let longest = format!("{name}:65535");
        assert_eq!(longest.len(), MAX_ENDPOINT_BYTES);
        assert_eq!(
            parse_control_endpoint(longest.as_bytes())
                .unwrap()
                .to_string(),
            longest
        );
        assert!(parse_control_endpoint(b"[::1]:9081").is_some());
    }
}

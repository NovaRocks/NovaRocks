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

//! Inspect the private policy handoff. The shared transport sees neither
//! query objects nor response backings, only the attached callback contract.

use super::{ResponsePolicy, TrinoProtocolObservation, WRITE_TIMEOUT, observe_responses};
use axum::{Router, body::Body, http::Request, response::Response, routing::get};
use bytes::Bytes;
use futures::FutureExt;
use hyper::body::Body as HttpBody;
use std::{convert::Infallible, future::poll_fn, pin::Pin, sync::Arc};
use tower::ServiceExt;

#[tokio::test(start_paused = true)]
async fn a_response_retains_the_original_owner_until_shared_transport_flush() {
    let observation = TrinoProtocolObservation::new().unwrap();
    let router = observe_responses(
        Router::new().route("/", get(|| async { "ok" })),
        observation,
    );
    let mut response = router
        .oneshot(Request::get("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let policy = response
        .extensions_mut()
        .remove::<ResponsePolicy>()
        .unwrap();
    let writes = (policy.0)();
    let owner = Arc::new(());
    let weak = Arc::downgrade(&owner);
    crate::body::retain_until_flush(&mut response, owner);
    let mut body = writes.wrap(response).into_body();
    let frame = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(frame.data_ref().unwrap().as_ref(), b"ok");
    drop(body);
    assert!(weak.upgrade().is_some());
    writes.flushed();
    assert!(weak.upgrade().is_none());
    tokio::time::advance(WRITE_TIMEOUT).await;
    assert!(writes.expired().now_or_never().is_none());

    // A later response on this socket starts its own timeout on first poll.
    let pending = Body::from_stream(futures::stream::pending::<Result<Bytes, Infallible>>());
    let mut body = writes.wrap(Response::new(pending)).into_body();
    tokio::time::advance(WRITE_TIMEOUT).await;
    assert!(writes.expired().now_or_never().is_none());
    assert!(
        poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
            .now_or_never()
            .is_none()
    );
    tokio::time::advance(WRITE_TIMEOUT).await;
    assert!(writes.expired().now_or_never().is_some());
}

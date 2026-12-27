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

//! A real cache miss and an overlapping connection of the same identity.
use super::RpcChannelKey;
use crate::worker_test_support::test_worker_data_runtime;
use bytes::Bytes;
use hyper::body::Body;
use hyper::http::{Request, Response};
use novarocks_cluster_types::RpcEndpoint;
use novarocks_rpc_codec::rpc::RpcMethod;
use novarocks_rpc_transport::rpc_transport_admission::{RpcTransportAdmission, TransportClass};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
use tower::ServiceExt;

const WATCHDOG: Duration = Duration::from_secs(5);

fn admitted() -> (crate::WorkerDataRuntime, RpcTransportAdmission) {
    let admission = RpcTransportAdmission::new().unwrap();
    let runtime = test_worker_data_runtime()
        .with_transport_admission(admission.clone())
        .unwrap();
    (runtime, admission)
}

fn request(method: RpcMethod) -> Request<tonic::body::BoxBody> {
    Request::builder()
        .uri(method.contract().path)
        .body(tonic::body::empty_body())
        .unwrap()
}

async fn positions_returned(admission: &RpcTransportAdmission) {
    tokio::time::timeout(WATCHDOG, async {
        while admission.connections(TransportClass::Data) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("every admitted connection position must return");
}

#[tokio::test]
async fn production_channel_overlaps_old_dial_and_exits_after_last_alias() {
    let (runtime, admission) = admitted();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = RpcEndpoint::from_socket_addr(listener.local_addr().unwrap());
    let method = RpcMethod::DeliverExchangeUnit;
    let key = RpcChannelKey::new(
        Some(novarocks_cluster_types::testkit::worker_process_id()),
        endpoint,
        method,
    )
    .unwrap();
    let blocker = admission
        .try_dial(TransportClass::Data, Some(key.inline_identity().unwrap()))
        .unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let counted = accepted.clone();
    let peer = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        counted.fetch_add(1, Ordering::SeqCst);
        let mut connection = h2::server::handshake(socket).await.unwrap();
        let (request, mut response) = connection.accept().await.unwrap().unwrap();
        drop(request);
        let mut stream = response.send_response(Response::new(()), false).unwrap();
        stream
            .send_data(Bytes::from_static(b"production keyed DATA"), true)
            .unwrap();
        drop(stream);
        // Wait for the client to close after cache removal and the last
        // Channel drop. No abort or sleep stands in for that exit.
        assert!(connection.accept().await.is_none());
    });
    let channel = tokio::time::timeout(
        WATCHDOG,
        super::get_or_create_channel(&runtime, key.clone()),
    )
    .await
    .unwrap()
    .unwrap();
    let mut response = tokio::time::timeout(WATCHDOG, channel.clone().oneshot(request(method)))
        .await
        .unwrap()
        .unwrap();
    let frame = tokio::time::timeout(
        WATCHDOG,
        std::future::poll_fn(|cx| Pin::new(response.body_mut()).poll_frame(cx)),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    assert_eq!(
        frame.into_data().unwrap().as_ref(),
        b"production keyed DATA"
    );
    assert_eq!(accepted.load(Ordering::SeqCst), 1);
    assert!(admission.connections(TransportClass::Data) > 0);
    drop(response);
    assert_eq!(admission.connections(TransportClass::Data), 2);
    drop(blocker);
    drop(channel);
    tokio::time::timeout(WATCHDOG, peer)
        .await
        .expect("actual peer must exit naturally after the client channel closes")
        .unwrap();
    positions_returned(&admission).await;
    assert!(
        runtime
            .channels()
            .remove(key.inline_identity().unwrap())
            .is_none()
    );
}

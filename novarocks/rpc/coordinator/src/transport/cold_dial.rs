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

//! Real HTTP/2 bootstrap and cached channel reuse.
use super::*;
use futures::{FutureExt, StreamExt};
use novarocks_rpc_trust::RpcClientTransport;
use novarocks_rpc_trust::{
    DeploymentId, RpcCallerSubject, RpcTransportMode, RpcTrust, ValidatedSharedSecret,
};
use novarocks_secret::SecretValue;
use std::any::Any;
use std::convert::Infallible;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use tonic::codegen::{Service, http};
use tower::ServiceExt;

type TestError = Box<dyn std::error::Error + Send + Sync>;

// Same unstarted/empty-owner pattern as eager_tls_reconnect_tests. No Apply
// job/subscription is submitted and neither original reaper is started.
pub(super) fn original_runtime() -> WorkerCalls {
    let trust = RpcTrust::new(
        DeploymentId::parse("cold-dial-fa-test").unwrap(),
        ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef")).unwrap(),
        RpcCallerSubject::parse("fe@127.0.0.1:19040").unwrap(),
        RpcTransportMode::Disabled,
    );
    WorkerCalls::new_with_rpc_trust(
        tokio::runtime::Handle::current(),
        Arc::new(trust),
        RpcClientTransport::plaintext(),
        novarocks_rpc_codec::TransportBudget::DEFAULT,
    )
    .unwrap()
}

#[derive(Clone)]
struct H2Probe(Arc<AtomicUsize>);
impl tonic::server::NamedService for H2Probe {
    const NAME: &'static str = "cold.dial.Probe";
}
impl Service<http::Request<tonic::body::BoxBody>> for H2Probe {
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = Infallible;
    type Future = std::future::Ready<Result<Self::Response, Self::Error>>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, _: http::Request<tonic::body::BoxBody>) -> Self::Future {
        self.0.fetch_add(1, Ordering::SeqCst);
        let mut response = http::Response::new(tonic::body::empty_body());
        response
            .headers_mut()
            .insert("x-original-cold-peer", http::HeaderValue::from_static("h2"));
        std::future::ready(Ok(response))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_cold_handoff_bootstraps_endpoint_h2_and_reuses_exact_ready_generation() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = RpcEndpoint::from_socket_addr(listener.local_addr().unwrap());
    let runtime = original_runtime();
    let client = Client::for_endpoint(
        endpoint.clone(),
        RpcEndpointDomain::WorkerControl,
        novarocks_cluster_types::testkit::worker_process_id(),
        runtime.clone(),
    );
    let requests = Arc::new(AtomicUsize::new(0));
    let probe = H2Probe(Arc::clone(&requests));
    let (stop, stopped) = tokio::sync::oneshot::channel();
    // One accepted socket, then no further accepts and no EOF until shutdown.
    // Reuse the existing Tonic component peer/one-original-handle pattern; no
    // new runtime, unbounded peer task set or detached test task is created.
    let incoming =
        futures::stream::once(async move { listener.accept().await.map(|(socket, _)| socket) })
            .chain(futures::stream::pending::<
                Result<tokio::net::TcpStream, std::io::Error>,
            >());
    #[expect(
        clippy::disallowed_methods,
        reason = "This test joins its one HTTP/2 peer after bounded shutdown. See ADR-0218."
    )]
    let mut peer = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(probe)
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = stopped.await;
            })
            .await
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let operation = async {
        let method = RpcMethod::FetchCatalogManifestPage;
        let original = super::channel(&runtime, client.channel_key(method)?).await?;
        let cached = runtime
            .cached_channel(original.slot())
            .ok_or("same published cache row missing")?;
        if !original.same_generation_for_test(&cached) {
            return Err("Endpoint publication changed original generation".into());
        }
        let mut channel = original.channel().clone();
        let request = http::Request::builder()
            .method("POST")
            .uri("/cold.dial.Probe/Ping")
            .body(tonic::body::empty_body())?;
        let response = channel.ready().await?.call(request).await?;
        if response.version() != http::Version::HTTP_2
            || response.headers().get("x-original-cold-peer")
                != Some(&http::HeaderValue::from_static("h2"))
            || requests.load(Ordering::SeqCst) != 1
        {
            return Err("actual Endpoint did not complete the original H2 round trip".into());
        }
        drop(response);
        drop(channel);
        let ready = super::channel(&runtime, client.channel_key(method)?).await?;
        if !original.same_generation_for_test(&ready) {
            return Err("ready handoff changed generation".into());
        }
        drop(ready);
        Ok::<_, TestError>(())
    };
    let primary: Result<Result<(), TestError>, Box<dyn Any + Send>> =
        match tokio::time::timeout_at(deadline, AssertUnwindSafe(operation).catch_unwind()).await {
            Ok(primary) => primary,
            Err(error) => Ok(Err(Box::new(error))),
        };
    let close = runtime.close_rpc_outgoing();
    let stop_sent = stop.send(());
    // Borrow the same original JoinHandle into the one absolute deadline.
    // Timeout keeps it here; abort is followed by actual join, never detach.
    let (peer_exit, cleanup_timeout) = match tokio::time::timeout_at(deadline, &mut peer).await {
        Ok(exit) => (exit, None),
        Err(timeout) => {
            peer.abort();
            (peer.await, Some(timeout))
        }
    };
    let public_exit = runtime.drain_rpc_outgoing_until(deadline.into_std()).await;
    // Keep the exact primary, all cleanup causes and original empty role
    // owner together before inspecting success. A new assertion panic would
    // otherwise unwind and ordinarily drop those opaque original causes.
    struct ColdH2Failure {
        primary: Result<Result<(), TestError>, Box<dyn Any + Send>>,
        close: Result<(), String>,
        stop_sent: Result<(), ()>,
        peer_exit: Result<Result<(), tonic::transport::Error>, tokio::task::JoinError>,
        cleanup_timeout: Option<tokio::time::error::Elapsed>,
        public_exit: Result<(), String>,
        // In particular a failed public drain must not drop the original
        // runtime merely because this test is reporting another failure.
        _runtime: WorkerCalls,
    }
    let failure = ColdH2Failure {
        primary,
        close,
        stop_sent,
        peer_exit,
        cleanup_timeout,
        public_exit,
        _runtime: runtime,
    };
    // Borrow every result. Keep the same four success predicates and never
    // format or destructure away an arbitrary panic payload or JoinError.
    let operation_ok = matches!(&failure.primary, Ok(Ok(())));
    let close_stop_ok = failure.close.is_ok() && failure.stop_sent.is_ok();
    let peer_ok = failure.cleanup_timeout.is_none() && matches!(&failure.peer_exit, Ok(Ok(())));
    let public_exit_ok = failure.public_exit.is_ok();
    if operation_ok && close_stop_ok && peer_ok && public_exit_ok {
        return;
    }
    // The Rust test harness receives this whole concrete custody packet.
    // No replacement assert unwinds across the original opaque causes here.
    std::panic::panic_any(failure);
}

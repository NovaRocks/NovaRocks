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

//! Observe private connection exit reasons and dispatch boundaries. HTTP
//! status alone cannot distinguish network idle from service cancellation.
use super::*;
use axum::{
    Extension,
    routing::{get, post},
};
use futures::FutureExt;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::net::TcpListener;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

async fn sockets() -> (TcpStream, AcceptedSocket, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (server, peer) = listener.accept().await.unwrap();
    assert_eq!(client.local_addr().unwrap(), peer);
    (client, AcceptedSocket::new(server), peer)
}

fn options(max_idle_time: Duration) -> ListenerOptions {
    ListenerOptions {
        tls: None,
        max_idle_time,
    }
}

const REQUEST: &[u8] =
    b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 3\r\nConnection: close\r\n\r\na";

#[tokio::test]
async fn unread_body_does_not_keep_an_abandoned_authentication_alive() {
    let (mut client, server, peer) = sockets().await;
    let (_stop, stopped) = watch::channel(Stop::default());
    let began = Arc::new(Notify::new());
    let ready = began.clone();
    let router = Router::new().route(
        "/",
        post(
            move |Extension(facts): Extension<ConnectionFacts>, _body: Body| async move {
                assert_eq!(facts.peer, peer);
                assert!(!facts.tls);
                ready.notify_one();
                std::future::pending::<()>().await;
            },
        ),
    );
    let connection = tokio::spawn(serve_connection(
        server,
        peer,
        router,
        stopped,
        false,
        options(Duration::ZERO),
    ));
    client.write_all(REQUEST).await.unwrap();
    timeout(Duration::from_secs(3), began.notified())
        .await
        .unwrap();
    drop(client);
    let exit = timeout(Duration::from_secs(3), connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(exit, Exit::Interrupted);
}

#[tokio::test]
async fn idle_socket_cancels_authentication_before_body_read() {
    use novarocks_http_security::compute::ComputePool;

    let pool = Arc::new(ComputePool::new(1).unwrap());
    let (entered, started) = tokio::sync::oneshot::channel();
    let (release, held) = std::sync::mpsc::channel();
    let mut occupied = Box::pin(pool.run(move || {
        entered.send(()).unwrap();
        held.recv_timeout(Duration::from_secs(20)).unwrap();
    }));
    assert!(occupied.as_mut().now_or_never().is_none());
    timeout(Duration::from_secs(3), started)
        .await
        .unwrap()
        .unwrap();

    let (mut client, server, peer) = sockets().await;
    let (_stop, stopped) = watch::channel(Stop::default());
    let began = Arc::new(Notify::new());
    let ready = began.clone();
    let waiting = pool.clone();
    let computed = Arc::new(AtomicBool::new(false));
    let called = computed.clone();
    let router = Router::new()
        .route(
            "/",
            post(move |_body: Body| async move {
                ready.notify_one();
                waiting
                    .run(move || called.store(true, Ordering::Release))
                    .await
                    .unwrap();
            }),
        )
        .route("/ready", get(|| async { "ready" }));
    let connection = tokio::spawn(serve_connection(
        server,
        peer,
        router.clone(),
        stopped.clone(),
        false,
        options(Duration::from_secs(5)),
    ));
    client.write_all(REQUEST).await.unwrap();
    timeout(Duration::from_secs(3), began.notified())
        .await
        .unwrap();

    // Both connections share this single-thread runtime. An authentication
    // waiter must neither block a probe nor consume the incomplete SQL body.
    let (mut probe, server, peer) = sockets().await;
    let served = tokio::spawn(serve_connection(
        server,
        peer,
        router,
        stopped,
        false,
        options(Duration::ZERO),
    ));
    probe
        .write_all(b"GET /ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut response = String::new();
    timeout(Duration::from_secs(3), probe.read_to_string(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert!(response.starts_with("HTTP/1.1 200") && response.ends_with("ready"));
    assert_eq!(served.await.unwrap(), Exit::Finished);
    assert!(!connection.is_finished());

    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(6)).await;
    assert_eq!(connection.await.unwrap(), Exit::Idle);
    tokio::time::resume();
    release.send(()).unwrap();
    occupied.await.unwrap();
    assert_eq!(pool.run(|| 42).await, Ok(42));
    pool.shutdown().await;
    assert!(!computed.load(Ordering::Acquire));
}

#[tokio::test]
async fn socket_progress_resets_idle_and_zero_disables_only_network_idle() {
    for (idle, step, complete) in [
        (Duration::from_secs(10), Duration::from_secs(6), true),
        (Duration::from_secs(10), Duration::from_secs(11), false),
        (Duration::ZERO, Duration::from_secs(40), true),
    ] {
        let (mut client, server, peer) = sockets().await;
        let (_stop, stopped) = watch::channel(Stop::default());
        let invoked = Arc::new(AtomicBool::new(false));
        let called = invoked.clone();
        let (tx, mut progress) = tokio::sync::mpsc::unbounded_channel();
        let router = Router::new().route(
            "/",
            post(move |body: Body| async move {
                use futures::StreamExt;
                let mut stream = body.into_data_stream();
                let mut bytes = vec![];
                while let Some(chunk) = stream.next().await {
                    bytes.extend_from_slice(&chunk.unwrap());
                    tx.send(bytes.len()).unwrap();
                }
                assert_eq!(bytes, b"abc");
                called.store(true, Ordering::Release);
                "done"
            }),
        );
        let connection = tokio::spawn(serve_connection(
            server,
            peer,
            router,
            stopped,
            false,
            options(idle),
        ));
        client.write_all(REQUEST).await.unwrap();
        assert_eq!(
            timeout(Duration::from_secs(3), progress.recv())
                .await
                .unwrap(),
            Some(1)
        );
        tokio::time::pause();
        tokio::time::advance(step).await;
        tokio::time::resume();
        if complete {
            client.write_all(b"b").await.unwrap();
            assert_eq!(
                timeout(Duration::from_secs(3), progress.recv())
                    .await
                    .unwrap(),
                Some(2)
            );
            tokio::time::pause();
            tokio::time::advance(step).await;
            tokio::time::resume();
            client.write_all(b"c").await.unwrap();
            assert_eq!(
                timeout(Duration::from_secs(3), connection)
                    .await
                    .unwrap()
                    .unwrap(),
                Exit::Finished
            );
            let mut response = String::new();
            client.read_to_string(&mut response).await.unwrap();
            assert!(response.starts_with("HTTP/1.1 200") && response.ends_with("done"));
        } else {
            assert_eq!(
                timeout(Duration::from_secs(3), connection)
                    .await
                    .unwrap()
                    .unwrap(),
                Exit::Idle
            );
        }
        assert_eq!(invoked.load(Ordering::Acquire), complete);
    }
}

#[tokio::test]
async fn incomplete_headers_time_out_even_when_network_idle_is_disabled() {
    let (mut client, server, peer) = sockets().await;
    let (_stop, stopped) = watch::channel(Stop::default());
    let called = Arc::new(AtomicBool::new(false));
    let observed = called.clone();
    let router = Router::new().route(
        "/",
        get(move || async move {
            observed.store(true, Ordering::Release);
        }),
    );
    client.write_all(b"GET / HTTP/1.1\r\nHost:").await.unwrap();
    tokio::time::pause();
    let mut connection = Box::pin(serve_connection(
        server,
        peer,
        router,
        stopped,
        false,
        options(Duration::ZERO),
    ));
    assert!(connection.as_mut().now_or_never().is_none());
    tokio::time::advance(Duration::from_secs(29)).await;
    assert!(connection.as_mut().now_or_never().is_none());
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(connection.await, Exit::Interrupted);
    assert!(!called.load(Ordering::Acquire));
}

#[tokio::test]
async fn handshake_is_covered_by_the_original_socket_idle_timer() {
    use novarocks_http_security::tls::HttpTls;
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let pem = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        pem.path(),
        identity.cert.pem() + &identity.key_pair.serialize_pem(),
    )
    .unwrap();
    let tls = HttpTls::prepare(
        None,
        Some(pem.path().to_path_buf()),
        Duration::from_secs(60),
    )
    .unwrap();
    let (_client, server, peer) = sockets().await;
    let (_stop, stopped) = watch::channel(Stop::default());
    tokio::time::pause();
    let options = ListenerOptions {
        tls: Some(tls),
        max_idle_time: Duration::from_secs(1),
    };
    let mut connection = Box::pin(serve_connection(
        server,
        peer,
        Router::new(),
        stopped,
        false,
        options,
    ));
    assert!(connection.as_mut().now_or_never().is_none());
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(connection.await, Exit::Idle);
}

#[test]
fn transient_accept_failure_keeps_the_http_listener_retry_policy() {
    for code in [
        libc::ENOBUFS,
        libc::EPROTO,
        libc::ECONNRESET,
        libc::ECONNABORTED,
    ] {
        assert!(retryable(&io::Error::from_raw_os_error(code)));
    }
    assert!(!retryable(&io::Error::from_raw_os_error(libc::EBADF)));
}

/// Stand-in for the SQL write policy. The protocol's body polling and
/// deadline tests live with Trino, but only a socket exercises these callbacks.
struct TestWrites {
    streaming: bool,
    pending: AtomicBool,
    flushed: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait::async_trait]
impl ResponseWrites for TestWrites {
    fn wrap(&self, response: Response) -> Response {
        assert!(!self.pending.swap(true, Ordering::AcqRel));
        response
    }

    fn flushed(&self) {
        if !self.streaming && self.pending.swap(false, Ordering::AcqRel) {
            self.flushed.fetch_add(1, Ordering::Release);
        }
    }

    fn interrupted(&self) {}

    async fn expired(&self) {
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if self.pending.load(Ordering::Acquire) {
                return;
            }
        }
    }
}

fn policy(streaming: bool, flushed: Arc<std::sync::atomic::AtomicUsize>) -> ResponsePolicy {
    ResponsePolicy(Arc::new(move || {
        Box::new(TestWrites {
            streaming,
            pending: AtomicBool::new(false),
            flushed: flushed.clone(),
        })
    }))
}

#[tokio::test]
async fn blocked_tcp_write_exits_without_waiting_for_another_body_poll() {
    static CHUNK: [u8; 32768] = [b'x'; 32768];
    let router = Router::new().route(
        "/",
        get(|| async {
            let chunk = axum::body::Bytes::from_static(&CHUNK);
            (
                Extension(policy(true, Arc::default())),
                Body::from_stream(futures::stream::repeat(Ok::<_, std::convert::Infallible>(
                    chunk,
                ))),
            )
        }),
    );
    let (mut client, server, peer) = sockets().await;
    let (_stop, stopped) = watch::channel(Stop::default());
    let connection = tokio::spawn(serve_connection(
        server,
        peer,
        router,
        stopped,
        false,
        options(Duration::ZERO),
    ));
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    // Leave the real TCP send window full. Only the independent write
    // deadline can close this connection while network idle is disabled.
    let exit = timeout(Duration::from_secs(3), connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(exit, Exit::ResponseTimeout);
}

#[tokio::test]
async fn pending_result_poll_can_deliver_the_drain_decision_but_cannot_keep_the_connection_alive() {
    let (mut client, server, peer) = sockets().await;
    let (stop, stopped) = watch::channel(Stop::default());
    let started = Arc::new(Notify::new());
    let decision = Arc::new(Notify::new());
    let ready = started.clone();
    let outcome = decision.clone();
    let router = Router::new().route(
        "/",
        get(move |request: axum::extract::Request| async move {
            super::result_poll_marker(&request).store(true, Ordering::Release);
            ready.notify_one();
            outcome.notified().await;
            "original deadline"
        }),
    );
    let connection = tokio::spawn(serve_connection(
        server,
        peer,
        router,
        stopped,
        false,
        options(Duration::ZERO),
    ));
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    timeout(Duration::from_secs(3), started.notified())
        .await
        .unwrap();
    tokio::time::pause();
    stop.send(Stop {
        closing: false,
        write_deadline: Some(Instant::now()),
    })
    .unwrap();
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    tokio::time::resume();
    decision.notify_one();
    let mut response = String::new();
    timeout(Duration::from_secs(3), client.read_to_string(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert!(response.starts_with("HTTP/1.1 200") && response.ends_with("original deadline"));
    assert_eq!(connection.await.unwrap(), Exit::Finished);
}

#[tokio::test]
async fn listener_shutdown_closes_partial_upload_and_joins_actual_exit() {
    let invoked = Arc::new(AtomicBool::new(false));
    let called = invoked.clone();
    let began = Arc::new(Notify::new());
    let ready = began.clone();
    let router = Router::new().route(
        "/",
        post(move |body: Body| async move {
            ready.notify_one();
            if axum::body::to_bytes(body, 3).await.is_ok() {
                called.store(true, Ordering::Release);
            }
        }),
    );
    let (mut client, server, peer) = sockets().await;
    let (stop, stopped) = watch::channel(Stop::default());
    let connection = tokio::spawn(serve_connection(
        server,
        peer,
        router,
        stopped,
        false,
        options(Duration::ZERO),
    ));
    client.write_all(REQUEST).await.unwrap();
    timeout(Duration::from_secs(3), began.notified())
        .await
        .unwrap();
    stop.send(Stop {
        closing: true,
        write_deadline: Some(Instant::now() + Duration::from_millis(100)),
    })
    .unwrap();
    let exit = timeout(Duration::from_secs(3), connection)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(exit, Exit::Finished | Exit::WriteDeadline),
        "{exit:?}"
    );
    assert!(!invoked.load(Ordering::Acquire));
}

#[tokio::test]
async fn successful_flush_does_not_close_a_later_idle_keepalive() {
    let flushed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let writes = policy(false, flushed.clone());
    let router = Router::new().route("/", get(move || async move { (Extension(writes), "ok") }));
    let (mut client, server, peer) = sockets().await;
    let (stop, stopped) = watch::channel(Stop::default());
    let connection = tokio::spawn(serve_connection(
        server,
        peer,
        router,
        stopped,
        false,
        options(Duration::ZERO),
    ));
    for completed in 1..=2 {
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let response = timeout(Duration::from_secs(3), async {
            let mut response = Vec::new();
            while !response.ends_with(b"\r\n\r\nok") {
                response.push(client.read_u8().await.unwrap());
            }
            response
        })
        .await
        .unwrap();
        assert!(response.starts_with(b"HTTP/1.1 200"));
        assert_eq!(flushed.load(Ordering::Acquire), completed);
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(!connection.is_finished());
    }
    stop.send_modify(|state| state.closing = true);
    let exit = timeout(Duration::from_secs(3), connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(exit, Exit::Finished);
}

// Only the real socket exposes the race between GET completion and write expiry.
#[tokio::test]
async fn pending_get_can_write_its_cancellation_at_the_original_drain_deadline() {
    check_pending_get_at_drain_deadline(true, Some("cancelled")).await;
    check_pending_get_at_drain_deadline(true, Some("original page")).await;
}

#[tokio::test]
async fn unfinished_statistics_interrupt_the_connection_without_a_substitute_page() {
    check_pending_get_at_drain_deadline(true, None).await;
}

#[tokio::test]
async fn unmarked_get_stops_at_the_original_drain_deadline() {
    check_pending_get_at_drain_deadline(false, None).await;
}

async fn check_pending_get_at_drain_deadline(result_poll: bool, page: Option<&'static str>) {
    let (mut client, server, peer) = sockets().await;
    let (stop, stopped) = watch::channel(Stop::default());
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let entered = started.clone();
    let held = release.clone();
    let router = Router::new().route(
        "/",
        get(move |request: axum::extract::Request| async move {
            if result_poll {
                result_poll_marker(&request).store(true, Ordering::Release);
            }
            entered.notify_one();
            held.notified().await;
            let mut response = Response::new(Body::from(page.unwrap_or_default()));
            if page.is_none() {
                response.extensions_mut().insert(InterruptConnection);
            }
            response
        }),
    );
    let connection = tokio::spawn(serve_connection(
        server,
        peer,
        router,
        stopped,
        false,
        options(Duration::ZERO),
    ));
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    started.notified().await;
    stop.send(Stop {
        closing: false,
        write_deadline: Some(Instant::now()),
    })
    .unwrap();
    if !result_poll {
        let exit = timeout(Duration::from_secs(3), connection)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(exit, Exit::WriteDeadline);
        return;
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(1)).await;
    tokio::time::resume();
    release.notify_one();
    let mut response = Vec::new();
    timeout(Duration::from_secs(3), client.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    if let Some(page) = page {
        assert!(response.starts_with(b"HTTP/1.1 200"));
        assert!(response.ends_with(page.as_bytes()));
        assert_eq!(connection.await.unwrap(), Exit::Finished);
    } else {
        assert!(
            response.is_empty(),
            "interruption wrote HTTP bytes: {response:?}"
        );
        assert_eq!(connection.await.unwrap(), Exit::Interrupted);
    }
}

#[tokio::test]
async fn interrupted_result_poll_closes_without_sending_a_status_or_partial_page() {
    let (mut client, server, peer) = sockets().await;
    let (_stop, stopped) = watch::channel(Stop::default());
    let router = Router::new().route(
        "/",
        get(|request: axum::extract::Request| async move {
            result_poll_marker(&request).store(true, Ordering::Release);
            let mut response = Response::new(Body::empty());
            response.extensions_mut().insert(InterruptConnection);
            response
        }),
    );
    let connection = tokio::spawn(serve_connection(
        server,
        peer,
        router,
        stopped,
        false,
        options(Duration::ZERO),
    ));
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut response = Vec::new();
    timeout(Duration::from_secs(3), client.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert!(response.is_empty());
    assert_eq!(connection.await.unwrap(), Exit::Interrupted);
}

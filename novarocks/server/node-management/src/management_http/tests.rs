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

//! Observes the management listener socket and worker ownership through physical exit.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;

use super::{ManagementWork, MetricsHttpServer, RoleMetricsRenderer};
use novarocks_http_access::{ForwardedPolicy, HttpAccess, HttpRole};

struct StaticMetrics;

impl RoleMetricsRenderer for StaticMetrics {
    fn gather_metrics(&self) -> Result<Vec<prometheus::proto::MetricFamily>, String> {
        use prometheus::core::Collector;
        let gauge = prometheus::IntGauge::new("role_metric", "Role-local metric").unwrap();
        gauge.set(1);
        Ok(gauge.collect())
    }
}

#[test]
fn listener_reads_only_the_role_renderer() {
    let server = test_listener().expect("start listener");
    let mut stream = TcpStream::connect(server.bound_addr()).expect("connect listener");
    stream
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nX-Trino-User: observer\r\nConnection: close\r\n\r\n")
        .expect("write metrics request");
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .expect("read metrics response");
    assert!(
        response.starts_with("HTTP/1.1 200"),
        "response: {response:?}"
    );
    assert!(response.contains("role_metric 1"));
    server.stop().expect("stop listener");
}

#[test]
fn stopping_preserves_an_unreported_worker_failure() {
    let mut server = test_listener().unwrap();
    let (failure, received) = std::sync::mpsc::channel();
    server.failure_rx = received;
    assert!(server.poll_failure().unwrap().is_none());
    server.begin_stop(std::time::Duration::ZERO);
    failure.send("late management failure".to_owned()).unwrap();
    assert_eq!(server.stop().unwrap_err(), "late management failure");
}

#[test]
fn one_shutdown_deadline_closes_a_partially_written_management_response() {
    use axum::body::{Body, Bytes};
    use axum::routing::get;
    use futures::StreamExt;
    use std::convert::Infallible;
    use std::net::TcpListener;
    use std::time::{Duration, Instant};

    let response = get(|| async {
        let first = futures::stream::once(async {
            Ok::<_, Infallible>(Bytes::from_static(b"body-started"))
        });
        Body::from_stream(first.chain(futures::stream::pending()))
    });
    let policy = HttpAccess::primary(HttpRole::Worker, ForwardedPolicy::Reject);
    let routes = policy.finish(policy.route(
        axum::Router::new().route("/livez", get(|| async { "live" })),
        "/metrics",
        novarocks_http_access::AccessLevel::ManagementRead,
        response,
    ));
    let (request, stop) = crate::role_stop::role_stop_channel();
    let work = ManagementWork::default().with_role_stop(stop, || Duration::from_millis(100));
    let server = MetricsHttpServer::start_router_with_work(
        "management-drain-test",
        "127.0.0.1:0".parse().unwrap(),
        authenticated(routes),
        work,
    )
    .unwrap();
    let address = server.bound_addr();
    let mut connection = TcpStream::connect(address).unwrap();
    connection
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    connection
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nX-Trino-User: observer\r\n\r\n")
        .unwrap();
    let mut started = Vec::new();
    while !started.ends_with(b"body-started") {
        let mut byte = [0];
        connection.read_exact(&mut byte).unwrap();
        started.push(byte[0]);
    }
    assert!(started.starts_with(b"HTTP/1.1 200"));
    let shutdown = Instant::now();
    request.request();
    let mut tail = Vec::new();
    match connection.read_to_end(&mut tail) {
        Ok(_) => (),
        Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset),
    }
    assert!(!tail.ends_with(b"0\r\n\r\n"), "old response completed");

    let mut probe = TcpStream::connect(address).unwrap();
    probe
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    probe
        .write_all(b"GET /livez HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut live = String::new();
    probe.read_to_string(&mut live).unwrap();
    assert!(live.starts_with("HTTP/1.1 200") && live.ends_with("live"));

    server.begin_stop(Duration::from_secs(5));
    server.stop().unwrap();
    assert!(
        shutdown.elapsed() < Duration::from_secs(2),
        "a later stop extended the original budget"
    );
    let rebound = TcpListener::bind(address).unwrap();
    drop(rebound);
}

#[cfg(novarocks_dev_controls)]
#[tokio::test(start_paused = true)]
async fn descriptor_exhaustion_only_pauses_accept_and_shutdown_interrupts_backoff() {
    use novarocks_transport_io::accept::testkit::{drive_io, exhausted};
    use std::sync::atomic::Ordering;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::watch;
    use tokio::time::{Duration, Instant, advance};

    async fn request(mut socket: TcpStream) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        socket
            .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut response = String::new();
        socket.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.ends_with("ready"));
    }
    for recover in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let first = TcpStream::connect(address).await.unwrap();
        let (listener, attempts) = exhausted(listener, 66);
        let (stop, shutdown) = watch::channel(super::transport::Stop::default());
        let serving = tokio::spawn(super::transport::serve(
            listener,
            axum::Router::new().route("/", axum::routing::get(|| async { "ready" })),
            shutdown,
            Default::default(),
        ));
        drive_io(request(first)).await;
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        if recover {
            let second = drive_io(TcpStream::connect(address)).await.unwrap();
            for expected in 1..=66 {
                advance(Duration::from_millis(99)).await;
                tokio::task::yield_now().await;
                assert_eq!(attempts.load(Ordering::SeqCst), expected);
                advance(Duration::from_millis(1)).await;
                tokio::task::yield_now().await;
            }
            drive_io(request(second)).await;
        }
        let now = Instant::now();
        stop.send(super::transport::Stop {
            closing: true,
            ..Default::default()
        })
        .unwrap();
        drive_io(serving).await.unwrap().unwrap();
        assert_eq!(Instant::now(), now);
        TcpListener::bind(address).await.unwrap();
    }
}
#[cfg(novarocks_dev_controls)]
#[tokio::test(start_paused = true)]
async fn ordinary_accept_error_retains_listener_policy() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listener = novarocks_transport_io::accept::testkit::broken(listener);
    let (_stop, shutdown) = tokio::sync::watch::channel(super::transport::Stop::default());
    let error = super::transport::serve(
        listener,
        axum::Router::new().route("/", axum::routing::get(|| async { "ready" })),
        shutdown,
        Default::default(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
}

fn authenticated(router: axum::Router) -> axum::Router {
    let auth: Arc<dyn novarocks_http_access::Authenticator> =
        super::listeners::test_authentication().start(1).unwrap();
    router.layer(axum::Extension(auth))
}

fn test_listener() -> Result<MetricsHttpServer, String> {
    let work = ManagementWork::default();
    let router = MetricsHttpServer::metrics_router(
        HttpAccess::primary(HttpRole::Worker, ForwardedPolicy::Reject),
        Arc::new(StaticMetrics),
        axum::Router::new(),
        work.clone(),
    );
    MetricsHttpServer::start_router_with_work(
        "management-test",
        "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        authenticated(router),
        work,
    )
}

#[test]
fn primary_start_failure_closes_every_listener_before_returning() {
    use super::{PrimaryHttpServers, test_http};
    use novarocks_http_security::tls::HttpTls;
    use std::{net::TcpListener, time::Duration};
    let dir = tempfile::tempdir().unwrap();
    let pem = dir.path().join("identity.pem");
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    std::fs::write(&pem, cert.cert.pem() + &cert.key_pair.serialize_pem()).unwrap();
    for blocked in [1, 2] {
        let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
        let used = occupied.local_addr().unwrap().port();
        let free = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = free.local_addr().unwrap();
        let mut cfg = test_http(if blocked == 1 { used } else { addr.port() });
        cfg.https_port = Some(if blocked == 2 { used } else { addr.port() });
        cfg.tls = Some(HttpTls::prepare(None, Some(pem.clone()), Duration::ZERO).unwrap());
        drop(free);
        let mut attempted = 0;
        let start = PrimaryHttpServers::start(&cfg, |_| {
            attempted += 1;
            (axum::Router::new(), ManagementWork::default())
        });
        assert!(start.is_err());
        assert_eq!(attempted, blocked);
        TcpListener::bind(addr).unwrap();
    }
}

#[tokio::test]
async fn both_primary_listeners_share_one_authorization_service() {
    use super::{PrimaryHttpServers, test_http};
    use axum::{Extension, Router, routing::get};
    use novarocks_http_access::Authenticator;
    use novarocks_http_security::{outbound::client_tls, tls::HttpTls};
    use std::time::Duration;
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

    async fn request(mut stream: impl AsyncRead + AsyncWrite + Unpin) {
        stream
            .write_all(b"GET /check HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    }

    let dir = tempfile::tempdir().unwrap();
    let pem = dir.path().join("identity.pem");
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    std::fs::write(&pem, cert.cert.pem() + &cert.key_pair.serialize_pem()).unwrap();
    let mut cfg = test_http(0);
    cfg.https_port = Some(0);
    cfg.tls = Some(HttpTls::prepare(None, Some(pem.clone()), Duration::ZERO).unwrap());
    let (send, mut seen) = tokio::sync::mpsc::unbounded_channel();
    let servers = PrimaryHttpServers::start(&cfg, |_| {
        let send = send.clone();
        let check = get(
            move |Extension(auth): Extension<Arc<dyn Authenticator>>| async move {
                send.send(auth.access_control()).unwrap();
            },
        );
        (
            Router::new().route("/check", check),
            ManagementWork::default(),
        )
    })
    .unwrap();

    tokio::time::timeout(Duration::from_secs(10), async {
        let connect = |secure| {
            tokio::net::TcpStream::connect((
                std::net::Ipv4Addr::LOCALHOST,
                servers.advertised(secure).1,
            ))
        };
        request(connect(false).await.unwrap()).await;
        let tls = tokio_rustls::TlsConnector::from(Arc::new(client_tls(Some(&pem), None).unwrap()));
        request(
            tls.connect(
                "localhost".try_into().unwrap(),
                connect(true).await.unwrap(),
            )
            .await
            .unwrap(),
        )
        .await;
        let first = seen.recv().await.unwrap();
        let second = seen.recv().await.unwrap();
        assert!(Arc::ptr_eq(&first, &second));
    })
    .await
    .unwrap();
    servers.stop().unwrap();
}

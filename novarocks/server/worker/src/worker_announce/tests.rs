// SPDX-License-Identifier: Apache-2.0

//! Observe destination instance starts, request deadlines and lookup ownership
//! through the private send and DNS inputs of the real supervisor.

use super::*;
use std::sync::{Mutex, atomic::AtomicUsize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn worker_trust() -> (Arc<RpcTrust>, novarocks_cluster_types::WorkerProcessId) {
    use novarocks_rpc_trust::{
        DeploymentId, RpcCallerSubject, RpcProcessIdentity, RpcTransportMode, ValidatedSharedSecret,
    };
    use novarocks_secret::SecretValue;

    let trust = RpcTrust::new(
        DeploymentId::parse("announce-client-test").unwrap(),
        ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef")).unwrap(),
        RpcCallerSubject::parse("test-worker").unwrap(),
        RpcTransportMode::Disabled,
    );
    let worker = novarocks_cluster_types::testkit::worker_process_id();
    trust
        .bind_process_identity(RpcProcessIdentity::Worker(worker))
        .unwrap();

    (Arc::new(trust), worker)
}

fn url() -> Url {
    "http://held.example/announce".parse().unwrap()
}

fn start<F>(
    config: WorkerAnnounceConfig,
    launch: impl Fn(Arc<AnnounceDestination>, Instant, CancellationToken) -> F + Send + Sync + 'static,
) -> WorkerAnnounceSupervisor
where
    F: Future<Output = ()> + Send + 'static,
{
    WorkerAnnounceSupervisor::start_with(
        config,
        CoordinationExecutor::for_test(tokio::runtime::Handle::current()),
        #[cfg(novarocks_dev_controls)]
        false,
        launch,
    )
}

async fn shutdown(mut worker: WorkerAnnounceSupervisor) {
    worker.request_stop();
    let stopped = tokio::task::spawn_blocking(move || {
        worker.shutdown_before(Some(std::time::Instant::now() + DEADLINE))
    })
    .await
    .unwrap();
    assert_eq!(stopped, Some(Ok(())));
}

#[tokio::test(start_paused = true)]
async fn tick_cancels_the_request_at_four_seconds_and_keeps_the_five_second_phase() {
    let origin = Instant::now();
    let config = WorkerAnnounceConfig::prepare(&[url()]).unwrap();
    let (sent, mut sends) = mpsc::unbounded_channel();
    let (reported, mut reports) = mpsc::unbounded_channel();
    let worker = start(config, move |destination, first_tick, stop| {
        let sent = sent.clone();
        let reported = reported.clone();
        let mut first = true;
        async move {
            run_ticks(
                first_tick,
                &stop,
                #[cfg(novarocks_dev_controls)]
                None,
                || destination.resolver.is_busy(),
                || {
                    sent.send(Instant::now() - origin).unwrap();
                    let hangs = std::mem::replace(&mut first, false);
                    async move {
                        if hangs {
                            std::future::pending().await
                        } else {
                            Ok(StatusCode::NO_CONTENT)
                        }
                    }
                },
                |result| reported.send((Instant::now() - origin, result)).unwrap(),
            )
            .await;
        }
    });
    worker.publish_ready();
    assert_eq!(sends.recv().await, Some(Duration::ZERO));
    assert_eq!(
        reports.recv().await,
        Some((DEADLINE, Err(TickFailure::Deadline)))
    );
    assert_eq!(sends.recv().await, Some(PERIOD));
    assert_eq!(
        reports.recv().await,
        Some((PERIOD, Ok(StatusCode::NO_CONTENT)))
    );
    assert_eq!(sends.recv().await, Some(PERIOD * 2));
    shutdown(worker).await;
}

#[tokio::test]
async fn announcement_uses_the_bare_bound_token_and_never_follows_redirects() {
    let (trust, worker) = worker_trust();
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let other = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = format!(
        "http://{}/analytics/novarocks/v1/announce",
        origin.local_addr().unwrap()
    );
    let redirect = format!("http://{}/", other.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (mut socket, _) = origin.accept().await.unwrap();
        let mut raw = Vec::new();
        let expected_body = "[::1]:19081";
        loop {
            let mut received = [0u8; 2048];
            let count = socket.read(&mut received).await.unwrap();
            assert!(count != 0);
            raw.extend_from_slice(&received[..count]);
            if raw.ends_with(expected_body.as_bytes()) {
                break;
            }
            assert!(raw.len() < 8192);
        }
        socket
            .write_all(format!(
                "HTTP/1.1 307 Temporary Redirect\r\nLocation: {redirect}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            ).as_bytes())
            .await
            .unwrap();
        String::from_utf8(raw).unwrap()
    });
    let config = WorkerAnnounceConfig::prepare(&[target.parse().unwrap()]).unwrap();
    let authority = novarocks_cluster_types::RpcEndpoint::from_host_port("0:0:0:0:0:0:0:1", 19081)
        .unwrap()
        .to_string();
    let (report, mut statuses) = mpsc::unbounded_channel();
    let sender = Arc::clone(&trust);
    let supervisor = start(config, move |destination, first_tick, cancel| {
        let report = report.clone();
        let sender = Arc::clone(&sender);
        let authority = authority.clone();
        async move {
            run_ticks(
                first_tick,
                &cancel,
                #[cfg(novarocks_dev_controls)]
                None,
                || destination.resolver.is_busy(),
                || destination.send(&sender, &authority),
                |result| report.send(result).unwrap(),
            )
            .await;
        }
    });
    supervisor.publish_ready();
    let status = tokio::time::timeout(DEADLINE, statuses.recv())
        .await
        .unwrap();
    shutdown(supervisor).await;
    assert_eq!(status, Some(Ok(StatusCode::TEMPORARY_REDIRECT)));
    let request = server.await.unwrap();
    let (headers, body) = request.split_once("\r\n\r\n").unwrap();
    assert!(headers.starts_with("POST /analytics/novarocks/v1/announce HTTP/1.1"));
    assert_eq!(body, "[::1]:19081");
    let headers: std::collections::HashMap<_, _> = headers
        .lines()
        .skip(1)
        .filter_map(|line| line.split_once(": "))
        .map(|(key, value)| (key.to_ascii_lowercase(), value))
        .collect();
    assert_eq!(headers["content-type"], "text/plain");
    assert_eq!(
        trust.verify_worker_announce_token(headers[INTERNAL_ANNOUNCE_BEARER_HEADER]),
        Ok(worker)
    );
    assert!(!headers.contains_key("accept-encoding"));
    assert!(!headers.contains_key("authorization"));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), other.accept())
            .await
            .is_err()
    );
}

#[test]
fn explicit_root_errors_reject_partial_material_and_platform_keeps_valid_roots() {
    use rustls::pki_types::CertificateDer;

    let ca = rcgen::generate_simple_self_signed(vec!["fixture.example".into()])
        .unwrap()
        .cert
        .der()
        .clone();
    let load_error = || rustls_native_certs::Error {
        context: "test root source could not be loaded",
        kind: rustls_native_certs::ErrorKind::Io {
            inner: std::io::ErrorKind::NotFound.into(),
            path: "missing-roots".into(),
        },
    };
    let mixed = || {
        let mut loaded = rustls_native_certs::CertificateResult::default();
        loaded.certs.push(ca.clone());
        loaded.errors.push(load_error());
        loaded
    };
    let error =
        announce_tls_from_roots(mixed(), Some("SSL_CERT_FILE and SSL_CERT_DIR")).unwrap_err();
    assert!(error.contains("SSL_CERT_FILE and SSL_CERT_DIR"), "{error}");
    assert!(announce_tls_from_roots(mixed(), None).is_ok());

    let wrong_der = || {
        let mut loaded = rustls_native_certs::CertificateResult::default();
        loaded.certs.push(ca.clone());
        loaded.certs.push(CertificateDer::from(vec![0]));
        loaded
    };
    assert!(announce_tls_from_roots(wrong_der(), Some("SSL_CERT_FILE")).is_err());
    assert!(announce_tls_from_roots(wrong_der(), None).is_ok());
    assert!(
        announce_tls_from_roots(rustls_native_certs::CertificateResult::default(), None).is_err()
    );
}

// Keep the paused clock from jumping to a later tick while loopback I/O or
// a real resolver thread runs. Bound a missing event by a wall-clock timeout.
async fn at_current_tick<T>(event: impl Future<Output = T>) -> T {
    tokio::pin!(event);
    let start = std::time::Instant::now();
    loop {
        tokio::select! {
            biased;
            value = &mut event => return value,
            _ = tokio::task::yield_now() => assert!(start.elapsed() < DEADLINE),
        }
    }
}

async fn peer(listener: TcpListener, statuses: &[u16]) -> Vec<Instant> {
    let mut received = Vec::new();
    for status in statuses {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut raw = Vec::new();
        while !raw.ends_with(b"127.0.0.1:9081") {
            assert_ne!(socket.read_buf(&mut raw).await.unwrap(), 0);
        }
        received.push(Instant::now());
        let response =
            format!("HTTP/1.1 {status} Result\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        socket.write_all(response.as_bytes()).await.unwrap();
    }
    received
}

#[tokio::test(start_paused = true)]
async fn repeated_panics_restart_only_the_failed_peer_on_the_original_phase() {
    let failing = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let healthy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let targets = [&failing, &healthy].map(|peer| {
        format!("http://{}/announce", peer.local_addr().unwrap())
            .parse()
            .unwrap()
    });
    let config = WorkerAnnounceConfig::prepare(&targets).unwrap();
    let failed_peer = tokio::spawn(peer(failing, &[204, 204, 204, 204]));
    let good_peer = tokio::spawn(peer(healthy, &[503, 204, 204, 204]));
    let (trust, _) = worker_trust();
    let (started, mut starts) = mpsc::unbounded_channel();
    let (observed, mut statuses) = mpsc::unbounded_channel();
    let origin = Instant::now();
    let worker = start(config, move |destination, first_tick, cancel| {
        let index = destination.resolver.index;
        started.send((index, Instant::now() - origin)).unwrap();
        let trust = Arc::clone(&trust);
        let observed = observed.clone();
        async move {
            run_ticks(
                first_tick,
                &cancel,
                #[cfg(novarocks_dev_controls)]
                None,
                || destination.resolver.is_busy(),
                || async {
                    let result = destination.send(&trust, "127.0.0.1:9081").await;
                    observed.send((index, result)).unwrap();
                    if index == 0 && first_tick < origin + PERIOD * 2 {
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        panic!("injected worker announcement failure");
                    }
                    result
                },
                |_| {},
            )
            .await;
        }
    });
    worker.publish_ready();
    for round in 0..4 {
        if round > 0 {
            tokio::time::sleep_until(origin + PERIOD * round).await;
        }
        let mut replies = at_current_tick(async {
            [
                statuses.recv().await.unwrap(),
                statuses.recv().await.unwrap(),
            ]
        })
        .await;
        replies.sort_by_key(|(index, _)| *index);
        let status = if round == 0 {
            StatusCode::SERVICE_UNAVAILABLE
        } else {
            StatusCode::NO_CONTENT
        };
        assert_eq!(replies, [(0, Ok(StatusCode::NO_CONTENT)), (1, Ok(status))]);
    }
    shutdown(worker).await;
    let expected = [
        origin,
        origin + PERIOD,
        origin + PERIOD * 2,
        origin + PERIOD * 3,
    ];
    assert_eq!(failed_peer.await.unwrap(), expected);
    assert_eq!(good_peer.await.unwrap(), expected);
    let mut instances = Vec::new();
    while let Some(start) = starts.recv().await {
        instances.push(start);
    }
    instances.sort();
    assert_eq!(
        instances,
        [
            (0, Duration::ZERO),
            (0, PERIOD),
            (0, PERIOD * 2),
            (1, Duration::ZERO)
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn stale_restarts_are_skipped_and_shutdown_wins_at_the_next_boundary() {
    let (started, mut starts) = mpsc::unbounded_channel();
    let origin = Instant::now();
    let worker = start(
        WorkerAnnounceConfig::prepare(&[url()]).unwrap(),
        move |_, _, _| {
            started.send(Instant::now() - origin).unwrap();
            // Unexpected early return follows the same rule as a panic.
            std::future::ready(())
        },
    );
    worker.publish_ready();
    assert_eq!(starts.recv().await, Some(Duration::ZERO));
    tokio::time::sleep(Duration::from_secs(1)).await;
    tokio::time::advance(PERIOD * 3).await;
    assert_eq!(starts.recv().await, Some(PERIOD * 4));
    tokio::time::sleep(Duration::from_secs(1)).await;
    // The timer and stop are visible together before the supervisor runs.
    tokio::join!(
        biased;
        tokio::time::advance(PERIOD - Duration::from_secs(1)),
        async { worker.request_stop() },
    );
    shutdown(worker).await;
    assert_eq!(starts.recv().await, None);
}

#[tokio::test(start_paused = true)]
async fn stop_before_publication_rolls_back_without_launching_a_destination() {
    let (started, mut starts) = mpsc::unbounded_channel();
    let worker = start(
        WorkerAnnounceConfig::prepare(&[url()]).unwrap(),
        move |_, _, _| {
            started.send(()).unwrap();
            std::future::ready(())
        },
    );
    tokio::task::yield_now().await;
    worker.request_stop();
    worker.publish_ready();
    shutdown(worker).await;
    assert_eq!(starts.recv().await, None);
}

#[tokio::test(start_paused = true)]
async fn blocking_dns_owns_its_slot_until_exit_and_does_not_delay_another_destination() {
    let (release, released) = oneshot::channel();
    let (entered, mut lookups) = mpsc::unbounded_channel();
    let blocked = Mutex::new(Some(released));
    let lookup = Arc::new(move |_: &str| {
        entered.send(()).unwrap();
        let gate = blocked.lock().unwrap().take();
        if let Some(wait) = gate {
            let _ = wait.blocking_recv();
        }
        Ok(vec!["127.0.0.1:0".parse().unwrap()])
    });
    let config = WorkerAnnounceConfig::destinations(
        &[url(), "http://127.0.0.1/announce".parse().unwrap()],
        None,
        lookup,
    )
    .unwrap();
    let resolver = Arc::clone(&config.destinations[0].resolver);
    let (stalled, mut stalled_ticks) = mpsc::unbounded_channel();
    let (healthy, mut healthy_ticks) = mpsc::unbounded_channel();
    let (started, mut starts) = mpsc::unbounded_channel();
    let origin = Instant::now();
    let worker = start(config, move |destination, first_tick, cancel| {
        let dns = destination.resolver.index == 0;
        let reported = if dns {
            stalled.clone()
        } else {
            healthy.clone()
        };
        started
            .send((destination.resolver.index, first_tick - origin))
            .unwrap();
        async move {
            run_ticks(
                first_tick,
                &cancel,
                #[cfg(novarocks_dev_controls)]
                None,
                || destination.resolver.is_busy(),
                || async {
                    if dns {
                        let _addresses = destination
                            .resolver
                            .resolve("held.example".parse().unwrap())
                            .await
                            .map_err(|_| "resolution failed")?;
                    }
                    Ok(StatusCode::NO_CONTENT)
                },
                |result| {
                    reported.send((Instant::now() - origin, result)).unwrap();
                    if dns && result == Err(TickFailure::Deadline) {
                        panic!("injected loop failure after HTTP deadline");
                    }
                },
            )
            .await;
        }
    });
    worker.publish_ready();
    assert_eq!(at_current_tick(lookups.recv()).await, Some(()));
    assert_eq!(
        healthy_ticks.recv().await,
        Some((Duration::ZERO, Ok(StatusCode::NO_CONTENT)))
    );
    tokio::time::advance(DEADLINE).await;
    assert_eq!(
        at_current_tick(stalled_ticks.recv()).await,
        Some((DEADLINE, Err(TickFailure::Deadline)))
    );
    tokio::task::yield_now().await;
    for round in 1..=2 {
        let elapsed = PERIOD * round;
        tokio::time::advance(origin + elapsed - Instant::now()).await;
        assert!(resolver.is_busy());
        assert_eq!(
            at_current_tick(stalled_ticks.recv()).await,
            Some((elapsed, Err(TickFailure::DnsBusy)))
        );
        assert_eq!(
            at_current_tick(healthy_ticks.recv()).await,
            Some((elapsed, Ok(StatusCode::NO_CONTENT)))
        );
        assert!(lookups.is_empty());
    }
    release.send(()).unwrap();
    at_current_tick(async {
        while resolver.is_busy() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    tokio::time::advance(PERIOD).await;
    assert_eq!(at_current_tick(lookups.recv()).await, Some(()));
    let recovered = Some((PERIOD * 3, Ok(StatusCode::NO_CONTENT)));
    assert_eq!(at_current_tick(stalled_ticks.recv()).await, recovered);
    assert_eq!(at_current_tick(healthy_ticks.recv()).await, recovered);
    shutdown(worker).await;
    let mut instances = Vec::new();
    while let Some(start) = starts.recv().await {
        instances.push(start);
    }
    instances.sort();
    assert_eq!(
        instances,
        [(0, Duration::ZERO), (0, PERIOD), (1, Duration::ZERO)]
    );
}

#[tokio::test(start_paused = true)]
async fn shutdown_retains_the_root_until_a_cancelled_requests_lookup_exits() {
    let entered = Arc::new(Notify::new());
    let started = Arc::clone(&entered);
    let (release, released) = oneshot::channel();
    let blocked = Mutex::new(Some(released));
    let calls = Arc::new(AtomicUsize::new(0));
    let lookups = Arc::clone(&calls);
    let config = WorkerAnnounceConfig::destinations(
        &[url()],
        None,
        Arc::new(move |_| {
            lookups.fetch_add(1, Ordering::Relaxed);
            started.notify_one();
            let gate = blocked.lock().unwrap().take();
            if let Some(wait) = gate {
                let _ = wait.blocking_recv();
            }
            Ok(vec!["127.0.0.1:0".parse().unwrap()])
        }),
    )
    .unwrap();
    let resolver = Arc::clone(&config.destinations[0].resolver);
    let mut worker = WorkerAnnounceSupervisor::start(
        config,
        Arc::from("127.0.0.1:9081"),
        worker_trust().0,
        CoordinationExecutor::for_test(tokio::runtime::Handle::current()),
        #[cfg(novarocks_dev_controls)]
        None,
    )
    .unwrap();
    worker.publish_ready();
    at_current_tick(entered.notified()).await;
    let mut worker = tokio::task::spawn_blocking(move || {
        let outcome = worker.shutdown_before(Some(std::time::Instant::now()));
        assert_eq!(outcome, None);
        worker
    })
    .await
    .unwrap();
    tokio::time::advance(PERIOD * 2).await;
    assert!(!worker.join.is_finished());
    assert!(resolver.is_busy());

    release.send(()).unwrap();
    at_current_tick(&mut worker.join).await.unwrap();
    assert!(!resolver.is_busy());
    assert!(
        resolver
            .resolve("held.example".parse().unwrap())
            .await
            .is_err()
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

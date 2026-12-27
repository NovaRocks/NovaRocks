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
//! Supervision of one real Worker host through a remote graceful shutdown.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use novarocks_access_control_testkit::TestPolicy;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::test_support::{PreparedWorker, WorkerComposition};
use super::{GracefulShutdown, SUPERVISION_POLL_INTERVAL, WorkerApplicationError, supervise};

const HOUR: Duration = Duration::from_secs(60 * 60);
const BOUND: Duration = Duration::from_secs(30);

async fn prepare(composition: &WorkerComposition) -> PreparedWorker {
    composition
        .prepare(|config| {
            let http = &mut config.primary_http;
            http.authentication = http
                .authentication
                .clone()
                .with_access_control(Arc::new(TestPolicy::default()));
        })
        .await
}

async fn exchange(port: u16, request: String) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    response
}

/// The supervised role publishes readiness itself, so wait for that fact.
async fn announce_shutdown(port: u16) {
    let head = "Host: 127.0.0.1\r\nX-Trino-User: ops\r\nConnection: close";
    while !exchange(port, format!("GET /v1/info HTTP/1.1\r\n{head}\r\n\r\n"))
        .await
        .contains("\"starting\":false")
    {
        tokio::time::sleep(SUPERVISION_POLL_INTERVAL).await;
    }
    let body = "\"SHUTTING_DOWN\"";
    let response = exchange(
        port,
        format!(
            "PUT /v1/info/state HTTP/1.1\r\n{head}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        ),
    )
    .await;
    let (head, body) = response.split_once("\r\n\r\n").expect("complete response");
    assert!(head.starts_with("HTTP/1.1 200"), "{response}");
    assert!(body.is_empty(), "{response}");
}

/// Runs the role until it exits, with `drive` observing it from outside.
async fn supervised(
    worker: PreparedWorker,
    grace_period: Duration,
    cycle: impl Fn() + Send + 'static,
    drive: impl AsyncFnOnce(u16, &super::RoleStopRequest),
) -> (Result<(), WorkerApplicationError>, super::RoleStop) {
    let pressure = super::memory_pressure::Supervisor::start(&worker.shutdown, move |_| cycle());
    let graceful = GracefulShutdown {
        request: worker.request.clone(),
        grace_period,
    };
    let role = supervise(
        worker.host,
        pressure,
        worker.scan.services(),
        &worker.shutdown,
        &graceful,
        Duration::from_secs(10),
    );
    let (exit, ()) = tokio::time::timeout(BOUND, async {
        tokio::join!(role, drive(worker.http_port, &worker.request))
    })
    .await
    .expect("bounded role exit");
    worker.scan.shutdown().await.unwrap();
    (exit, worker.shutdown)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_graceful_shutdown_delivers_its_response_and_stops_the_role_successfully() {
    let composition = WorkerComposition::new();
    for grace_period in [Duration::ZERO, Duration::from_millis(200)] {
        let worker = prepare(&composition).await;
        let mut announced = None;
        let (exit, stop) = supervised(
            worker,
            grace_period,
            || {},
            async |port, _| {
                let before = std::time::Instant::now();
                announce_shutdown(port).await;
                announced = Some(before);
            },
        )
        .await;
        exit.unwrap();
        // The original stop request ends the role after both grace periods.
        let requested = stop.requested_at().expect("ordinary role stop");
        assert!(requested.duration_since(announced.unwrap()) >= grace_period * 2);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_request_replaces_the_remaining_graceful_wait() {
    let worker = prepare(&WorkerComposition::new()).await;
    let stop = worker.shutdown.clone();
    let (exit, _) = supervised(
        worker,
        HOUR,
        || {},
        async |port, request| {
            announce_shutdown(port).await;
            tokio::time::sleep(SUPERVISION_POLL_INTERVAL * 4).await;
            assert!(stop.requested_at().is_none());
            request.request();
        },
    )
    .await;
    exit.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_service_failure_still_fails_a_role_in_its_graceful_wait() {
    let worker = prepare(&WorkerComposition::new()).await;
    let failed = Arc::new(AtomicBool::new(false));
    let cycle = {
        let failed = failed.clone();
        move || assert!(!failed.load(Ordering::Acquire), "injected sampling failure")
    };
    let (exit, stop) = supervised(worker, HOUR, cycle, async |port, _| {
        announce_shutdown(port).await;
        failed.store(true, Ordering::Release);
    })
    .await;
    let error = exit.unwrap_err().to_string();
    assert!(
        error.contains("sampling exited before role drain"),
        "{error}"
    );
    assert!(stop.requested_at().is_none());
}

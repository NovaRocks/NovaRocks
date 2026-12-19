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

//! Observe local submission, peer status classification and cancellation on the original lane.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;

use super::{PeerRpcFailure, RpcClient, channel_endpoint};

fn send_to_test_endpoint(
    port: u16,
    timeout: Duration,
    stop: CancellationToken,
) -> Result<(), PeerRpcFailure> {
    use novarocks_execution_types::ordered_retained_stream::exchange::{
        ExchangeUnitRange, ExchangeUnitSequence,
    };
    use novarocks_rpc_codec::exchange_unit_codec::{
        DecodedExchangeUnit, DecodedExchangeUnitFrame, encode_delivery_request,
    };

    let client = RpcClient::new_backend_endpoint(
        crate::worker_test_support::test_worker_data_runtime(),
        novarocks_cluster_types::RpcEndpoint::from_host_port("127.0.0.1", port).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let frame = DecodedExchangeUnitFrame {
        stream: crate::exchange_transmitter::tests::unit_frame()
            .receiver
            .stream,
        sender_count: 2,
        sender_id: 0,
        backend_number: 0,
        units: vec![DecodedExchangeUnit {
            range: ExchangeUnitRange {
                sequence: ExchangeUnitSequence::FIRST,
                start_offset: 0,
                wire_bytes: 1,
            },
            payload: bytes::Bytes::from_static(b"x"),
        }],
        terminal_end: None,
        backlog: None,
    };
    client
        .runtime
        .block_on(client.deliver_exchange_unit_async(encode_delivery_request(frame), timeout, stop))
        .map(|_| ())
}

#[test]
fn task_stop_interrupts_exchange_before_channel_acquisition() {
    let stop = CancellationToken::new();
    stop.cancel();
    let started = Instant::now();
    let error = send_to_test_endpoint(1, Duration::from_secs(10), stop)
        .expect_err("cancelled task cannot start a send");
    assert!(
        matches!(error, PeerRpcFailure::NotProcessed(_)),
        "{error:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(1));
}

#[test]
fn task_stop_interrupts_a_stalled_exchange_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind blackhole endpoint");
    listener
        .set_nonblocking(true)
        .expect("set blackhole nonblocking");
    let port = listener.local_addr().expect("blackhole address").port();
    let stop = CancellationToken::new();
    let worker_stop = stop.clone();
    let send =
        thread::spawn(move || send_to_test_endpoint(port, Duration::from_secs(3), worker_stop));
    let accept_deadline = Instant::now() + Duration::from_secs(1);
    let mut accepted = loop {
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(Instant::now() < accept_deadline, "exchange did not connect");
                thread::sleep(Duration::from_millis(1));
            }
            Err(error) => panic!("blackhole accept failed: {error}"),
        }
    };
    // Accepted sockets can inherit the listener's nonblocking mode.
    accepted
        .set_nonblocking(false)
        .expect("restore bounded blocking request observation");
    accepted
        .set_read_timeout(Some(Duration::from_secs(1)))
        .expect("bound blackhole request observation");
    let mut preface = [0; 24];
    accepted.read_exact(&mut preface).expect("HTTP/2 preface");
    assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
    accepted
        .write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0])
        .expect("accept HTTP/2 setup without answering the RPC");
    // Observe the actual request stream before stopping; accepting TCP
    // alone would still race cancellation during channel acquisition.
    loop {
        let mut header = [0; 9];
        accepted
            .read_exact(&mut header)
            .expect("HTTP/2 frame header");
        let length = u32::from_be_bytes([0, header[0], header[1], header[2]]);
        let mut payload = vec![0; length as usize];
        accepted
            .read_exact(&mut payload)
            .expect("HTTP/2 frame payload");
        let stream_id = u32::from_be_bytes(header[5..9].try_into().unwrap()) & 0x7fff_ffff;
        if header[3] == 1 && stream_id != 0 {
            break;
        }
    }
    let started = Instant::now();
    stop.cancel();
    let error = send
        .join()
        .expect("exchange worker did not panic")
        .expect_err("stalled exchange should stop");
    drop(accepted);
    assert!(matches!(error, PeerRpcFailure::Unknown(_)), "{error:?}");
    assert!(started.elapsed() < Duration::from_secs(1));
}

#[test]
fn exchange_deadline_covers_a_stalled_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind blackhole endpoint");
    let port = listener.local_addr().expect("blackhole address").port();
    let started = Instant::now();
    let error = send_to_test_endpoint(port, Duration::from_millis(30), CancellationToken::new())
        .expect_err("blackhole exchange must time out");
    assert!(matches!(error, PeerRpcFailure::Unknown(_)), "{error:?}");
    assert!(started.elapsed() < Duration::from_secs(1));
}

#[test]
fn channel_endpoint_formats_ipv4_and_ipv6_hosts() {
    assert_eq!(
        channel_endpoint(&"127.0.0.1:9070".parse().expect("IPv4 endpoint"))
            .expect("IPv4 endpoint")
            .uri()
            .to_string(),
        "http://127.0.0.1:9070/"
    );
    assert_eq!(
        channel_endpoint(&"[::1]:9070".parse().expect("IPv6 endpoint"))
            .expect("IPv6 endpoint")
            .uri()
            .to_string(),
        "http://[::1]:9070/"
    );
}

mod exchange_unit_call_tests {
    use super::super::*;

    #[test]
    fn admission_statuses_are_not_processed_and_ambiguous_transport_is_unknown() {
        let submitted = AtomicBool::new(true);
        for marker in [
            IngressRejection::WaitingCapacity,
            IngressRejection::DataJobsFull,
            IngressRejection::HandoffBlocked,
        ] {
            assert!(matches!(
                PeerRpcFailure::from_status(&submitted, marker.status("same")),
                PeerRpcFailure::NotProcessed(_)
            ));
        }
        for status in [
            IngressRejection::BodyLimit.status("same"),
            IngressRejection::RequestPreflight.status("same"),
            Status::resource_exhausted("same"),
            Status::out_of_range("same"),
            Status::unauthenticated("same"),
            Status::permission_denied("same"),
            Status::invalid_argument("same"),
            Status::internal("same"),
            Status::data_loss("same"),
        ] {
            assert!(matches!(
                PeerRpcFailure::from_status(&submitted, status),
                PeerRpcFailure::Refused {
                    submitted: true,
                    ..
                }
            ));
        }
        for code in [
            Code::Cancelled,
            Code::DeadlineExceeded,
            Code::Unavailable,
            Code::Unknown,
        ] {
            assert!(matches!(
                PeerRpcFailure::from_status(&submitted, Status::new(code, "same")),
                PeerRpcFailure::Unknown(_)
            ));
            assert!(matches!(
                PeerRpcFailure::from_status(&AtomicBool::new(false), Status::new(code, "same")),
                PeerRpcFailure::NotProcessed(_)
            ));
        }
    }

    #[tokio::test]
    async fn connection_refusal_before_send_is_not_processed() {
        let endpoint = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            novarocks_cluster_types::RpcEndpoint::from_socket_addr(listener.local_addr().unwrap())
        };
        let client = RpcClient::new_backend_endpoint(
            crate::worker_test_support::test_worker_data_runtime(),
            endpoint,
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let result = client
            .deliver_exchange_unit_async(
                proto::DeliverExchangeUnitRequest::default(),
                Duration::from_millis(500),
                CancellationToken::new(),
            )
            .await;
        assert!(matches!(result, Err(PeerRpcFailure::NotProcessed(_))));
    }
}

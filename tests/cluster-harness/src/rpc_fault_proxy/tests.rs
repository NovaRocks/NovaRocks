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

use super::*;
use std::time::Instant;

fn wait_until(mut predicate: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(2);
    while !predicate() {
        assert!(
            Instant::now() < deadline,
            "proxy condition did not converge"
        );
        thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn worker_join_failure_stays_unconfirmed_after_repeated_stop() {
    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut proxy = RpcFaultProxy::start(upstream.local_addr().unwrap(), 1024).unwrap();
    assert!(!proxy.writer_exit_observed());
    let _client = TcpStream::connect(proxy.address()).unwrap();
    wait_until(|| proxy.state.active_connections.load(Ordering::Acquire) > 0);
    let state = Arc::clone(&proxy.state);
    assert!(
        thread::spawn(move || {
            let _mode = state.modes.lock().unwrap();
            panic!("injected forwarding worker failure");
        })
        .join()
        .is_err()
    );
    wait_until(|| proxy.state.active_connections.load(Ordering::Acquire) == 0);
    proxy.stop();
    assert!(!proxy.writer_exit_observed());
    proxy.stop();
    assert!(!proxy.writer_exit_observed());
}

#[test]
fn paired_listeners_share_the_original_budget_and_keep_independent_fault_modes() {
    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let control_upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let (mut data, mut control) = RpcFaultProxy::start_pair(
        upstream.local_addr().unwrap(),
        control_upstream.local_addr().unwrap(),
        1024,
    )
    .unwrap();
    assert_ne!(data.address(), control.address());
    let data_control = data.control();
    let control_control = control.control();
    let combined = data_control.clone().paired_with(control_control.clone());
    let data_credit = BufferCredit::acquire(&data.state).unwrap();
    assert_eq!(data_credit.bytes, 1024);
    assert!(BufferCredit::acquire(&control.state).is_none());
    assert_eq!(combined.retained_bytes(), 1024);
    assert_eq!(combined.peak_retained_bytes(), 1024);
    drop(data_credit);
    let control_credit = BufferCredit::acquire(&control.state).unwrap();
    assert!(BufferCredit::acquire(&data.state).is_none());
    drop(control_credit);
    data_control.set_mode(ProxyDirection::ClientToUpstream, ProxyMode::Paused);
    assert_eq!(control.state.modes.lock().unwrap()[0], ProxyMode::Forward);
    combined.set_mode(ProxyDirection::UpstreamToClient, ProxyMode::Drop);
    assert_eq!(data.state.modes.lock().unwrap()[1], ProxyMode::Drop);
    assert_eq!(control.state.modes.lock().unwrap()[1], ProxyMode::Drop);
    combined.disconnect_all();
    assert_eq!(data.state.connection_generation.load(Ordering::Acquire), 1);
    assert_eq!(
        control.state.connection_generation.load(Ordering::Acquire),
        1
    );
    data.stop();
    assert!(data.writer_exit_observed());
    assert!(!control.writer_exit_observed());
    assert!(!combined.is_stopped());
    control.stop();
    assert!(control.writer_exit_observed());
    assert!(combined.is_stopped());
    assert_eq!(combined.retained_bytes(), 0);
}

#[test]
fn paused_data_listener_does_not_pause_the_real_control_upstream() {
    let data_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let control_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let (mut data, mut control) = RpcFaultProxy::start_pair(
        data_listener.local_addr().unwrap(),
        control_listener.local_addr().unwrap(),
        1024,
    )
    .unwrap();
    let echo = thread::spawn(move || {
        let (mut stream, _) = control_listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut message = [0; 4];
        stream.read_exact(&mut message).unwrap();
        assert_eq!(&message, b"ctrl");
        stream.write_all(b"ack!").unwrap();
    });
    data.set_mode(ProxyDirection::ClientToUpstream, ProxyMode::Paused);
    let mut data_client = TcpStream::connect(data.address()).unwrap();
    data_client.write_all(b"data").unwrap();
    let mut control_client = TcpStream::connect(control.address()).unwrap();
    control_client
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    control_client.write_all(b"ctrl").unwrap();
    let mut reply = [0; 4];
    control_client.read_exact(&mut reply).unwrap();
    assert_eq!(&reply, b"ack!");
    drop(control_client);
    drop(data_client);
    echo.join().unwrap();
    data.stop();
    control.stop();
    assert_eq!(control.retained_bytes(), 0);
    assert!(control.control().peak_retained_bytes() <= 1024);
}

#[test]
fn forwards_bytes_and_stops_without_leaking_retained_capacity() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind echo server");
    let upstream = listener.local_addr().expect("echo address");
    let echo = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept echo client");
        let mut bytes = [0_u8; 4];
        stream.read_exact(&mut bytes).expect("read echo request");
        stream.write_all(&bytes).expect("write echo response");
    });
    let mut proxy = RpcFaultProxy::start(upstream, 1024).expect("start proxy");
    let mut client = TcpStream::connect(proxy.address()).expect("connect proxy");
    client.write_all(b"ping").expect("write request");
    let mut bytes = [0_u8; 4];
    client.read_exact(&mut bytes).expect("read response");
    assert_eq!(&bytes, b"ping");
    drop(client);
    echo.join().expect("join echo server");
    proxy.stop();
    assert_eq!(proxy.retained_bytes(), 0);
}

#[test]
fn paused_direction_resumes_without_userspace_retention() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind echo server");
    let upstream = listener.local_addr().expect("echo address");
    let echo = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept echo client");
        let mut bytes = [0_u8; 4];
        stream.read_exact(&mut bytes).expect("read echo request");
        stream.write_all(&bytes).expect("write echo response");
    });
    let mut proxy = RpcFaultProxy::start(upstream, 1024).expect("start proxy");
    proxy.set_mode(ProxyDirection::ClientToUpstream, ProxyMode::Paused);
    let mut client = TcpStream::connect(proxy.address()).expect("connect proxy");
    client
        .set_read_timeout(Some(Duration::from_millis(50)))
        .expect("set client timeout");
    client.write_all(b"ping").expect("write request");
    let mut bytes = [0_u8; 4];
    assert!(client.read_exact(&mut bytes).is_err());
    assert_eq!(proxy.retained_bytes(), 0);
    proxy.set_mode(ProxyDirection::ClientToUpstream, ProxyMode::Forward);
    client
        .set_read_timeout(Some(Duration::from_secs(1)))
        .expect("set client timeout");
    client
        .read_exact(&mut bytes)
        .expect("read resumed response");
    assert_eq!(&bytes, b"ping");
    drop(client);
    echo.join().expect("join echo server");
    proxy.stop();
}

#[test]
fn tiny_capacity_forwards_without_exceeding_the_budget() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind echo server");
    let upstream = listener.local_addr().expect("echo address");
    let echo = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept echo client");
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut bytes = [0_u8; 4];
        stream.read_exact(&mut bytes).expect("read request");
        stream.write_all(&bytes).expect("write response");
    });
    let mut proxy = RpcFaultProxy::start(upstream, 1).expect("start proxy");
    let mut client = TcpStream::connect(proxy.address()).expect("connect proxy");
    client
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    client.write_all(b"ping").expect("write request");
    let mut bytes = [0; 4];
    client
        .read_exact(&mut bytes)
        .expect("read response through tiny budget");
    assert_eq!(&bytes, b"ping");
    drop(client);
    proxy.stop();
    assert_eq!(proxy.retained_bytes(), 0);
    assert_eq!(proxy.control().peak_retained_bytes(), 1);
    echo.join().expect("join echo server");
}

#[test]
fn response_pause_and_drop_can_be_changed_on_live_connections() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind upstream");
    let mut proxy = RpcFaultProxy::start(listener.local_addr().unwrap(), 1024).unwrap();
    let control = proxy.control();
    let mut client = TcpStream::connect(proxy.address()).unwrap();
    client
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let (mut upstream, _) = listener.accept().unwrap();
    upstream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    control.set_mode(ProxyDirection::UpstreamToClient, ProxyMode::Paused);
    upstream.write_all(b"response").unwrap();
    let mut bytes = [0; 8];
    assert!(client.read_exact(&mut bytes).is_err());
    // A response partition must not prevent requests from reaching the BE.
    client.write_all(b"request!").unwrap();
    upstream.read_exact(&mut bytes).unwrap();
    assert_eq!(&bytes, b"request!");
    control.set_mode(ProxyDirection::UpstreamToClient, ProxyMode::Forward);
    client
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    client.read_exact(&mut bytes).unwrap();
    assert_eq!(&bytes, b"response");
    control.set_mode(ProxyDirection::UpstreamToClient, ProxyMode::Drop);
    wait_until(|| control.active_connections() == 0);
    assert_eq!(client.read(&mut bytes).unwrap(), 0);
    assert_eq!(control.rejected_connections(), 0);
    let mut rejected = TcpStream::connect(proxy.address()).unwrap();
    rejected
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let _rejected_upstream = listener.accept().unwrap();
    assert_eq!(rejected.read(&mut bytes).unwrap(), 0);
    assert_eq!(control.rejected_connections(), 1);
    control.set_mode(ProxyDirection::UpstreamToClient, ProxyMode::Forward);
    let mut replacement = TcpStream::connect(proxy.address()).unwrap();
    replacement
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let (mut replacement_upstream, _) = listener.accept().unwrap();
    replacement_upstream.write_all(b"new").unwrap();
    let mut new_bytes = [0; 3];
    replacement.read_exact(&mut new_bytes).unwrap();
    assert_eq!(&new_bytes, b"new");
    proxy.stop();
    assert_eq!(control.active_connections(), 0);
}

#[test]
fn disconnect_and_stop_release_paused_connections_and_listener() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut proxy = RpcFaultProxy::start(listener.local_addr().unwrap(), 1024).unwrap();
    let control = proxy.control();
    control.set_mode(ProxyDirection::ClientToUpstream, ProxyMode::Paused);
    control.set_mode(ProxyDirection::UpstreamToClient, ProxyMode::Paused);
    let client = TcpStream::connect(proxy.address()).unwrap();
    let (upstream, _) = listener.accept().unwrap();
    wait_until(|| control.active_connections() == 1);
    control.disconnect_all();
    wait_until(|| control.active_connections() == 0);
    drop((client, upstream));
    let replacement = TcpStream::connect(proxy.address()).unwrap();
    let (replacement_upstream, _) = listener.accept().unwrap();
    wait_until(|| control.active_connections() == 1);
    let started = Instant::now();
    proxy.stop();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(control.is_stopped());
    assert_eq!(control.active_connections(), 0);
    assert_eq!(control.retained_bytes(), 0);
    let rebound = TcpListener::bind(control.address()).expect("proxy listener was released");
    drop((replacement, replacement_upstream, rebound));
    proxy.stop();
}

mod connection_identity;

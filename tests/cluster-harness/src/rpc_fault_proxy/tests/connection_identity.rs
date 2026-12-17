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

#[test]
fn paused_original_socket_keeps_its_peer_and_forwards_no_bytes() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut proxy = RpcFaultProxy::start(listener.local_addr().unwrap(), 1024).unwrap();
    let control = proxy.control();
    let mut client = TcpStream::connect(control.address()).unwrap();
    let (mut server, peer) = listener.accept().unwrap();
    assert_eq!(peer, server.peer_addr().unwrap());
    for socket in [&client, &server] {
        socket
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
    }
    client.write_all(b"in").unwrap();
    server.write_all(b"out").unwrap();
    let mut request = [0; 2];
    let mut response = [0; 3];
    server.read_exact(&mut request).unwrap();
    client.read_exact(&mut response).unwrap();
    assert_eq!((&request, &response), (b"in", b"out"));
    for direction in [
        ProxyDirection::ClientToUpstream,
        ProxyDirection::UpstreamToClient,
    ] {
        control.set_mode(direction, ProxyMode::Paused);
    }
    let frozen = control.connection(peer).unwrap();
    assert_eq!(frozen.peer, peer);
    assert_eq!((frozen.to_upstream, frozen.to_client), (2, 3));
    assert!(control.connection(client.local_addr().unwrap()).is_none());
    client.write_all(b"up").unwrap();
    server.write_all(b"ack").unwrap();
    for socket in [&client, &server] {
        socket
            .set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap();
        let blocked = socket.peek(&mut [0; 1]).unwrap_err();
        assert!(matches!(
            blocked.kind(),
            ErrorKind::WouldBlock | ErrorKind::TimedOut
        ));
        socket
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
    }
    assert_eq!(control.connection(peer), Some(frozen));
    control.set_mode(ProxyDirection::ClientToUpstream, ProxyMode::Forward);
    server.read_exact(&mut request).unwrap();
    let half = control.connection(peer).unwrap();
    assert_eq!((half.to_upstream, half.to_client), (4, 3));
    control.set_mode(ProxyDirection::UpstreamToClient, ProxyMode::Forward);
    client.read_exact(&mut response).unwrap();
    let resumed = control.connection(peer).unwrap();
    assert_eq!((&request, &response), (b"up", b"ack"));
    assert_eq!(resumed.incarnation, frozen.incarnation);
    assert_eq!((resumed.to_upstream, resumed.to_client), (4, 6));
    proxy.stop();
    assert!(proxy.writer_exit_observed());
    assert!(control.connection(peer).is_none());
    assert_eq!(control.retained_bytes(), 0);
}

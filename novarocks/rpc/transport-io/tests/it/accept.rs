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

//! What a listener hands to its connection owner.

use novarocks_transport_io::accept::TcpAcceptor;
use tokio::net::{TcpListener, TcpStream};

#[tokio::test]
async fn accepted_connections_send_small_writes_at_once() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let mut acceptor = TcpAcceptor::from(listener);
    let (client, accepted) = tokio::join!(TcpStream::connect(address), acceptor.accept("test"));
    client.unwrap();
    assert!(accepted.unwrap().0.nodelay().unwrap());
}

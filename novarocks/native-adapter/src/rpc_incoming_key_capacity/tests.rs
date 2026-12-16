// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information regarding
// copyright ownership. The ASF licenses this file to you under the
// Apache License, Version 2.0 (the "License"); you may not use this
// file except in compliance with the License. You may obtain a copy at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Private listener identity stays sealed until that socket exits, independently of its peers.

use super::*;
use RpcEndpointDomain::{WorkerControl, WorkerData};
use RpcTrafficClass::{Coordinator, Exchange, Retired};
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_rpc_codec::rpc::CoordinatorRpcLane::{LifecycleControl, Observation, ResultData};

fn peer(coordinator: bool, suffix: u8) -> RpcProcessIdentity {
    let mut bytes = [0; 16];
    bytes[6] = 0x70;
    bytes[8] = 0x80;
    bytes[15] = suffix;
    if coordinator {
        RpcProcessIdentity::Coordinator(CoordinatorProcessId::try_from_bytes(bytes).unwrap())
    } else {
        RpcProcessIdentity::Worker(WorkerProcessId::try_from_bytes(bytes).unwrap())
    }
}
fn key(coordinator: bool, suffix: u8, traffic: RpcTrafficClass) -> RpcIncomingKey {
    let endpoint = match traffic {
        Coordinator(LifecycleControl) => WorkerControl,
        _ => WorkerData,
    };
    RpcIncomingKey::new(peer(coordinator, suffix), endpoint, traffic).unwrap()
}
#[test]
fn role_and_endpoint_follow_the_actual_manifest() {
    for contract in RPC_METHODS {
        let coordinator = contract.direction == RpcDirection::CoordinatorToWorker;
        let result = RpcIncomingKey::new(peer(coordinator, 1), contract.endpoint, contract.traffic);
        assert_eq!(result.is_ok(), contract.traffic != Retired);
        assert_eq!(
            RpcIncomingKey::new(peer(!coordinator, 1), contract.endpoint, contract.traffic)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }
    for (front, endpoint, traffic) in [
        (true, WorkerData, Coordinator(LifecycleControl)),
        (true, WorkerControl, Coordinator(ResultData)),
        (false, WorkerControl, Exchange),
    ] {
        assert_eq!(
            RpcIncomingKey::new(peer(front, 1), endpoint, traffic)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }
    let exact = key(true, 1, Coordinator(Observation));
    assert_eq!(exact.peer(), peer(true, 1));
    assert_eq!(exact.endpoint(), WorkerData);
    assert_eq!(exact.traffic(), Coordinator(Observation));
    assert_ne!(exact, key(true, 2, Coordinator(Observation)));
    assert_ne!(exact, key(true, 1, Coordinator(ResultData)));
    assert_ne!(peer(true, 1), peer(false, 1));
}

#[test]
fn authenticated_bindings_survive_peer_growth_and_overlapping_reconnections() {
    use crate::rpc_transport_admission::{RpcTransportAdmission, TransportClass};
    let admission = RpcTransportAdmission::new().unwrap();
    let accept = |key| {
        let accepted = admission.try_accept(TransportClass::Data).unwrap();
        accepted.binding.seal(key).unwrap();
        accepted.handshake.release();
        accepted
    };
    let connected: Vec<_> = (1..=33)
        .map(|i| {
            let exact = key(false, i, Exchange);
            (exact, accept(exact))
        })
        .collect();
    let exact = key(true, 1, Coordinator(Observation));
    let old = accept(exact);
    let current = accept(exact);
    drop(old.connection);
    assert_eq!(
        old.binding.seal(exact).unwrap_err().kind(),
        io::ErrorKind::ConnectionAborted
    );
    current.binding.seal(exact).unwrap();
    assert_eq!(
        current
            .binding
            .seal(key(true, 2, Coordinator(Observation)))
            .unwrap_err()
            .kind(),
        io::ErrorKind::ConnectionAborted
    );
    for (exact, connection) in &connected {
        connection.binding.seal(*exact).unwrap();
    }
}

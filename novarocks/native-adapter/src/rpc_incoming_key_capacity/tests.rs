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

//! Private phases and row generations distinguish overlap from actual exit.

use super::*;
use RpcEndpointDomain::{WorkerControl, WorkerData};
use RpcTrafficClass::{Coordinator, Exchange, Retired, RuntimeFilter};
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_rpc_codec::rpc::CoordinatorRpcLane::{
    LifecycleControl, Observation, ResultData, Submission,
};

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
fn blocked<T: std::fmt::Debug>(result: io::Result<T>) {
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::WouldBlock);
}

#[test]
fn coordinator_replacement_may_overlap_live_and_retiring_generations() {
    let capacity = RpcIncomingKeyCapacity::new();
    let exact = key(true, 1, Coordinator(Observation));
    let closing = capacity.claim(exact).unwrap();
    capacity.retire(closing).unwrap();
    let retiring = capacity.claim(exact).unwrap();
    capacity.retire(retiring).unwrap();
    assert_eq!(
        capacity.lock().unwrap().rows[retiring.index].phase,
        Phase::RetiringLive
    );
    let old = capacity.claim(exact).unwrap();
    let current = (0..crate::rpc_lane::observation_connections(&GEOMETRY).unwrap())
        .map(|_| capacity.claim(exact).unwrap())
        .collect::<Vec<_>>();
    for token in [closing, retiring, old] {
        capacity.exit(token).unwrap();
    }
    for token in current {
        assert_eq!(
            capacity.lock().unwrap().row(token).unwrap().phase,
            Phase::Live
        );
        capacity.exit(token).unwrap();
    }
}

#[test]
fn worker_peer_live_limits_are_independent() {
    let capacity = RpcIncomingKeyCapacity::new();
    for (traffic, expected) in [(Exchange, 2), (RuntimeFilter, 1)] {
        let exact = key(false, 1, traffic);
        for _ in 0..expected {
            capacity.claim(exact).unwrap();
        }
        blocked(capacity.claim(exact));
    }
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
fn closing_alias_and_full_closing_never_fake_physical_exit() {
    let capacity = RpcIncomingKeyCapacity::new();
    let exact = key(false, 1, RuntimeFilter);
    let closing = capacity.claim(exact).unwrap();
    capacity.retire(closing).unwrap();
    let retiring = capacity.claim(exact).unwrap();
    capacity.retire(retiring).unwrap();
    capacity.retire(retiring).unwrap();
    assert_eq!(
        capacity.lock().unwrap().rows[retiring.index].phase,
        Phase::RetiringLive
    );
    blocked(capacity.claim(exact));
    capacity.exit(closing).unwrap();
    blocked(capacity.claim(exact));
    capacity.exit(retiring).unwrap();
    capacity.claim(exact).unwrap();
}

#[test]
fn identity_limits_aggregate_all_lanes_and_include_closing() {
    let capacity = RpcIncomingKeyCapacity::new();
    let first = capacity
        .claim(key(true, 1, Coordinator(ResultData)))
        .unwrap();
    capacity
        .claim(key(true, 2, Coordinator(LifecycleControl)))
        .unwrap();
    capacity
        .claim(key(true, 1, Coordinator(Observation)))
        .unwrap();
    capacity.retire(first).unwrap();
    blocked(capacity.claim(key(true, 3, Coordinator(Submission))));
    capacity.exit(first).unwrap();
    blocked(capacity.claim(key(true, 3, Coordinator(Submission))));
    let backends: [_; BACKENDS] = std::array::from_fn(|index| {
        capacity
            .claim(key(
                false,
                (index + 1) as u8,
                if index % 2 == 0 {
                    Exchange
                } else {
                    RuntimeFilter
                },
            ))
            .unwrap()
    });
    capacity.retire(backends[1]).unwrap();
    blocked(capacity.claim(key(false, 33, Exchange)));
    capacity.exit(backends[1]).unwrap();
}

#[test]
fn closing_alone_retains_the_peer_until_actual_exit() {
    let capacity = RpcIncomingKeyCapacity::new();
    let first = capacity
        .claim(key(true, 1, Coordinator(LifecycleControl)))
        .unwrap();
    capacity
        .claim(key(true, 2, Coordinator(LifecycleControl)))
        .unwrap();
    capacity.retire(first).unwrap();
    blocked(capacity.claim(key(true, 3, Coordinator(LifecycleControl))));
    capacity.exit(first).unwrap();
    capacity
        .claim(key(true, 3, Coordinator(LifecycleControl)))
        .unwrap();
}

#[test]
fn authenticated_connections_reuse_rows_after_actual_exit() {
    let capacity = RpcIncomingKeyCapacity::new();
    let exact = key(true, 1, Coordinator(Submission));
    let old = capacity.claim(exact).unwrap();
    let other = capacity.claim(exact).unwrap();
    capacity.exit(old).unwrap();
    let replacement = capacity.claim(exact).unwrap();
    assert_eq!(replacement.index, old.index);
    assert_ne!(replacement.generation, old.generation);
    capacity.exit(replacement).unwrap();
    capacity.exit(other).unwrap();
}

#[test]
fn stale_generation_cannot_retire_or_exit_a_replacement() {
    let capacity = RpcIncomingKeyCapacity::new();
    let old = capacity.claim(key(false, 1, Exchange)).unwrap();
    capacity.exit(old).unwrap();
    let new = capacity.claim(key(false, 2, Exchange)).unwrap();
    assert_eq!(old.index, new.index);
    assert!(new.generation > old.generation);
    for result in [capacity.retire(old), capacity.exit(old)] {
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidInput);
    }
    assert_eq!(
        capacity.lock().unwrap().rows[new.index].key,
        Some(key(false, 2, Exchange))
    );
    let forged = RpcIncomingKeySlot {
        index: usize::MAX,
        generation: new.generation,
    };
    assert_eq!(
        capacity.exit(forged).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
}

#[test]
fn generation_exhaustion_never_wraps_or_reuses_an_old_token() {
    let capacity = RpcIncomingKeyCapacity::new();
    let exact = key(false, 1, Exchange);
    let first = capacity.claim(exact).unwrap();
    capacity.exit(first).unwrap();
    capacity.lock().unwrap().rows[first.index].generation = u64::MAX - 1;
    let last = capacity.claim(exact).unwrap();
    assert_eq!(last.index, first.index);
    assert_eq!(last.generation, u64::MAX);
    capacity.exit(last).unwrap();
    let next = capacity.claim(exact).unwrap();
    assert_ne!(next.index, last.index);
    assert!(capacity.exit(last).is_err());
    capacity.exit(next).unwrap();
}

#[test]
fn overlapping_observation_bindings_end_at_real_socket_stock() {
    use crate::rpc_transport_admission::{
        AdmissionDimensions, RpcTransportAdmission, TransportClass,
    };

    let positions =
        1 + usize::try_from(crate::rpc_lane::observation_connections(&GEOMETRY).unwrap()).unwrap();
    let stock = RpcTransportAdmission::with_dimensions(AdmissionDimensions {
        data_positions: positions,
        control_positions: 1,
        data_handshakes: 1,
        control_handshakes: 1,
    })
    .unwrap();
    let class = TransportClass::Data;
    let exact = key(true, 1, Coordinator(Observation));
    let mut connected = Vec::new();
    for _ in 0..positions {
        let socket = stock.try_accept(class).unwrap();
        assert_eq!(stock.available_handshakes(class), 0);
        socket.binding.seal(exact).unwrap();
        socket.handshake.release();
        connected.push(socket);
    }
    assert_eq!(stock.available_handshakes(class), 1);
    assert_eq!(stock.available_positions(class), 0);
    assert_eq!(
        stock.try_accept(class).err().unwrap().kind(),
        io::ErrorKind::WouldBlock
    );
    let old = connected.remove(0);
    drop(old.connection);
    assert_eq!(
        old.binding.seal(exact).unwrap_err().kind(),
        io::ErrorKind::ConnectionAborted
    );
    assert_eq!(stock.available_positions(class), 1);
    for current in connected {
        current.binding.seal(exact).unwrap();
        let other = key(true, 2, Coordinator(Observation));
        assert_eq!(
            current.binding.seal(other).unwrap_err().kind(),
            io::ErrorKind::ConnectionAborted
        );
    }
    assert_eq!(stock.available_positions(class), positions);
}

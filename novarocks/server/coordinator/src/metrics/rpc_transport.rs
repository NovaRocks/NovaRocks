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

//! Coordinator RPC lane metrics. The Coordinator's outgoing transport admission
//! publishes its transitions here; admission never reads these gauges.

use std::sync::Arc;

use novarocks_native_adapter::node_metrics::RpcTransportMetrics;
use novarocks_native_adapter::rpc_lane::{
    PositionKind, RpcLane, RpcTransportObserver, StreamDirection,
};
use novarocks_native_adapter::rpc_transport_admission::TransportClass;
use once_cell::sync::Lazy;
use prometheus::Registry;

static RPC_TRANSPORT: Lazy<RpcTransportMetrics> =
    Lazy::new(|| RpcTransportMetrics::new().expect("construct coordinator RPC transport metrics"));

pub(crate) fn register_collectors(registry: &Registry) -> Result<(), String> {
    RPC_TRANSPORT.register(registry)
}

#[derive(Debug)]
struct CoordinatorRpcTransportMetrics;

impl RpcTransportObserver for CoordinatorRpcTransportMetrics {
    fn positions(&self, class: TransportClass, kind: PositionKind, used: usize, limit: usize) {
        RPC_TRANSPORT.positions(class, kind, used, limit);
    }

    fn refused(&self, class: TransportClass) {
        RPC_TRANSPORT.refused(class);
    }

    fn lane_connections(&self, lane: RpcLane, delta: i64) {
        RPC_TRANSPORT.lane_connections(lane, delta);
    }

    fn lane_streams(&self, lane: RpcLane, direction: StreamDirection, delta: i64) {
        if direction == StreamDirection::Outgoing {
            RPC_TRANSPORT.lane_streams(lane, direction, delta);
        }
    }
}

/// The observer a coordinator installs on its process-scoped transport admission.
pub(crate) fn coordinator_rpc_transport_observer() -> Arc<dyn RpcTransportObserver> {
    Arc::new(CoordinatorRpcTransportMetrics)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lane_transitions_publish_without_feeding_back() {
        let registry = Registry::new();
        register_collectors(&registry).unwrap();
        let observer = coordinator_rpc_transport_observer();
        observer.lane_connections(RpcLane::Observation, 1);
        observer.lane_streams(RpcLane::Observation, StreamDirection::Outgoing, 1);
        observer.lane_streams(RpcLane::Observation, StreamDirection::Incoming, 1);
        observer.lane_stream_limit(RpcLane::Observation, StreamDirection::Outgoing, 32);
        observer.positions(TransportClass::Control, PositionKind::Handshake, 3, 32);
        let families = registry.gather();
        let streams = families
            .iter()
            .find(|family| family.get_name() == "novarocks_rpc_lane_streams")
            .unwrap();
        for sample in streams.get_metric() {
            let labels: std::collections::BTreeMap<_, _> = sample
                .get_label()
                .iter()
                .map(|label| (label.get_name(), label.get_value()))
                .collect();
            assert_eq!(labels["direction"], "outgoing");
            assert_eq!(labels["dimension"], "used");
        }
        for name in [
            "novarocks_rpc_transport_positions",
            "novarocks_rpc_transport_refused_connections_total",
            "novarocks_rpc_lane_connections",
        ] {
            assert!(
                families.iter().any(|family| family.get_name() == name),
                "{name}"
            );
        }
        observer.lane_streams(RpcLane::Observation, StreamDirection::Outgoing, -1);
        observer.lane_connections(RpcLane::Observation, -1);
    }
}

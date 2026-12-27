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

//! RPC transport position metrics. The role decides which real observations to publish.

use prometheus::{IntGaugeVec, Opts, Registry};

use crate::rpc_lane::{PositionKind, RpcLane, RpcTransportObserver, StreamDirection};
use crate::rpc_transport_admission::TransportClass;

pub struct RpcTransportMetrics {
    positions: IntGaugeVec,
    connections: IntGaugeVec,
    streams: IntGaugeVec,
}

impl RpcTransportMetrics {
    pub fn new() -> Result<Self, prometheus::Error> {
        let metrics = Self {
            positions: IntGaugeVec::new(
                Opts::new(
                    "novarocks_rpc_transport_positions",
                    "RPC live connection and handshake counts by class and kind.",
                ),
                &["class", "kind", "dimension"],
            )?,
            connections: IntGaugeVec::new(
                Opts::new(
                    "novarocks_rpc_lane_connections",
                    "Live RPC connections bound to a lane until the connection IO is dropped.",
                ),
                &["lane"],
            )?,
            streams: IntGaugeVec::new(
                Opts::new(
                    "novarocks_rpc_lane_streams",
                    "RPC stream positions by lane and direction, including usage and limits where observed. The outgoing limit is per connection.",
                ),
                &["lane", "direction", "dimension"],
            )?,
        };
        Ok(metrics)
    }

    /// Publish idle series before the first request so an idle observation
    /// can be distinguished from a missing transport collector.
    pub fn initialize_incoming_activity(&self) {
        for lane in [
            RpcLane::Submission,
            RpcLane::Exchange,
            RpcLane::RuntimeFilter,
        ] {
            self.lane_streams(lane, StreamDirection::Incoming, 0);
        }
    }

    pub fn register(&self, registry: &Registry) -> Result<(), String> {
        for collector in [
            Box::new(self.positions.clone()) as Box<dyn prometheus::core::Collector>,
            Box::new(self.connections.clone()),
            Box::new(self.streams.clone()),
        ] {
            registry
                .register(collector)
                .map_err(|error| format!("register RPC transport metric: {error}"))?;
        }
        Ok(())
    }
}

impl RpcTransportObserver for RpcTransportMetrics {
    fn positions(&self, class: TransportClass, kind: PositionKind, used: usize) {
        let (dimension, value) = ("used", used);
        self.positions
            .with_label_values(&[class.label(), kind.label(), dimension])
            .set(i64::try_from(value).unwrap_or(i64::MAX));
    }

    fn lane_connections(&self, lane: RpcLane, delta: i64) {
        self.connections
            .with_label_values(&[lane.label()])
            .add(delta);
    }

    fn lane_streams(&self, lane: RpcLane, direction: StreamDirection, delta: i64) {
        self.streams
            .with_label_values(&[lane.label(), direction.label(), "used"])
            .add(delta);
    }

    fn lane_stream_limit(&self, lane: RpcLane, direction: StreamDirection, limit: usize) {
        self.streams
            .with_label_values(&[lane.label(), direction.label(), "limit"])
            .set(i64::try_from(limit).unwrap_or(i64::MAX));
    }
}

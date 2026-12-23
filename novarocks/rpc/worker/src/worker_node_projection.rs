// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Pure projection shared by the Node's bounded source and RPC delivery.
//! No clock, I/O, opaque getter or captured application owner enters this port.

use novarocks_proto::novarocks as proto;

use novarocks_rpc_codec::operation::{
    CoveredCatchUpComplete, CoveredStatusStreamEvent, CoveredStatusStreamFact,
    encode_revision_status_event,
};
use novarocks_worker::{
    NodeCoveredObservationFact as Fact, NodeCoveredObservationFrame as Frame,
    node_coordination::ObservationProjection, node_coordination::ObservationProjectionError,
};
use prost::Message;
use std::num::NonZeroUsize;

pub fn observation_projection() -> ObservationProjection {
    ObservationProjection {
        fact_bytes,
        // Source storage uses the full-width revision estimate. The
        // subscriber checks its actual encoded revision before delivery.
        max_frame_bytes: NonZeroUsize::new(u32::MAX as usize)
            .expect("the gRPC length field is nonzero"),
    }
}

fn stream_fact(fact: &Fact) -> CoveredStatusStreamFact {
    match fact {
        Fact::Status(value) => CoveredStatusStreamFact::Status(value.clone()),
        Fact::FinalCounters(value) => CoveredStatusStreamFact::FinalCounters(*value),
    }
}

fn fact_bytes(fact: &Fact) -> Result<usize, ObservationProjectionError> {
    // Live revision occupies its largest legal varint. This is an explicit
    // conservative cost from the same encoder, not a guessed per-record size.
    encode_revision_status_event(&CoveredStatusStreamEvent {
        fact: stream_fact(fact),
        source_revision: Some(u64::MAX),
    })
    .map(|wire| wire.encoded_len())
    .map_err(|_| ObservationProjectionError::InvalidFact)
}

pub(crate) fn encode_frame(
    frame: &Frame,
    generation: u64,
) -> Result<proto::TaskStatusStreamEvent, tonic::Status> {
    let event = match frame {
        Frame::CatchUp(fact) => CoveredStatusStreamEvent {
            fact: stream_fact(fact),
            source_revision: None,
        },
        Frame::CatchUpComplete { initial_cut } => CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::CatchUpComplete(CoveredCatchUpComplete {
                generation,
                initial_cut: *initial_cut,
            }),
            source_revision: None,
        },
        Frame::Live { revision, fact } => CoveredStatusStreamEvent {
            fact: stream_fact(fact),
            source_revision: Some(*revision),
        },
    };
    encode_revision_status_event(&event).map_err(|error| tonic::Status::internal(error.to_string()))
}

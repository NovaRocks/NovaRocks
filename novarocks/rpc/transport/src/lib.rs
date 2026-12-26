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

#![cfg_attr(
    test,
    expect(
        clippy::disallowed_methods,
        reason = "Unit tests exercise thread/task mechanics under their original test owners; the production library is linted separately; see ADR-0406."
    )
)]

//! Connection lifetimes, stream ownership and codecs common to both RPC clients and listeners.

pub mod ingress;
pub mod metrics;
pub mod process_refusal;
pub mod rpc_channel_cache;
pub mod rpc_channel_identity;
pub mod rpc_codec;
pub mod rpc_incoming_key_capacity;
pub mod rpc_lane;
pub mod rpc_transport_admission;

pub mod generated {
    include!(concat!(env!("OUT_DIR"), "/novarocks.rs"));
}

#[cfg(test)]
mod tests {
    #[test]
    fn generated_rpc_stubs_reference_the_canonical_protocol_dtos() {
        let generated = include_str!(concat!(env!("OUT_DIR"), "/novarocks.rs"));
        assert!(generated.contains("worker_service_client"));
        assert!(generated.contains("worker_service_server"));
        assert!(generated.contains("::novarocks_proto::novarocks::HeartbeatRequest"));
    }
}

// Refuse flags that would make capability reporting disagree with compiled seams.
#[cfg(any(
    all(novarocks_dev_controls, not(debug_assertions)),
    all(not(novarocks_dev_controls), debug_assertions)
))]
compile_error!("novarocks_dev_controls must match debug_assertions");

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

//! An incoming connection binds to a signed process and its manifest lane.
//! Its identity lives on that connection until the actual socket exits.

use std::io;

use novarocks_rpc_codec::rpc::{RPC_METHODS, RpcDirection, RpcEndpointDomain, RpcTrafficClass};
use novarocks_rpc_trust::RpcProcessIdentity;

/// A validated signed peer and one incoming manifest lane, shared by all of
/// that lane's methods. The endpoint domain is part of exact identity.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RpcIncomingKey {
    peer: RpcProcessIdentity,
    endpoint: RpcEndpointDomain,
    traffic: RpcTrafficClass,
}

impl RpcIncomingKey {
    pub(crate) fn new(
        peer: RpcProcessIdentity,
        endpoint: RpcEndpointDomain,
        traffic: RpcTrafficClass,
    ) -> io::Result<Self> {
        let allowed = traffic != RpcTrafficClass::Retired
            && RPC_METHODS.iter().any(|contract| {
                contract.endpoint == endpoint
                    && contract.traffic == traffic
                    && matches!(
                        (peer, contract.direction),
                        (
                            RpcProcessIdentity::Coordinator(_),
                            RpcDirection::CoordinatorToWorker
                        ) | (RpcProcessIdentity::Worker(_), RpcDirection::WorkerToWorker)
                    )
            });
        if !allowed {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            peer,
            endpoint,
            traffic,
        })
    }

    #[cfg(test)]
    pub(crate) const fn peer(self) -> RpcProcessIdentity {
        self.peer
    }
    #[cfg(test)]
    pub(crate) const fn endpoint(self) -> RpcEndpointDomain {
        self.endpoint
    }
    pub(crate) const fn traffic(self) -> RpcTrafficClass {
        self.traffic
    }
}

#[cfg(test)]
mod tests;

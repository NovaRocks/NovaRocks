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

//! Deployment-scoped authentication material for RPC.
//!
//! This crate deliberately has no configuration-source, filesystem, role, or
//! protocol ownership. The Server supplies already-resolved inputs and role
//! applications own their listeners, channels, retries, and observability.

#![deny(clippy::disallowed_methods, clippy::disallowed_types)]
#![cfg_attr(
    test,
    expect(
        clippy::disallowed_methods,
        reason = "Unit tests exercise thread/task mechanics under their original test owners; the production library is linted separately; see ADR-0218."
    )
)]

mod adapter;
mod auth;
mod deployment;
mod encoded_host;
mod error;
mod transport;

pub use adapter::{
    RPC_DNS_RESOLUTION_POSITIONS, RpcConnectFailure, RpcDnsResolver, RpcEndpointConnector,
    RpcIncomingAdapter,
};
pub use auth::{
    AuthenticatedRpcCaller, INTERNAL_ANNOUNCE_BEARER_HEADER, ManualClock, RpcCallerSubject,
    RpcClientAuthInterceptor, RpcListenerAuthLayer, RpcListenerAuthService, RpcProcessIdentity,
    RpcServerAdmission, RpcTrust, RpcTrustClock, SystemClock, TOKEN_LIFETIME_SECONDS,
};
pub use deployment::{DeploymentId, ValidatedSharedSecret};
pub use encoded_host::{
    decode_ip_hostname, encode_ip_as_hostname, is_unspecified_rpc_reference_host,
};
pub use error::RpcTrustFailureKind;
pub use transport::{
    AutomaticTlsMaterial, PemClientTlsMaterial, PemTransportMaterial, RpcClientTransport,
    RpcTlsMaterial, RpcTransportMode, RpcTransportProfile,
};

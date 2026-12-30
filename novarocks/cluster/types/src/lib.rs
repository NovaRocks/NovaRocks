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

//! Cluster, process, and endpoint identities.

pub mod cluster_role;
mod encoded_host;
pub mod identity;
pub mod network;
mod node_identity;
mod node_reading;

pub use cluster_role::ClusterRole;
pub use encoded_host::{decode_ip_hostname, encode_ip_as_hostname};
pub use identity::{
    CoordinatorProcessId, CoordinatorProcessIdentityError, UniqueId, WorkerProcessId,
    WorkerProcessIdentityError, format_uuid,
};
pub use network::{AdvertiseEndpoint, CanonicalDnsName, ReferenceHost, RpcEndpoint};
pub use node_identity::{
    EmptyNodeVersion, InstallationNodeId, InvalidInstallationNodeId, NodeVersion,
};

pub use node_reading::{NodeReader, NodeReading};

#[cfg(any(test, novarocks_dev_controls))]
pub mod testkit;

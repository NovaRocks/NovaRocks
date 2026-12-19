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

//! Composition of actual process quotas and per-object storage profiles.
//! NodeExecution, ticket and retained metadata follow their original objects; they
//! do not contribute a process count threshold or prepaid storage dimension.

use super::node_execution_host::NODE_EXECUTION_BOOTSTRAP_STORAGE;
use crate::{
    control_admission::AdmissionStorage,
    control_runtime_policy::{ControlRuntimePolicy, PolicyError},
};
use novarocks_control_runtime_core::capacity::ResourceVector;
use std::num::NonZeroUsize;

/// Live ingress and storage policy for the original role.
#[derive(Clone, Copy, Debug)]
pub struct NodeGeometryInputs {
    pub policy: ControlRuntimePolicy,
    /// Supplied by the actual result geometry.
    pub rpc_root_data_holders: NonZeroUsize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NodeGeometryError {
    Overflow,
    Policy(PolicyError),
    PolicyMismatch,
    RootHolderMismatch,
    InvalidBootstrapManifest,
}
impl From<PolicyError> for NodeGeometryError {
    fn from(error: PolicyError) -> Self {
        Self::Policy(error)
    }
}
impl std::fmt::Display for NodeGeometryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Overflow => f.write_str("Node geometry overflowed"),
            Self::Policy(error) => write!(f, "invalid Node storage policy: {error}"),
            Self::PolicyMismatch => {
                f.write_str("Node policy differs from its actual ingress manifest")
            }
            Self::RootHolderMismatch => {
                f.write_str("Node Root data positions differ from geometry")
            }
            Self::InvalidBootstrapManifest => {
                f.write_str("Node bootstrap differs from its original owner manifest")
            }
        }
    }
}
impl std::error::Error for NodeGeometryError {}

#[derive(Clone, Debug)]
pub struct NodeGeometry {
    pub(crate) limits: ResourceVector,
    pub(crate) admission: AdmissionStorage,
    pub(crate) inputs: NodeGeometryInputs,
}

impl NodeGeometry {
    pub fn try_new(inputs: NodeGeometryInputs) -> Result<Self, NodeGeometryError> {
        let policy = inputs.policy;
        let actual = ControlRuntimePolicy::try_new(policy.ingress)?;
        if actual != policy {
            return Err(NodeGeometryError::PolicyMismatch);
        }
        if policy.ingress.root_read_holders != inputs.rpc_root_data_holders.get() {
            return Err(NodeGeometryError::RootHolderMismatch);
        }
        let limits = ResourceVector::default();
        let admission = AdmissionStorage {
            loading: policy.loading.resources()?,
            accepted: policy.accepted.resources()?,
            node_execution: NODE_EXECUTION_BOOTSTRAP_STORAGE.resources()?,
        };
        Ok(Self {
            limits,
            admission,
            inputs,
        })
    }
}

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

//! Management projection of current installation identities and endpoints.

use std::collections::BTreeSet;
use std::sync::OnceLock;

use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_execution_types::WorkerProcessDescriptor;

use novarocks_coordination::topology::WorkerTopologyRow;

/// The installation and exact process selected at startup. Only the existing
/// HTTP address owner may publish the URI after the listener is available.
pub(crate) struct CoordinatorNodeIdentity {
    node_id: String,
    process_id: CoordinatorProcessId,
    http_uri: OnceLock<String>,
}

impl CoordinatorNodeIdentity {
    pub(crate) fn new(node_id: String, process_id: CoordinatorProcessId) -> Self {
        Self {
            node_id,
            process_id,
            http_uri: OnceLock::new(),
        }
    }

    pub(crate) fn node_id(&self) -> &str {
        &self.node_id
    }

    pub(crate) fn process_id(&self) -> CoordinatorProcessId {
        self.process_id
    }

    pub(crate) fn http_uri(&self) -> Option<&str> {
        self.http_uri.get().map(String::as_str)
    }

    pub(crate) fn publish_http(&self, address: String) -> Result<(), &'static str> {
        self.http_uri
            .set(address)
            .map_err(|_| "Primary HTTP address already published")
    }
}

impl novarocks_query::system_tables::CoordinatorIdentity for CoordinatorNodeIdentity {
    fn node_id(&self) -> &str {
        self.node_id()
    }
    fn http_uri(&self) -> Option<&str> {
        self.http_uri()
    }
}

#[derive(Default)]
pub(crate) struct WorkerManagementSnapshot {
    pub(crate) workers: Vec<WorkerTopologyRow>,
    pub(crate) conflicts: Vec<NodeConflict>,
}

#[derive(serde::Serialize)]
pub(crate) struct NodeConflict {
    node_id: String,
    participants: Vec<ConflictParticipant>,
}

#[derive(serde::Serialize)]
struct ConflictParticipant {
    role: &'static str,
    process_id: String,
    endpoints: ConflictEndpoints,
}

#[derive(Default, serde::Serialize)]
struct ConflictEndpoints {
    #[serde(skip_serializing_if = "Option::is_none")]
    http_uri: Option<[String; 1]>,
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    control_rpc: BTreeSet<String>,
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    data_rpc: BTreeSet<String>,
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum ParticipantId {
    Coordinator(CoordinatorProcessId),
    Worker(WorkerProcessId),
}

#[derive(Clone, Copy)]
enum Observation<'a> {
    Coordinator(&'a CoordinatorNodeIdentity),
    Worker(&'a WorkerProcessDescriptor),
}

impl Observation<'_> {
    fn participant_id(self) -> ParticipantId {
        match self {
            Self::Coordinator(identity) => ParticipantId::Coordinator(identity.process_id()),
            Self::Worker(descriptor) => ParticipantId::Worker(descriptor.process_id()),
        }
    }

    fn endpoints(self, endpoints: &mut ConflictEndpoints) {
        match self {
            Self::Coordinator(identity) => {
                endpoints.http_uri = identity.http_uri().map(|uri| [uri.to_owned()]);
            }
            Self::Worker(descriptor) => {
                endpoints
                    .control_rpc
                    .insert(descriptor.control_endpoint().to_string());
                endpoints.data_rpc.insert(descriptor.endpoint().to_string());
            }
        }
    }
}

pub(super) fn installation_conflicts(
    descriptors: &[&WorkerProcessDescriptor],
    coordinator: &CoordinatorNodeIdentity,
) -> Vec<NodeConflict> {
    let mut observed = vec![(coordinator.node_id(), Observation::Coordinator(coordinator))];
    observed.extend(descriptors.iter().filter_map(|&descriptor| {
        Some((
            descriptor.node_id()?.as_str(),
            Observation::Worker(descriptor),
        ))
    }));
    observed
        .sort_unstable_by_key(|(node_id, observation)| (*node_id, observation.participant_id()));
    observed
        .chunk_by(|left, right| left.0 == right.0)
        .filter_map(|group| {
            let (node_id, first) = group[0];
            if first.participant_id() == group[group.len() - 1].1.participant_id() {
                return None;
            }
            let participants = group
                .chunk_by(|left, right| left.1.participant_id() == right.1.participant_id())
                .map(|observations| {
                    let mut endpoints = ConflictEndpoints::default();
                    for (_, observation) in observations {
                        observation.endpoints(&mut endpoints);
                    }
                    let (role, process_id) = match observations[0].1.participant_id() {
                        ParticipantId::Coordinator(id) => ("coordinator", id.to_string()),
                        ParticipantId::Worker(id) => ("worker", id.to_string()),
                    };
                    ConflictParticipant {
                        role,
                        process_id,
                        endpoints,
                    }
                })
                .collect();
            Some(NodeConflict {
                node_id: node_id.to_owned(),
                participants,
            })
        })
        .collect()
}

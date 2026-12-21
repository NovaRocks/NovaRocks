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

//! RPC static sink projection against the task's frozen outbound edges.

use crate::task_instance::task_sink_edge_ids_path;
use novarocks_execution::runtime::endpoint::TaskDestination;
use novarocks_execution::runtime::task::TaskSinkAssignment;
use novarocks_execution_types::task_execution::descriptor::{ExchangeEdge, ExchangeTopology};
use novarocks_rpc_codec::{FieldPath, ProtocolError, ProtocolErrorKind};
use std::collections::BTreeSet;

/// Resolve every declared branch by physical identity, then emit destination
/// groups in program order, including summaries after the main output.
pub fn compiled_task_sink_assignment(
    sink: &novarocks_local_program::StaticSinkProgram,
    summaries: &[novarocks_local_program::StaticSummaryBranch],
    sink_edge_ids: &[u32],
    topology: &ExchangeTopology,
) -> Result<TaskSinkAssignment, ProtocolError> {
    use novarocks_local_program::StaticSinkProgram;
    let path = FieldPath::root("fragment_package").field("sink");
    if matches!(sink, StaticSinkProgram::SplitDataStream { .. }) {
        return Err(error(
            path,
            ProtocolErrorKind::InvalidValue,
            "compiled split sinks are not executable yet",
        ));
    }
    let branches = sink
        .branches()
        .iter()
        .chain(summaries.iter().map(|output| output.branch()));
    let ids_path = task_sink_edge_ids_path();
    let count = sink.branches().len() + summaries.len();
    if sink_edge_ids.len() != count || topology.outbound().len() != count {
        return Err(error(
            ids_path,
            ProtocolErrorKind::InconsistentFields,
            "sink edge assignment must cover each static branch and outbound edge exactly once",
        ));
    }
    let mut seen = BTreeSet::new();
    let mut groups = Vec::with_capacity(count);
    for (index, branch) in branches.enumerate() {
        let id = branch.edge();
        if sink_edge_ids[index] != id.get() {
            return Err(error(
                ids_path.index(index),
                ProtocolErrorKind::InconsistentFields,
                "assigned edge differs from the frozen physical branch",
            ));
        }
        if !seen.insert(id) {
            return Err(error(
                path.clone(),
                ProtocolErrorKind::InvalidValue,
                "sink edge is used by multiple branches",
            ));
        }
        let edge = topology.edge(id).ok_or_else(|| {
            error(
                ids_path.index(index),
                ProtocolErrorKind::InconsistentFields,
                "sink edge id is absent from the task topology",
            )
        })?;
        if edge.destination_node_id().get() != branch.dest_node_id() {
            return Err(error(
                path.clone(),
                ProtocolErrorKind::InconsistentFields,
                "static sink branch destination node disagrees with its assigned edge",
            ));
        }
        if edge.partitioning() != branch.partition_type() {
            return Err(error(
                path.clone(),
                ProtocolErrorKind::InconsistentFields,
                "static sink branch partitioning disagrees with its assigned edge",
            ));
        }
        groups.push(decode_edge_destinations(edge)?);
    }
    match sink {
        StaticSinkProgram::DataStream { .. } if summaries.is_empty() => {
            Ok(TaskSinkAssignment::StreamDestinations {
                destinations: groups.pop().expect("one stream edge was validated"),
            })
        }
        _ if !groups.is_empty() => Ok(TaskSinkAssignment::DestinationGroups { groups }),
        _ => Ok(TaskSinkAssignment::None),
    }
}

/// Projects one outbound edge onto the kernel's destination list.
///
/// The producer's sender position belongs to the edge, not to any one
/// destination: every destination of the edge counts this producer at the
/// same place in its target node's complete producer union, so each kernel
/// destination is given the edge's one ordinal and count.
fn decode_edge_destinations(edge: &ExchangeEdge) -> Result<Vec<TaskDestination>, ProtocolError> {
    edge.destinations()
        .iter()
        .enumerate()
        .map(|(index, destination)| {
            let path = FieldPath::root("task_descriptor")
                .field("topology")
                .field("outbound")
                .map_key(edge.edge_id().get().to_string())
                .field("destinations")
                .index(index);
            TaskDestination::new(
                destination.task(),
                destination.endpoint().clone(),
                edge.sender_ordinal(),
                edge.sender_count().get(),
            )
            .map_err(|detail| error(path, ProtocolErrorKind::InvalidValue, detail))
        })
        .collect()
}

fn error(path: FieldPath, kind: ProtocolErrorKind, detail: impl Into<String>) -> ProtocolError {
    ProtocolError::new(path, kind, detail)
}

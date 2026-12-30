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

//! Project only redacted graph identities from the original physical plan.

use super::{FrozenReadEncoding, wire_node_id};
use crate::preparation::attempt_plan_facts::StatementDetailNodes;
use crate::query_control::{
    StatementDetailPlanInput, StatementDetailPlanNode, StatementDetailPlanNodeKind as Kind,
};
use novarocks_execution_types::PlanNodeId;
use novarocks_physical_plan::{
    ConnectorReadOccurrenceId, FragmentSink, JoinDistribution, NodeId, NodeKind, PhysicalNode,
    PhysicalPlan,
};
use std::collections::BTreeMap;

pub(super) fn project(
    plan: &PhysicalPlan,
    reads: &BTreeMap<ConnectorReadOccurrenceId, FrozenReadEncoding>,
) -> Option<StatementDetailNodes> {
    plan.fragments()
        .values()
        .map(|fragment| {
            let mut nodes = fragment
                .nodes()
                .values()
                .map(|node| project_node(node, reads))
                .collect::<Option<Vec<_>>>()?;
            if matches!(fragment.sink(), FragmentSink::Multicast { .. }) {
                let last_node = detail_id(*fragment.nodes().last_key_value()?.0)?;
                nodes.push(StatementDetailPlanNode {
                    id: PlanNodeId::multicast_sink_observation(last_node)?,
                    kind: Kind::MulticastSink,
                    relation: None,
                    inputs: Box::new([StatementDetailPlanInput {
                        role: "input",
                        node: detail_id(fragment.root())?,
                    }]),
                });
            }
            Some((fragment.id().get(), nodes.into_boxed_slice()))
        })
        .collect()
}

fn detail_id(node: NodeId) -> Option<PlanNodeId> {
    PlanNodeId::new(wire_node_id(node).ok()?).ok()
}

fn project_node(
    node: &PhysicalNode,
    reads: &BTreeMap<ConnectorReadOccurrenceId, FrozenReadEncoding>,
) -> Option<StatementDetailPlanNode> {
    let (kind, relation) = match &node.kind {
        NodeKind::Scan { occurrence, .. } => (
            Kind::Scan,
            reads
                .get(occurrence)
                .and_then(|read| read.detail_relation.clone()),
        ),
        NodeKind::HashJoin {
            distribution: JoinDistribution::Partitioned,
            ..
        } => (Kind::PartitionedJoin, None),
        NodeKind::ExchangeSource { .. } => (Kind::RemoteSource, None),
        other => (Kind::Other(operator_name(other)), None),
    };
    let inputs = node
        .inputs
        .iter()
        .enumerate()
        .map(|(index, input)| {
            let role = match &node.kind {
                NodeKind::HashJoin { build_side, .. } => {
                    if index == build_side.input_ordinal() as usize {
                        "build"
                    } else {
                        "probe"
                    }
                }
                _ => "input",
            };
            Some(StatementDetailPlanInput {
                role,
                node: detail_id(*input)?,
            })
        })
        .collect::<Option<Box<[_]>>>()?;
    Some(StatementDetailPlanNode {
        id: detail_id(node.id)?,
        kind,
        relation,
        inputs,
    })
}

fn operator_name(kind: &NodeKind) -> &'static str {
    match kind {
        NodeKind::Scan { .. } => "scan",
        NodeKind::Filter { .. } => "filter",
        NodeKind::Project { .. } => "project",
        NodeKind::Aggregate { .. } => "aggregate",
        NodeKind::HashJoin { .. } => "hashJoin",
        NodeKind::NestLoopJoin { .. } => "nestLoopJoin",
        NodeKind::Sort { .. } => "sort",
        NodeKind::TopN { .. } => "topN",
        NodeKind::Limit { .. } => "limit",
        NodeKind::LocalExchange(_) => "localExchange",
        NodeKind::RowNumber(_) => "rowNumber",
        NodeKind::Window(_) => "window",
        NodeKind::RowPattern(_) => "patternRecognition",
        NodeKind::SetOp { .. } => "setOp",
        NodeKind::Values { .. } => "values",
        NodeKind::SystemRelation { .. } => "systemRelation",
        NodeKind::Repeat { .. } => "repeat",

        NodeKind::GenerateSeries { .. } => "generateSeries",
        NodeKind::TableFunction { .. } => "tableFunction",
        NodeKind::AssertOneRow(_) => "assertOneRow",
        NodeKind::ChangeEventExpand { .. } => "changeEventExpand",
        NodeKind::PositionShard(_) => "positionShard",
        NodeKind::ContentApply(_) => "contentApply",
        NodeKind::WriteLayoutKey { .. } => "writeLayoutKey",
        NodeKind::PersistentGroupingHash { .. } => "persistentGroupingHash",
        NodeKind::ExchangeSource { .. } => "remoteSource",
        NodeKind::TableWriter { .. } => "tableWriter",
        NodeKind::TableFinish(_) => "tableFinish",
    }
}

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

//! Project a frozen Task graph for statement details.
use novarocks_coordination::graph::TaskGraph;
use novarocks_execution_types::{PlanNodeId, StageId, TaskIdentity};
use std::collections::BTreeMap;
pub fn statement_stages(graph: &TaskGraph) -> Vec<crate::query_control::StatementStagePlan> {
    use crate::query_control::StatementStagePlan;

    let mut stages = BTreeMap::<StageId, (Vec<TaskIdentity>, Vec<StageId>, bool)>::new();
    for task in graph.tasks() {
        let (members, _, table_scan) = stages.entry(task.stage_id()).or_default();
        members.push(task.identity());
        *table_scan |= !task.split_plan_nodes().is_empty();
    }
    for edge in graph.edges() {
        stages
            .get_mut(&edge.consumer_stage())
            .expect("the frozen edge names an existing destination stage")
            .1
            .push(edge.producer_stage());
    }
    graph
        .stage_order()
        .iter()
        .map(|&stage| {
            let (tasks, upstream, table_scan) = stages
                .remove(&stage)
                .expect("original manifest stage has frozen tasks");
            StatementStagePlan {
                stage,
                tasks: tasks.into_boxed_slice(),
                upstream: upstream.into_boxed_slice(),
                table_scan,
            }
        })
        .collect()
}

/// The stages behind the query's own input and output. `client_rows` is the
/// actual delivery of this execution's root.
pub fn counted_stages(
    graph: &TaskGraph,
    client_rows: bool,
) -> novarocks_coordination::protocol_facts::CountedStages {
    novarocks_coordination::protocol_facts::CountedStages {
        scanning: graph
            .tasks()
            .filter(|task| !task.split_plan_nodes().is_empty())
            .map(|task| task.stage_id())
            .collect(),
        client_output: client_rows.then(|| graph.root_identity().stage_id()),
    }
}

pub fn statement_detail_plan(
    graph: &TaskGraph,
    nodes: &crate::preparation::attempt_plan_facts::StatementDetailNodes,
) -> Option<crate::query_control::StatementDetailPlan> {
    use crate::query_control::{
        StatementDetailEdge, StatementDetailPlan, StatementDetailStagePlan,
    };

    // The manifest has already validated that each stage has one original fragment.
    let stages = graph
        .tasks()
        .map(|task| (task.stage_id(), task.fragment_id()))
        .collect::<BTreeMap<_, _>>();
    let stages = stages
        .into_iter()
        .map(|(stage, fragment)| {
            Some(StatementDetailStagePlan {
                stage,
                nodes: nodes.get(&fragment)?.clone(),
            })
        })
        .collect::<Option<Box<[_]>>>()?;
    let edges = graph
        .edges()
        .map(|edge| {
            Some(StatementDetailEdge {
                id: edge.edge_id(),
                source: edge.producer_stage(),
                target: edge.consumer_stage(),
                target_node: PlanNodeId::new(edge.destination_node_id().get()).ok()?,
            })
        })
        .collect::<Option<Box<[_]>>>()?;
    Some(StatementDetailPlan { stages, edges })
}

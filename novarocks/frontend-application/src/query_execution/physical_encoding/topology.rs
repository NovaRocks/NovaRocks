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

use novarocks_physical_plan::PhysicalPlan;
use novarocks_plan_codec::PhysicalEncodeError;
use novarocks_type_contract::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};

/// The exact producer order and single execution anchor of a completed plan.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CompletedPlanTopology {
    /// Producers precede their consumers in the original stable traversal.
    pub(crate) order: Vec<u32>,
    /// Fragments with outgoing edges, in fragment identity order.
    pub(crate) producers: Vec<u32>,
    pub(crate) result: Option<u32>,
    pub(crate) anchor: u32,
}

struct Stage {
    id: u32,
    incoming: usize,
    consumers: Vec<usize>,
    outgoing: usize,
}

pub(crate) fn completed_plan_topology(
    plan: &PhysicalPlan,
    control: &dyn PureCompileControl,
) -> Result<CompletedPlanTopology, PhysicalEncodeError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Encode)?;
    let result = topology_in(plan, &mut work);
    work.finish_result(result, PhysicalEncodeError::Control)
}

fn topology_in(
    plan: &PhysicalPlan,
    work: &mut CompileCheckpoints<'_>,
) -> Result<CompletedPlanTopology, PhysicalEncodeError> {
    let mut stages = Vec::new();
    reserve(&mut stages, plan.fragments().len(), work)?;
    for id in plan.fragments().keys() {
        work.step()?;
        stages.push(Stage {
            id: id.get(),
            incoming: 0,
            consumers: Vec::new(),
            outgoing: 0,
        });
    }

    for edge in plan.edges().values() {
        work.step()?;
        let source = stage_index(&stages, edge.source.fragment.get())?;
        let destination = stage_index(&stages, edge.destination.fragment.get())?;
        stages[source].outgoing += 1;
        stages[destination].incoming += 1;
    }
    let mut producer_count = 0;
    for stage in &mut stages {
        work.step()?;
        if stage.outgoing != 0 {
            reserve(&mut stage.consumers, stage.outgoing, work)?;
            producer_count += 1;
        }
    }
    for edge in plan.edges().values() {
        work.step()?;
        let source = stage_index(&stages, edge.source.fragment.get())?;
        let destination = stage_index(&stages, edge.destination.fragment.get())?;
        stages[source].consumers.push(destination);
    }

    // The growing order is also the queue. It preserves the previous FIFO
    // traversal of initially sorted fragments and original outgoing edges.
    let mut order = Vec::new();
    reserve(&mut order, stages.len(), work)?;
    for stage in &stages {
        work.step()?;
        if stage.incoming == 0 {
            order.push(stage.id);
        }
    }
    let mut next = 0;
    while let Some(&id) = order.get(next) {
        work.step()?;
        next += 1;
        let producer = stage_index(&stages, id)?;
        for index in 0..stages[producer].consumers.len() {
            work.step()?;
            let consumer = stages[producer].consumers[index];
            stages[consumer].incoming -= 1;
            if stages[consumer].incoming == 0 {
                order.push(stages[consumer].id);
            }
        }
    }
    if order.len() != stages.len() {
        work.flush()?;
        return Err("completed plan fragments cannot be ordered: a cycle feeds itself".into());
    }

    let mut producers = Vec::new();
    let mut terminals = Vec::new();
    reserve(&mut producers, producer_count, work)?;
    reserve(&mut terminals, stages.len() - producer_count, work)?;
    for stage in &stages {
        work.step()?;
        if stage.consumers.is_empty() {
            terminals.push(stage.id);
        } else {
            producers.push(stage.id);
        }
    }
    let anchor = match terminals.as_slice() {
        [anchor] => *anchor,
        [] => {
            work.flush()?;
            return Err("completed plan has no fragment that ends it".into());
        }
        _ => {
            work.flush()?;
            return Err(
                format!("completed plan ends in more than one fragment: {terminals:?}").into(),
            );
        }
    };
    Ok(CompletedPlanTopology {
        order,
        producers,
        result: plan.result_port().map(|result| result.fragment.get()),
        anchor,
    })
}

fn stage_index(stages: &[Stage], id: u32) -> Result<usize, PhysicalEncodeError> {
    stages
        .binary_search_by_key(&id, |stage| stage.id)
        .map_err(|_| format!("plan edge names absent fragment {id}").into())
}

fn reserve<T>(
    values: &mut Vec<T>,
    count: usize,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), CompileControlError> {
    if count == 0 {
        return Ok(());
    }
    work.flush()?;
    values
        .try_reserve_exact(count)
        .map_err(|_| CompileControlError::ResourceExhausted)?;
    work.flush()
}

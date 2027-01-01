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

//! Which scans may wait until the build side of a join was scheduled.
//!
//! A join's probe scans can start after the splits of all its build scans
//! were placed. An aggregate that completes its groups hides its scans from
//! the joins above. A producer read along several paths waits only for joins
//! that every path agrees on. Each join and probe scan is one candidate, and
//! the caller's wait graph keeps it only if it closes no cycle.

use std::rc::Rc;

use super::*;
use crate::AggregateGrouping;

/// The scans whose splits must be placed before a scan takes any.
pub type SplitPredecessors = BTreeMap<OperatorRef, BTreeSet<OperatorRef>>;

type Scans = Rc<BTreeSet<OperatorRef>>;

/// A join together with the input that builds its table.
type PendingJoins = Rc<BTreeMap<OperatorRef, OperatorRef>>;

/// One reader of an operator's rows.
#[derive(Clone, Copy)]
struct Use {
    reader: OperatorRef,
    ordinal: usize,
}

impl WaitGraph {
    /// Try every candidate in plan order on this validated graph and report
    /// the predecessors that were kept. Their waits stay in the graph.
    pub fn add_split_order_waits_observed(
        &mut self,
        fragments: &BTreeMap<FragmentId, Fragment>,
        edges: &BTreeMap<EdgeId, Edge>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<SplitPredecessors, WaitGraphError> {
        let candidates = candidates(&PlanView { fragments, edges }, work)?;
        let mut kept = SplitPredecessors::new();
        for ((_, probe), builds) in candidates {
            work.step()?;
            let waits = builds
                .iter()
                .map(|build| (WaitNode::Backpressure(probe), WaitNode::Completion(*build)))
                .collect::<Vec<_>>();
            if self
                .try_add_waits(&waits, WaitEdgeKind::SplitOrderWait, work)?
                .is_none()
            {
                kept.entry(probe)
                    .or_default()
                    .extend(builds.iter().copied());
            }
        }
        work.flush()?;
        Ok(kept)
    }
}

/// The build scans of every join above each scan, keyed by join and scan.
fn candidates(
    plan: &PlanView<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<BTreeMap<(OperatorRef, OperatorRef), Scans>, WaitGraphError> {
    let mut inputs = BTreeMap::<OperatorRef, Vec<OperatorRef>>::new();
    let mut uses = BTreeMap::<OperatorRef, Vec<Use>>::new();
    for fragment in plan.fragments.values() {
        for node in fragment.nodes().values() {
            work.step()?;
            let reader = OperatorRef {
                fragment: fragment.id(),
                node: node.id,
            };
            let mut read = Vec::with_capacity(node.inputs.len());
            for ordinal in 0..node.inputs.len() {
                work.step()?;
                read.push(plan.input(reader, ordinal)?);
            }
            if let Some((source, edge)) = plan.exchange_input(node)?
                && edge.source.port == FragmentOutputPort::Root
            {
                read.push(source);
            }
            for (ordinal, input) in read.iter().enumerate() {
                work.step()?;
                uses.entry(*input)
                    .or_default()
                    .push(Use { reader, ordinal });
            }
            inputs.insert(reader, read);
        }
    }

    // Readers come before what they read. A cycle in the data itself was
    // already refused with the plan.
    let mut unread = inputs
        .keys()
        .map(|operator| (*operator, uses.get(operator).map_or(0, Vec::len)))
        .collect::<BTreeMap<_, _>>();
    let mut order = unread
        .iter()
        .filter_map(|(operator, readers)| (*readers == 0).then_some(*operator))
        .collect::<Vec<_>>();
    let mut next = 0;
    while let Some(&reader) = order.get(next) {
        next += 1;
        for input in &inputs[&reader] {
            work.step()?;
            let left = unread
                .get_mut(input)
                .ok_or(WaitGraphError::MissingNode(*input))?;
            *left -= 1;
            if *left == 0 {
                order.push(*input);
            }
        }
    }

    let mut upstream = BTreeMap::<OperatorRef, Scans>::new();
    for operator in order.iter().rev() {
        work.step()?;
        let scans = match (&plan.node(*operator)?.kind, inputs[operator].as_slice()) {
            (NodeKind::Scan { .. }, _) => Rc::new(BTreeSet::from([*operator])),
            (_, [input]) => Rc::clone(&upstream[input]),
            (_, read) => {
                let mut scans = BTreeSet::new();
                for input in read {
                    for scan in upstream[input].iter() {
                        work.step()?;
                        scans.insert(*scan);
                    }
                }
                Rc::new(scans)
            }
        };
        upstream.insert(*operator, scans);
    }

    let mut pending = BTreeMap::<OperatorRef, PendingJoins>::new();
    let mut candidates = BTreeMap::new();
    for operator in order {
        work.step()?;
        let mut joins: Option<PendingJoins> = None;
        for Use { reader, ordinal } in uses.get(&operator).into_iter().flatten() {
            work.step()?;
            let along = joins_along(plan, *reader, *ordinal, &pending[reader])?;
            joins = Some(match joins {
                None => along,
                Some(joins) => {
                    let mut agreed = BTreeMap::new();
                    for (join, build) in joins.iter() {
                        work.step()?;
                        if along.contains_key(join) {
                            agreed.insert(*join, *build);
                        }
                    }
                    Rc::new(agreed)
                }
            });
        }
        let joins = joins.unwrap_or_default();
        if matches!(plan.node(operator)?.kind, NodeKind::Scan { .. }) {
            for (join, build) in joins.iter() {
                work.step()?;
                let builds = &upstream[build];
                if !builds.is_empty() {
                    candidates.insert((*join, operator), Rc::clone(builds));
                }
            }
        }
        pending.insert(operator, joins);
    }
    Ok(candidates)
}

/// The joins that may still hold back what `reader` reads at `ordinal`.
fn joins_along(
    plan: &PlanView<'_>,
    reader: OperatorRef,
    ordinal: usize,
    above: &PendingJoins,
) -> Result<PendingJoins, WaitGraphError> {
    let build = match &plan.node(reader)?.kind {
        NodeKind::HashJoin { build_side, .. } => build_side.input_ordinal() as usize,
        NodeKind::NestLoopJoin { .. } => 1,
        // Its groups are complete, so nothing above can run before it ends.
        NodeKind::Aggregate {
            grouping: AggregateGrouping::Complete,
            ..
        } => return Ok(PendingJoins::default()),
        _ => return Ok(Rc::clone(above)),
    };
    if ordinal == build {
        return Ok(PendingJoins::default());
    }
    let mut joins = BTreeMap::clone(above);
    joins.insert(reader, plan.input(reader, build)?);
    Ok(Rc::new(joins))
}

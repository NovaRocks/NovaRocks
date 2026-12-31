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

//! Presentation identities belong to one completed plan. Operators can refer
//! only to physical nodes, whose local IDs are scoped to their fragment.

use crate::compiler::{SqlCompileControl, SqlCompileError, SqlExplainNodeKey};
use novarocks_physical_plan::{FragmentId, NodeId, NodeKind, PhysicalPlan};
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    ops::Index,
    sync::Arc,
};

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum DisplaySource {
    Real(SqlExplainNodeKey),
    /// The physical plan represents the result by a port, outside NodeKind.
    Output(FragmentId),
}

/// The public stage number of every fragment of one plan. The fragment that
/// delivers the rows is 0, and the others follow in the order in which a
/// reader meets them from there. A fragment read in two places has one number.
//
// Design: ADR-0476 (docs/adr/ADR-0476-number-public-stages-from-the-root-of-the-plan.md)
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FragmentNumbers {
    by_fragment: BTreeMap<FragmentId, u32>,
    by_number: Box<[FragmentId]>,
}

impl FragmentNumbers {
    pub fn new(
        plan: &PhysicalPlan,
        control: &dyn PureCompileControl,
    ) -> Result<Self, SqlCompileError> {
        let missing = |what: &str| {
            SqlCompileError::Compilation(format!("Numbering plan fragments found no {what}"))
        };
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
        let root = match plan.result_port() {
            Some(port) => port.fragment,
            None => {
                let sources: BTreeSet<_> = plan
                    .edges()
                    .values()
                    .map(|edge| edge.source.fragment)
                    .collect();
                let mut ends = plan.fragments().keys().filter(|id| !sources.contains(id));
                match (ends.next(), ends.next()) {
                    (Some(&end), None) => end,
                    _ => return Err(missing("single last fragment")),
                }
            }
        };
        let mut entered = BTreeSet::new();
        let mut by_number = Vec::with_capacity(plan.fragments().len());
        let mut seen = BTreeSet::new();
        // Depth first. `None` stands for entering the fragment.
        let mut pending = vec![(root, None)];
        while let Some((id, node)) = pending.pop() {
            work.step()?;
            let fragment = plan
                .fragments()
                .get(&id)
                .ok_or_else(|| missing("source fragment"))?;
            let Some(node) = node else {
                if entered.insert(id) {
                    by_number.push(id);
                    pending.push((id, Some(fragment.root())));
                }
                continue;
            };
            if !seen.insert((id, node)) {
                continue;
            }
            let node = fragment
                .nodes()
                .get(&node)
                .ok_or_else(|| missing("input"))?;
            pending.extend(node.inputs.iter().rev().map(|&input| (id, Some(input))));
            if let NodeKind::ExchangeSource { edge, .. } = &node.kind {
                let edge = plan.edges().get(edge).ok_or_else(|| missing("edge"))?;
                pending.push((edge.source.fragment, None));
            }
        }
        work.finish()?;
        if by_number.len() != plan.fragments().len() {
            return Err(missing("way to every fragment"));
        }
        Ok(Self::in_order(by_number))
    }

    /// Numbers distinct fragments in the given order, starting with 0.
    pub fn in_order(fragments: Vec<FragmentId>) -> Self {
        Self {
            by_fragment: fragments.iter().copied().zip(0..).collect(),
            by_number: fragments.into(),
        }
    }

    pub fn get(&self, fragment: FragmentId) -> Option<u32> {
        self.by_fragment.get(&fragment).copied()
    }

    /// In the order of their numbers, starting with 0.
    pub fn fragments(&self) -> &[FragmentId] {
        &self.by_number
    }
}

/// For a fragment of the numbered plan, which always has a number.
impl Index<FragmentId> for FragmentNumbers {
    type Output = u32;

    fn index(&self, fragment: FragmentId) -> &u32 {
        &self.by_fragment[&fragment]
    }
}

/// Shared by whole-plan and individual fragment renderers. Lookups return
/// opaque strings, independent of fragment and operator numbering.
// Design: ADR-0456 (docs/adr/ADR-0456-map-display-ids-once-per-distributed-plan.md)
pub struct DisplayIndex<'a> {
    plan: &'a PhysicalPlan,
    ids: Ids,
    numbers: FragmentNumbers,
}

impl<'a> DisplayIndex<'a> {
    pub fn new(
        plan: &'a PhysicalPlan,
        control: &SqlCompileControl,
    ) -> Result<Self, SqlCompileError> {
        control.check()?;
        let mut ids = Ids::default();
        for fragment in plan.fragments().values() {
            ids.visit(
                fragment.id(),
                fragment.root(),
                |id| fragment.nodes().get(&id).map(|node| node.inputs.as_ref()),
                control,
            )?;
        }
        if let Some(port) = plan.result_port() {
            ids.assign(DisplaySource::Output(port.fragment));
        }
        let numbers = FragmentNumbers::new(plan, control)?;
        Ok(Self { plan, ids, numbers })
    }

    pub fn plan(&self) -> &'a PhysicalPlan {
        self.plan
    }

    pub fn numbers(&self) -> &FragmentNumbers {
        &self.numbers
    }

    pub fn real(&self, key: SqlExplainNodeKey) -> Option<&str> {
        self.ids.id(DisplaySource::Real(key))
    }

    pub fn root(&self, fragment: FragmentId) -> Option<&str> {
        if self
            .plan
            .result_port()
            .is_some_and(|port| port.fragment == fragment)
        {
            return self.ids.id(DisplaySource::Output(fragment));
        }
        let root = self.plan.fragments().get(&fragment)?.root();
        self.real(SqlExplainNodeKey::new(fragment, root))
    }

    pub fn source(&self, id: &str) -> Option<DisplaySource> {
        self.ids.reverse.get(id).copied()
    }
}

#[derive(Default)]
struct Ids {
    forward: HashMap<DisplaySource, Arc<str>>,
    reverse: HashMap<Arc<str>, DisplaySource>,
}

impl Ids {
    fn id(&self, source: DisplaySource) -> Option<&str> {
        self.forward.get(&source).map(AsRef::as_ref)
    }

    /// The first visit fixes the ID. Further references retain their original
    /// input positions in the plan and reuse the same entry at rendering time.
    fn assign(&mut self, source: DisplaySource) -> bool {
        let std::collections::hash_map::Entry::Vacant(slot) = self.forward.entry(source) else {
            return false;
        };
        let id = Arc::<str>::from(self.reverse.len().to_string());
        slot.insert(id.clone());
        self.reverse.insert(id, source);
        true
    }

    fn visit<'a>(
        &mut self,
        fragment: FragmentId,
        root: NodeId,
        mut inputs: impl FnMut(NodeId) -> Option<&'a [NodeId]>,
        control: &SqlCompileControl,
    ) -> Result<(), SqlCompileError> {
        // A cursor per ancestor preserves input order even on deep plans.
        let mut path = vec![std::slice::from_ref(&root).iter()];
        while let Some(cursor) = path.last_mut() {
            control.check()?;
            let Some(&node) = cursor.next() else {
                path.pop();
                continue;
            };
            let key = SqlExplainNodeKey::new(fragment, node);
            if self.assign(DisplaySource::Real(key)) {
                let children = inputs(node).ok_or_else(|| {
                    SqlCompileError::Compilation("Missing physical node in EXPLAIN fragment".into())
                })?;
                path.push(children.iter());
            }
        }
        Ok(())
    }
}

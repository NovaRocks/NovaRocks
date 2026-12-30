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

//! Owned presentation facts of a completed distributed plan. They hold no
//! executable plan, and a fragment is rendered only when somebody reads it.

use super::{
    DisplayIndex,
    facts::Facts,
    fragment, invalid,
    node::{self, Description},
    symbols::Symbols,
};
use crate::{
    compiler::{SqlCompileControl, SqlCompileError, SqlExplainNodeKey},
    explain::visibility::PlanNames,
};
use novarocks_physical_plan::{
    Fragment, FragmentId, FragmentSink, JoinKind, LimitPhase, LocalExchange, NodeId, NodeKind, PhysicalNode,
    PhysicalPlan, RowCountAssertion, RowCountAssertionSpec, SetOperationKind, SortMode,
    SummaryKind, TopNPhase,
};
use serde::{Serialize, Serializer, ser::SerializeMap};
use serde_json::{Map, Value};
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

/// The closed set of node types a plan can show. Types with a counterpart in
/// Trino use its `@type` name.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DisplayNodeKind {
    Output,
    TableScan,
    SystemRelation,
    Values,
    RemoteSource,
    Exchange,
    Filter,
    Project,
    Aggregation,
    Join,
    SemiJoin,
    Sort,
    TopNRanking,
    TopN,
    Limit,
    Window,
    RowNumber,
    PatternRecognition,
    Union,
    Intersect,
    Except,
    GroupId,
    Unnest,
    TableFunction,
    GenerateSeries,
    Scalar,
    RowCountAssertion,
    TableWriter,
    TableCommit,
    MergeProcessor,
    PositionShard,
    ContentApply,
    WriteLayoutKey,
    PersistentGroupingHash,
}

impl DisplayNodeKind {
    /// The `@type` of this node in `plan.root`.
    pub const fn type_name(self) -> &'static str {
        match self {
            Self::Output => "output",
            Self::TableScan => "tableScan",
            Self::SystemRelation => "systemRelation",
            Self::Values => "values",
            Self::RemoteSource => "remoteSource",
            Self::Exchange => "exchange",
            Self::Filter => "filter",
            Self::Project => "project",
            Self::Aggregation => "aggregation",
            Self::Join => "join",
            Self::SemiJoin => "semiJoin",
            Self::Sort => "sort",
            Self::TopNRanking => "topNRanking",
            Self::TopN => "topN",
            Self::Limit => "limit",
            Self::Window => "window",
            Self::RowNumber => "rowNumber",
            Self::PatternRecognition => "patternRecognition",
            Self::Union => "union",
            Self::Intersect => "intersect",
            Self::Except => "except",
            Self::GroupId => "groupId",
            Self::Unnest => "unnest",
            Self::TableFunction => "tableFunction",
            Self::GenerateSeries => "generateSeries",
            Self::Scalar => "scalar",
            Self::RowCountAssertion => "rowCountAssertion",
            Self::TableWriter => "tableWriter",
            Self::TableCommit => "tableCommit",
            Self::MergeProcessor => "mergeProcessor",
            Self::PositionShard => "positionShard",
            Self::ContentApply => "contentApply",
            Self::WriteLayoutKey => "writeLayoutKey",
            Self::PersistentGroupingHash => "persistentGroupingHash",
        }
    }
}

/// What an input means to the node that reads it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DisplayChildRole {
    Source,
    Left,
    Right,
    FilteringSource,
    Sources,
    /// A summary read beside the main writer results.
    Summary(SummaryKind),
}

impl DisplayChildRole {
    /// The field of `plan.root` holding this input. Summaries have none and
    /// appear only in the rendered JSON tree.
    pub const fn field(self) -> Option<&'static str> {
        match self {
            Self::Source => Some("source"),
            Self::Left => Some("left"),
            Self::Right => Some("right"),
            Self::FilteringSource => Some("filteringSource"),
            Self::Sources => Some("sources"),
            Self::Summary(_) => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DisplayChild {
    pub role: DisplayChildRole,
    node: usize,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DisplayNode {
    /// Unique in the whole plan.
    pub id: Arc<str>,
    /// `None` for the Output node, which has no physical counterpart.
    pub local: Option<NodeId>,
    pub kind: DisplayNodeKind,
    pub name: &'static str,
    /// Holds remote fragment numbers before the statement's stage offset.
    pub(super) descriptor: Map<String, Value>,
    pub(super) outputs: Vec<Value>,
    pub(super) details: Vec<String>,
    pub(super) estimate: Option<Value>,
    pub table: Option<String>,
    pub remote_sources: Vec<FragmentId>,
    /// In physical input order.
    pub children: Vec<DisplayChild>,
    /// The description is withheld or has no public form.
    pub structure_only: bool,
}

impl DisplayNode {
    fn restricted(&self) -> Self {
        Self {
            id: self.id.clone(),
            local: self.local,
            kind: self.kind,
            name: self.name,
            descriptor: structural_descriptor(self.table.as_deref(), &self.remote_sources),
            outputs: Vec::new(),
            details: Vec::new(),
            estimate: None,
            table: self.table.clone(),
            remote_sources: self.remote_sources.clone(),
            children: self.children.clone(),
            structure_only: true,
        }
    }

    fn retained_bytes(&self) -> usize {
        size_of::<Self>()
            + self.id.len()
            + map_bytes(&self.descriptor)
            + self.outputs.iter().map(value_bytes).sum::<usize>()
            + self
                .details
                .iter()
                .map(|text| size_of::<String>() + text.len())
                .sum::<usize>()
            + self.estimate.as_ref().map_or(0, value_bytes)
            + self.table.as_ref().map_or(0, String::len)
            + self.remote_sources.len() * size_of::<FragmentId>()
            + self.children.len() * size_of::<DisplayChild>()
    }
}

fn map_bytes(map: &Map<String, Value>) -> usize {
    map.iter()
        .map(|(key, value)| size_of::<String>() + key.len() + value_bytes(value))
        .sum()
}

fn value_bytes(value: &Value) -> usize {
    size_of::<Value>()
        + match value {
            Value::Null | Value::Bool(_) | Value::Number(_) => 0,
            Value::String(text) => text.len(),
            Value::Array(values) => values.iter().map(value_bytes).sum(),
            Value::Object(map) => map_bytes(map),
        }
}

pub(super) fn source_fragments(sources: &[FragmentId], stage_base: u32) -> Option<String> {
    let ids = sources
        .iter()
        .map(|id| Some(stage_base.checked_add(id.get())?.to_string()))
        .collect::<Option<Vec<_>>>()?;
    Some(format!("[{}]", ids.join(", ")))
}

fn structural_descriptor(table: Option<&str>, sources: &[FragmentId]) -> Map<String, Value> {
    let mut description = Description::default();
    if let Some(table) = table {
        description.put("table", table);
    }
    if !sources.is_empty()
        && let Some(ids) = source_fragments(sources, 0)
    {
        description.put("sourceFragmentIds", ids);
    }
    description.descriptor
}

/// One fragment, addressed by its original number.
#[derive(Clone, Debug, PartialEq)]
pub struct DisplayFragment {
    id: FragmentId,
    /// Physical nodes in the order of their local numbers, then Output.
    nodes: Box<[DisplayNode]>,
    root: usize,
    physical_root: usize,
    multicast: bool,
}

impl DisplayFragment {
    /// Build every node of one fragment. `describe` may leave a node without
    /// a description; its place in the graph does not depend on one.
    pub(super) fn build(
        index: &DisplayIndex<'_>,
        id: FragmentId,
        facts: &Facts,
        mut describe: impl FnMut(
            &Fragment,
            Option<&PhysicalNode>,
        ) -> Result<Option<Description>, SqlCompileError>,
    ) -> Result<Self, SqlCompileError> {
        let plan = index.plan();
        let fragment = plan
            .fragments()
            .get(&id)
            .ok_or_else(|| invalid("Unknown EXPLAIN fragment"))?;
        let real = |local: NodeId| index.real(SqlExplainNodeKey::new(id, local));
        let positions: BTreeMap<_, _> = fragment
            .nodes()
            .keys()
            .filter(|local| real(**local).is_some())
            .enumerate()
            .map(|(position, local)| (*local, position))
            .collect();
        let position = |local: &NodeId| {
            positions
                .get(local)
                .copied()
                .ok_or_else(|| invalid("Unknown EXPLAIN node"))
        };
        let mut nodes = Vec::with_capacity(positions.len() + 1);
        for (&local, node) in fragment.nodes() {
            let Some(display_id) = real(local) else {
                continue;
            };
            let key = SqlExplainNodeKey::new(id, local);
            let table = facts.tables.get(&key).cloned();
            let (kind, name) = structure(plan, node, table.is_some())?;
            let mut remote_sources = Vec::new();
            if let NodeKind::ExchangeSource { edge, .. } = &node.kind {
                remote_sources.push(bound_edge(plan, edge)?.source.fragment);
            }
            let children = node
                .inputs
                .iter()
                .enumerate()
                .map(|(input, child)| {
                    Ok(DisplayChild {
                        role: child_role(&node.kind, input, node.inputs.len()),
                        node: position(child)?,
                    })
                })
                .collect::<Result<_, SqlCompileError>>()?;
            let description = describe(fragment, Some(node))?;
            let structure_only = description.is_none();
            let description = description.unwrap_or_else(|| Description {
                descriptor: structural_descriptor(table.as_deref(), &remote_sources),
                ..Description::default()
            });
            nodes.push(DisplayNode {
                id: display_id.into(),
                local: Some(local),
                kind,
                name,
                descriptor: description.descriptor,
                outputs: description.outputs,
                details: description.details,
                estimate: facts.estimates.get(&key).cloned(),
                table,
                remote_sources,
                children,
                structure_only,
            });
        }
        let physical_root = position(&fragment.root())?;
        let mut root = physical_root;
        if plan.result_port().is_some_and(|port| port.fragment == id) {
            root = nodes.len();
            let description = describe(fragment, None)?;
            let structure_only = description.is_none();
            let description = description.unwrap_or_default();
            nodes.push(DisplayNode {
                id: index
                    .root(id)
                    .ok_or_else(|| invalid("Missing EXPLAIN display ID"))?
                    .into(),
                local: None,
                kind: DisplayNodeKind::Output,
                name: "Output",
                descriptor: description.descriptor,
                outputs: description.outputs,
                details: description.details,
                estimate: None,
                table: None,
                remote_sources: Vec::new(),
                children: vec![DisplayChild {
                    role: DisplayChildRole::Source,
                    node: physical_root,
                }],
                structure_only,
            });
        }
        Ok(Self {
            id,
            nodes: nodes.into(),
            root,
            physical_root,
            multicast: matches!(fragment.sink(), FragmentSink::Multicast { .. }),
        })
    }

    pub const fn id(&self) -> FragmentId {
        self.id
    }

    pub fn root(&self) -> &DisplayNode {
        &self.nodes[self.root]
    }

    pub fn child(&self, child: &DisplayChild) -> &DisplayNode {
        &self.nodes[child.node]
    }

    pub fn nodes(&self) -> &[DisplayNode] {
        &self.nodes
    }

    /// The node an operator reports for. A multicast sink is observed one past
    /// the last physical node and belongs to the root it sends.
    pub fn operator_node(&self, local: u32) -> Option<&DisplayNode> {
        let physical = || {
            self.nodes
                .iter()
                .filter_map(|node| Some((node.local?, node)))
        };
        if let Some((_, node)) = physical().find(|(id, _)| id.get() == local) {
            return Some(node);
        }
        let (last, _) = physical().next_back()?;
        (self.multicast && last.get().checked_add(1) == Some(local))
            .then(|| &self.nodes[self.physical_root])
    }

    /// `plan.root` of this fragment: the types and ids the stage page walks.
    pub fn tree(&self, stage_base: u32) -> DisplayTree<'_> {
        DisplayTree {
            fragment: self,
            node: self.root(),
            stage_base,
        }
    }

    /// `plan.jsonRepresentation` of this fragment. `stage_base` moves the
    /// fragments it reads to the public stage numbers of this execution.
    pub fn render(&self, stage_base: u32) -> Result<String, SqlCompileError> {
        let mut text = String::new();
        fragment::write(&mut text, self, stage_base, &mut || Ok(()))?;
        Ok(text)
    }

    fn restricted(&self) -> Self {
        Self {
            id: self.id,
            nodes: self.nodes.iter().map(DisplayNode::restricted).collect(),
            root: self.root,
            physical_root: self.physical_root,
            multicast: self.multicast,
        }
    }
}

/// A node with its inputs under the field names Trino gives them.
pub struct DisplayTree<'a> {
    fragment: &'a DisplayFragment,
    node: &'a DisplayNode,
    stage_base: u32,
}

impl Serialize for DisplayTree<'_> {
    #[recursive::recursive]
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut tree = serializer.serialize_map(None)?;
        tree.serialize_entry("@type", self.node.kind.type_name())?;
        tree.serialize_entry("id", &*self.node.id)?;
        if !self.node.remote_sources.is_empty() {
            let ids: Vec<_> = self
                .node
                .remote_sources
                .iter()
                .map(|id| self.stage_base.saturating_add(id.get()).to_string())
                .collect();
            tree.serialize_entry("sourceFragmentIds", &ids)?;
        }
        let input = |child: &DisplayChild| DisplayTree {
            fragment: self.fragment,
            node: self.fragment.child(child),
            stage_base: self.stage_base,
        };
        let mut sources = Vec::new();
        for child in &self.node.children {
            match child.role.field() {
                None => {}
                Some("sources") => sources.push(input(child)),
                Some(field) => tree.serialize_entry(field, &input(child))?,
            }
        }
        if !sources.is_empty() {
            tree.serialize_entry("sources", &sources)?;
        }
        tree.end()
    }
}

/// Everything the statement detail may show of one plan.
#[derive(Clone, Debug, PartialEq)]
pub struct PlanDisplay {
    fragments: Arc<BTreeMap<FragmentId, DisplayFragment>>,
}

impl PlanDisplay {
    pub fn fragment(&self, id: FragmentId) -> Option<&DisplayFragment> {
        self.fragments.get(&id)
    }

    pub fn fragments(&self) -> impl Iterator<Item = &DisplayFragment> {
        self.fragments.values()
    }

    /// Node types and ids, edges and scanned table names only.
    pub fn restricted(&self) -> Self {
        Self {
            fragments: Arc::new(
                self.fragments
                    .iter()
                    .map(|(id, fragment)| (*id, fragment.restricted()))
                    .collect(),
            ),
        }
    }

    pub fn retained_bytes(&self) -> usize {
        self.fragments
            .values()
            .map(|fragment| {
                size_of::<DisplayFragment>()
                    + fragment
                        .nodes
                        .iter()
                        .map(DisplayNode::retained_bytes)
                        .sum::<usize>()
            })
            .sum()
    }
}

/// A display before its statement's submitter has been checked. Only
/// `publish` leaves this type, and it withholds every description until the
/// submitter is known to see the names used in them.
#[derive(Clone, Debug)]
pub struct PlanDisplayDraft {
    display: PlanDisplay,
    /// `None` once the descriptions are withheld for good.
    names: Option<Arc<PlanNames>>,
    /// Shared by the clones: they belong to one plan of one statement.
    visible: Arc<AtomicBool>,
}

impl PlanDisplayDraft {
    /// `policy_applied` says that a row filter or column mask took part in
    /// this plan. An optimized expression can then stand on any node.
    pub(crate) fn new(
        plan: &PhysicalPlan,
        facts: Facts,
        policy_applied: bool,
    ) -> Result<Self, SqlCompileError> {
        let control = SqlCompileControl::unbounded();
        let index = DisplayIndex::new(plan, &control)?;
        let symbols = if policy_applied {
            None
        } else {
            Symbols::new(plan, &facts, &control).ok()
        };
        let mut fragments = BTreeMap::new();
        for &id in plan.fragments().keys() {
            let fragment = DisplayFragment::build(&index, id, &facts, |fragment, node| {
                let Some(symbols) = &symbols else {
                    return Ok(None);
                };
                Ok(match (node, plan.result_port()) {
                    (Some(node), _) => {
                        node::describe(fragment, node, symbols, &facts, &control).ok()
                    }
                    (None, Some(port)) => node::output(port, symbols).ok(),
                    (None, None) => None,
                })
            })?;
            fragments.insert(id, fragment);
        }
        let display = PlanDisplay {
            fragments: Arc::new(fragments),
        };
        Ok(Self {
            display,
            names: (!policy_applied).then(|| Arc::new(facts.names)),
            visible: Arc::default(),
        })
    }

    /// The names the submitter must be able to see.
    pub fn names(&self) -> Option<&PlanNames> {
        self.names.as_deref()
    }

    /// The submitter can see every name returned by `names`.
    pub fn allow(&self) {
        if self.names.is_some() {
            self.visible.store(true, Ordering::Release);
        }
    }

    pub fn publish(&self) -> PlanDisplay {
        if self.visible.load(Ordering::Acquire) {
            self.display.clone()
        } else {
            self.display.restricted()
        }
    }
}

pub(super) fn bound_edge<'a>(
    plan: &'a PhysicalPlan,
    edge: &novarocks_physical_plan::EdgeId,
) -> Result<&'a novarocks_physical_plan::Edge, SqlCompileError> {
    plan.edges()
        .get(edge)
        .ok_or_else(|| invalid("Unbound exchange in distributed EXPLAIN"))
}

/// Type and name come from the physical variant alone, so they can be shown
/// when the expressions of the node cannot.
pub(super) fn structure(
    plan: &PhysicalPlan,
    node: &PhysicalNode,
    has_table: bool,
) -> Result<(DisplayNodeKind, &'static str), SqlCompileError> {
    use DisplayNodeKind as K;
    Ok(match &node.kind {
        NodeKind::SystemRelation { .. } if !has_table => (K::SystemRelation, "SystemRelation"),
        NodeKind::Scan { .. } | NodeKind::SystemRelation { .. } => (K::TableScan, "TableScan"),
        NodeKind::ExchangeSource { edge, .. } => {
            let merges = bound_edge(plan, edge)?.merge_keys.is_some();
            (
                K::RemoteSource,
                if merges {
                    "RemoteMerge"
                } else {
                    "RemoteSource"
                },
            )
        }
        NodeKind::LocalExchange(LocalExchange::MergeLanes { .. }) => (K::Exchange, "LocalMerge"),
        NodeKind::LocalExchange(_) => (K::Exchange, "LocalExchange"),
        NodeKind::Filter { .. } => (K::Filter, "Filter"),
        NodeKind::Project { .. } => (K::Project, "Project"),
        NodeKind::HashJoin { kind, .. } | NodeKind::NestLoopJoin { kind, .. } => join(*kind),
        NodeKind::Aggregate { .. } => (K::Aggregation, "Aggregate"),
        NodeKind::Sort { mode, .. } => match mode {
            SortMode::Global | SortMode::Analytic { .. } => (K::Sort, "Sort"),
            SortMode::Lanes => (K::Sort, "PartialSort"),
            SortMode::PartitionTopN { .. } => (K::TopNRanking, "TopNRanking"),
        },
        NodeKind::TopN { phase, .. } => (K::TopN, top_n_name(*phase)),
        NodeKind::Limit { limit, phase, .. } => (K::Limit, limit_name(*phase, *limit)),
        NodeKind::Window(_) => (K::Window, "Window"),
        NodeKind::RowPattern(_) => (K::PatternRecognition, "PatternRecognition"),
        NodeKind::RowNumber(_) => (K::RowNumber, "RowNumber"),
        NodeKind::SetOp { kind, .. } => match kind {
            SetOperationKind::UnionAll => (K::Union, "Union"),
            SetOperationKind::Intersect => (K::Intersect, "Intersect"),
            SetOperationKind::IntersectAll => (K::Intersect, "IntersectAll"),
            SetOperationKind::Except => (K::Except, "Except"),
            SetOperationKind::ExceptAll => (K::Except, "ExceptAll"),
        },
        NodeKind::Values { .. } => (K::Values, "Values"),
        NodeKind::Repeat { .. } => (K::GroupId, "GroupId"),
        NodeKind::GenerateSeries { .. } => (K::GenerateSeries, "GenerateSeries"),
        NodeKind::TableFunction { function, .. } => {
            let unnest = node::function_name(&function.function_id).ok() == Some("unnest");
            (
                if unnest { K::Unnest } else { K::TableFunction },
                "TableFunction",
            )
        }
        NodeKind::AssertOneRow(spec) => {
            let scalar = matches!(
                spec,
                RowCountAssertionSpec::Global {
                    comparison: RowCountAssertion::ScalarSubquery,
                    ..
                }
            );
            (
                if scalar {
                    K::Scalar
                } else {
                    K::RowCountAssertion
                },
                "RowCountAssertion",
            )
        }
        NodeKind::TableWriter { .. } => (K::TableWriter, "TableWriter"),
        NodeKind::TableFinish(_) => (K::TableCommit, "TableFinish"),
        NodeKind::ChangeEventExpand { .. } => (K::MergeProcessor, "ChangeEventExpand"),
        NodeKind::PositionShard(_) => (K::PositionShard, "PositionShard"),
        NodeKind::ContentApply(_) => (K::ContentApply, "ContentApply"),
        NodeKind::WriteLayoutKey { .. } => (K::WriteLayoutKey, "WriteLayoutKey"),
        NodeKind::PersistentGroupingHash { .. } => {
            (K::PersistentGroupingHash, "PersistentGroupingHash")
        }
    })
}

pub(super) const fn top_n_name(phase: TopNPhase) -> &'static str {
    match phase {
        TopNPhase::Partial => "TopNPartial",
        TopNPhase::Single | TopNPhase::Final => "TopN",
    }
}

pub(super) const fn limit_name(phase: LimitPhase, limit: Option<u64>) -> &'static str {
    match (phase, limit) {
        (_, None) => "Offset",
        (LimitPhase::Partial { .. }, Some(_)) => "LimitPartial",
        (_, Some(_)) => "Limit",
    }
}

const fn join(kind: JoinKind) -> (DisplayNodeKind, &'static str) {
    use DisplayNodeKind::{Join, SemiJoin};
    match kind {
        JoinKind::Cross => (Join, "CrossJoin"),
        JoinKind::Inner => (Join, "InnerJoin"),
        JoinKind::LeftOuter => (Join, "LeftJoin"),
        JoinKind::RightOuter => (Join, "RightJoin"),
        JoinKind::FullOuter => (Join, "FullJoin"),
        JoinKind::LeftSemi => (SemiJoin, "SemiJoin"),
        JoinKind::RightSemi => (SemiJoin, "RightSemiJoin"),
        JoinKind::LeftAnti => (SemiJoin, "AntiJoin"),
        JoinKind::RightAnti => (SemiJoin, "RightAntiJoin"),
        JoinKind::LeftMark => (SemiJoin, "MarkJoin"),
        JoinKind::NullAwareLeftAnti => (SemiJoin, "NullAwareAntiJoin"),
    }
}

/// The preserved side of a semi join is its source on either input.
fn child_role(kind: &NodeKind, input: usize, inputs: usize) -> DisplayChildRole {
    use DisplayChildRole as R;
    match kind {
        NodeKind::HashJoin { kind, .. } | NodeKind::NestLoopJoin { kind, .. } => {
            let [first, second] = match kind {
                JoinKind::Cross
                | JoinKind::Inner
                | JoinKind::LeftOuter
                | JoinKind::RightOuter
                | JoinKind::FullOuter => [R::Left, R::Right],
                JoinKind::LeftSemi
                | JoinKind::LeftAnti
                | JoinKind::LeftMark
                | JoinKind::NullAwareLeftAnti => [R::Source, R::FilteringSource],
                JoinKind::RightSemi | JoinKind::RightAnti => [R::FilteringSource, R::Source],
            };
            if input == 0 { first } else { second }
        }
        NodeKind::SetOp { .. } | NodeKind::LocalExchange(_) => R::Sources,
        NodeKind::TableFinish(spec) => SummaryKind::ALL
            .into_iter()
            .find(|kind| {
                spec.inputs
                    .summaries
                    .get(*kind)
                    .is_some_and(|ordinal| *ordinal as usize == input)
            })
            .map_or(R::Source, R::Summary),
        _ if inputs > 1 => R::Sources,
        _ => R::Source,
    }
}

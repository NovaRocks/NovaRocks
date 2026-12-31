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

//! EXPLAIN over a completed plan, as the operator tree a reader expects.
//!
//! What EXPLAIN is for is seeing the operators: which relations are read, in
//! what order they are joined, where the rows are exchanged. That is what the
//! sealed planner printed and what plan-shape assertions are written against,
//! so it is what this prints -- from the completed plan, which is now where
//! those facts live. The plan contract itself -- value and expression
//! definitions, partition spaces, filter attachments, cut evidence -- is a
//! different question with its own level, in [`super::completed`].
//!
//! Names come from the plan's own display annotations. A value the statement
//! named is printed by that name; one it did not is printed by its identity,
//! which is the only honest thing to call it.

use std::fmt::{self, Display, Write as _};

use super::completed::{ExplainRenderBudget, ExplainRenderOutput, RenderDiagnostic};

use arrow::datatypes::DataType;
use novarocks_physical_plan::{
    AnnotationSubject, Distribution, Fragment, FragmentId, FragmentSink, NodeId, PhysicalNode,
    PhysicalPlan, PlanAnnotation, Relation, SortExpr, ValueId,
};

use crate::common::negation::{NegatedOperand, is_negation, write_negation};
use crate::compiler::{ConnectorFilterDisplays, SqlCompileError, SqlDisplayAnnotation};
use crate::explain::ExplainLevel;
use novarocks_expression_types::{BoundExprSet, ExprId, ExprKind, RootOrdinal};

/// One completed plan, printed as its operator tree.
pub fn render_completed_plan_tree(
    plan: &PhysicalPlan,
    level: ExplainLevel,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<String>, SqlCompileError> {
    render_completed_plan_tree_with_display(
        plan,
        false,
        &[],
        level,
        ExplainRenderBudget::default(),
        control,
    )
}

/// Render the completed operator tree with the FE evidence from this plan.
pub fn render_completed_plan_tree_with_display(
    plan: &PhysicalPlan,
    explicit_concurrency: bool,
    display: &[SqlDisplayAnnotation],
    level: ExplainLevel,
    budget: ExplainRenderBudget,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<String>, SqlCompileError> {
    let mut out = ExplainRenderOutput::new_observed(budget, control)?;
    let mut path = Vec::new();
    let mut context = TreeContext::new_observed(plan, level, &mut out, Some(control), &mut path)?;
    context.connector_filters = display
        .iter()
        .find_map(SqlDisplayAnnotation::connector_filters);
    let result: Result<(), SqlCompileError> = (|| {
        context.render_runtime_filters(&mut out)?;
        for (display_id, fragment_id) in context.fragment_order().enumerate() {
            let Some(fragment) = plan.fragments().get(&fragment_id) else {
                continue;
            };
            if context.detailed() {
                out.push(format_args!("PLAN FRAGMENT {display_id}"))?;
                out.push(format_args!("  OUTPUT EXPRS: *"))?;
                out.push(format_args!(
                    "  STAGE PLACEMENT: {}",
                    super::completed::StagePlacementDisplay(fragment.stage_placement())
                ))?;
                let dop = fragment.dop_domain();
                let class = if dop.max == 1 {
                    "single"
                } else if dop.min > 1 {
                    "multiple"
                } else {
                    "auto"
                };
                let minimum = if dop.min > 1 {
                    format!(", min={}", dop.min)
                } else {
                    String::new()
                };
                let maximum = if dop.max > 1
                    && (explicit_concurrency || dop.max < novarocks_physical_plan::MAX_PIPELINE_DOP)
                {
                    format!(", max={}", dop.max)
                } else {
                    String::new()
                };
                let alignment = if dop.requires_power_of_two {
                    ", power-of-two=true"
                } else {
                    ""
                };
                out.push(format_args!(
                    "  DRIVER DOMAIN: {class}{minimum}{maximum}{alignment}"
                ))?;
                let distribution = fragment
                    .nodes()
                    .get(&fragment.root())
                    .map_or(&Distribution::Unconstrained, |node| {
                        &node.output_properties.distribution
                    });
                out.push(format_args!(
                    "  PARTITION: {}",
                    context.distribution_label(fragment_id, distribution)
                ))?;
                context.render_sink(fragment, &mut out)?;
            }
            context.render_fragment(fragment, &mut path, &mut out)?;
        }
        Ok(())
    })();
    if let Some(error) = context
        .diagnostic
        .as_ref()
        .and_then(RenderDiagnostic::take_error)
    {
        return Err(error);
    }
    result?;
    out.finish_observed()
}

#[cfg(test)]
fn render_tree_with_budget(
    plan: &PhysicalPlan,
    level: ExplainLevel,
    budget: ExplainRenderBudget,
) -> Result<Vec<String>, SqlCompileError> {
    render_completed_plan_tree_with_display(
        plan,
        false,
        &[],
        level,
        budget,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
}

fn fragment_order(plan: &PhysicalPlan) -> impl Iterator<Item = FragmentId> + '_ {
    let root = plan
        .result_port()
        .map(|port| port.fragment)
        .or_else(|| plan.fragments().keys().next().copied());
    root.into_iter().chain(
        plan.fragments()
            .keys()
            .copied()
            .filter(move |fragment| Some(*fragment) != root),
    )
}

struct Text<F>(F);
fn text<F>(render: F) -> Text<F>
where
    F: Fn(&mut fmt::Formatter<'_>) -> fmt::Result,
{
    Text(render)
}
impl<F> Display for Text<F>
where
    F: Fn(&mut fmt::Formatter<'_>) -> fmt::Result,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        (self.0)(f)
    }
}
struct Joined<'a, T, F> {
    items: &'a [T],
    separator: &'static str,
    render: F,
}
fn joined<'a, T, F>(items: &'a [T], separator: &'static str, render: F) -> Joined<'a, T, F>
where
    F: Fn(&T, &mut fmt::Formatter<'_>) -> fmt::Result,
{
    Joined {
        items,
        separator,
        render,
    }
}
impl<T, F> Display for Joined<'_, T, F>
where
    F: Fn(&T, &mut fmt::Formatter<'_>) -> fmt::Result,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, item) in self.items.iter().enumerate() {
            if index != 0 {
                f.write_str(self.separator)?;
            }
            (self.render)(item, f)?;
        }
        Ok(())
    }
}
#[derive(Clone, Copy)]
struct ValueName<'a> {
    name: Option<&'a str>,
    value: ValueId,
}
impl ValueName<'_> {
    fn column(mut self) -> Self {
        self.name = self
            .name
            .map(|name| name.rsplit_once('.').map_or(name, |(_, column)| column));
        self
    }
}
impl Display for ValueName<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.name {
            Some(name) => f.write_str(name),
            None => write!(f, "v{}", self.value.get()),
        }
    }
}
#[derive(Clone, Copy)]
struct Indent(usize);
impl Display for Indent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for _ in 0..self.0 {
            f.write_str("  ")?;
        }
        Ok(())
    }
}
struct Uppercase<'a>(&'a str);
impl Display for Uppercase<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for character in self.0.chars().flat_map(char::to_uppercase) {
            f.write_char(character)?;
        }
        Ok(())
    }
}

/// Emit an expression once while comparing its emitted bytes with the alias.
/// The bounded output owns the only formatting pass; a refused write stops
/// comparison and expression traversal together.
struct ProjectExpressionDisplay<'a, D> {
    expression: D,
    name: ValueName<'a>,
}
impl<D: Display> Display for ProjectExpressionDisplay<'_, D> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut fallback = [0u8; 16];
        let expected = match self.name.name {
            Some(name) => name,
            None => {
                // A value ID is u32, so its name is at most 11 ASCII bytes.
                struct Fixed<'a> {
                    bytes: &'a mut [u8],
                    len: usize,
                }
                impl fmt::Write for Fixed<'_> {
                    fn write_str(&mut self, value: &str) -> fmt::Result {
                        let end = self.len + value.len();
                        self.bytes
                            .get_mut(self.len..end)
                            .ok_or(fmt::Error)?
                            .copy_from_slice(value.as_bytes());
                        self.len = end;
                        Ok(())
                    }
                }
                let mut output = Fixed {
                    bytes: &mut fallback,
                    len: 0,
                };
                write!(&mut output, "{}", self.name)?;
                let len = output.len;
                std::str::from_utf8(&fallback[..len]).map_err(|_| fmt::Error)?
            }
        };
        struct ComparingWrite<'a, 'b, 'c> {
            formatter: &'a mut fmt::Formatter<'b>,
            remaining: Option<&'c str>,
        }
        impl fmt::Write for ComparingWrite<'_, '_, '_> {
            fn write_str(&mut self, value: &str) -> fmt::Result {
                self.formatter.write_str(value)?;
                self.remaining = self
                    .remaining
                    .and_then(|remaining| remaining.strip_prefix(value));
                Ok(())
            }
        }
        let equal = {
            let mut output = ComparingWrite {
                formatter,
                remaining: Some(expected),
            };
            write!(&mut output, "{}", self.expression)?;
            output.remaining == Some("")
        };
        if !equal {
            write!(formatter, " AS {}", self.name)?;
        }
        Ok(())
    }
}

const SOURCE_INDEX_BYTES: usize = 4 * 1024 * 1024;

fn source_refusal() -> SqlCompileError {
    SqlCompileError::InvalidRequest(
        "EXPLAIN tree exceeds its source workspace or depth bound".into(),
    )
}

// One key-sorted slot per node. The traversal state also detects a back edge
// without allocating a pending input queue or an ancestor set.
struct DisplayNode {
    key: (FragmentId, NodeId),
    display: usize,
    active: bool,
}

struct TreeContext<'a> {
    plan: &'a PhysicalPlan,
    level: ExplainLevel,
    // Stable sorting preserves the old first node annotation / last value
    // annotation rules. The strings remain borrowed from the frozen plan.
    node_annotations: Vec<&'a PlanAnnotation>,
    value_names: Vec<&'a PlanAnnotation>,
    display_ids: Vec<DisplayNode>,
    diagnostic: Option<RenderDiagnostic<'a>>,
    connector_filters: Option<&'a ConnectorFilterDisplays>,
}

fn annotation_key(annotation: &PlanAnnotation) -> (FragmentId, u32) {
    match annotation.subject {
        AnnotationSubject::Node(fragment, node) => (fragment, node.get()),
        AnnotationSubject::Value(fragment, value) => (fragment, value.get()),
        _ => unreachable!("only node/value annotations enter their indexes"),
    }
}

fn reserve_exact<T>(count: usize) -> Result<Vec<T>, SqlCompileError> {
    let mut values = Vec::new();
    values
        .try_reserve_exact(count)
        .map_err(|_| source_refusal())?;
    if values.capacity() != count {
        return Err(source_refusal());
    }
    Ok(values)
}

struct TreeFrame<'a> {
    node: NodeId,
    children: std::slice::Iter<'a, NodeId>,
}

enum TreeVisit {
    Enter { node: NodeId, depth: usize },
    Exit(NodeId),
}

/// Follow one input cursor per ancestor. The caller reserves the fragment's
/// actual number of nodes once, and the numbering pass checks for back edges.
fn walk_tree<'a>(
    root: NodeId,
    path: &mut Vec<TreeFrame<'a>>,
    inputs: &impl Fn(NodeId) -> Option<&'a [NodeId]>,
    mut visit: impl FnMut(TreeVisit) -> Result<bool, SqlCompileError>,
) -> Result<(), SqlCompileError> {
    let mut next = Some(root);
    loop {
        if let Some(node) = next.take() {
            if visit(TreeVisit::Enter {
                node,
                depth: path.len(),
            })? {
                if path.len() == path.capacity() {
                    return Err(source_refusal());
                }
                path.push(TreeFrame {
                    node,
                    children: inputs(node).unwrap_or_default().iter(),
                });
            }
        } else if let Some(frame) = path.last_mut() {
            if let Some(child) = frame.children.next() {
                next = Some(*child);
            } else {
                let finished = frame.node;
                path.pop();
                visit(TreeVisit::Exit(finished))?;
            }
        } else {
            return Ok(());
        }
    }
}

fn assign_display_ids<'a>(
    entries: &mut [DisplayNode],
    fragment: FragmentId,
    root: NodeId,
    next: &mut usize,
    inputs: &impl Fn(NodeId) -> Option<&'a [NodeId]>,
    path: &mut Vec<TreeFrame<'a>>,
    out: &mut ExplainRenderOutput,
) -> Result<(), SqlCompileError> {
    walk_tree(root, path, inputs, |visit| {
        let (node, exiting) = match visit {
            TreeVisit::Enter { node, .. } => (node, false),
            TreeVisit::Exit(node) => (node, true),
        };
        out.observe()?;
        let Ok(index) = entries.binary_search_by_key(&(fragment, node), |entry| entry.key) else {
            return Ok(false);
        };
        let entry = &mut entries[index];
        if exiting {
            entry.active = false;
            return Ok(false);
        }
        if entry.active {
            return Err(source_refusal());
        }
        // Preserve the original DFS numbering of a shared input: its latest
        // encounter names it with the current next ID without expanding again.
        let descend = entry.display == usize::MAX;
        entry.display = *next;
        if descend {
            entry.active = true;
            *next += 1;
        }
        Ok(descend)
    })
}

impl<'a> TreeContext<'a> {
    #[cfg(test)]
    fn new(plan: &'a PhysicalPlan, level: ExplainLevel) -> Result<Self, SqlCompileError> {
        let mut out = ExplainRenderOutput::new(ExplainRenderBudget::default());
        Self::new_observed(plan, level, &mut out, None, &mut Vec::new())
    }

    fn new_observed(
        plan: &'a PhysicalPlan,
        level: ExplainLevel,
        out: &mut ExplainRenderOutput<'_>,
        diagnostic_control: Option<&'a dyn novarocks_scalar_types::PureCompileControl>,
        path: &mut Vec<TreeFrame<'a>>,
    ) -> Result<Self, SqlCompileError> {
        let mut node_count = 0usize;
        let mut largest_fragment = 0;
        for fragment in plan.fragments().values() {
            out.observe()?;
            let nodes = fragment.nodes().len();
            largest_fragment = largest_fragment.max(nodes);
            node_count = node_count.checked_add(nodes).ok_or_else(source_refusal)?;
        }
        let mut nodes = 0usize;
        let mut values = 0usize;
        for annotation in plan.annotations() {
            out.observe()?;
            match annotation.subject {
                AnnotationSubject::Node(..) => nodes += 1,
                AnnotationSubject::Value(..) if annotation.key.as_ref() == "sql.display_name" => {
                    values += 1
                }
                _ => {}
            }
        }
        // Two reference capacities include stable-sort scratch. All indexing
        // is admitted before allocating. Together with the output collector's
        // <=16 MiB payload/copy peak, <=3 MiB old/new line headers and <=4 MiB
        // per-line allocation allowance, the 4 MiB index and the reusable
        // path (at most 2 MiB, one frame per node in the largest fragment)
        // leave space for formatter adapters in the 32 MiB source workspace.
        let bytes = nodes
            .checked_add(values)
            .and_then(|n| n.checked_mul(2 * size_of::<&PlanAnnotation>()))
            .and_then(|n| {
                node_count
                    .checked_mul(size_of::<DisplayNode>())
                    .and_then(|m| n.checked_add(m))
            })
            .ok_or_else(source_refusal)?;
        if bytes > SOURCE_INDEX_BYTES || node_count > 65_536 {
            return Err(source_refusal());
        }
        *path = reserve_exact(largest_fragment)?;
        let mut node_annotations = reserve_exact(nodes)?;
        let mut value_names = reserve_exact(values)?;
        for annotation in plan.annotations() {
            out.observe()?;
            match annotation.subject {
                AnnotationSubject::Node(..) => node_annotations.push(annotation),
                AnnotationSubject::Value(..) if annotation.key.as_ref() == "sql.display_name" => {
                    value_names.push(annotation)
                }
                _ => {}
            }
        }
        out.observe()?;
        node_annotations.sort_by_key(|annotation| annotation_key(annotation));
        value_names.sort_by_key(|annotation| annotation_key(annotation));
        out.observe()?;
        let mut display_ids = reserve_exact(node_count)?;
        for (fragment, definition) in plan.fragments() {
            for node in definition.nodes().keys() {
                out.observe()?;
                display_ids.push(DisplayNode {
                    key: (*fragment, *node),
                    display: usize::MAX,
                    active: false,
                });
            }
        }
        let mut context = Self {
            plan,
            level,
            node_annotations,
            value_names,
            display_ids,
            diagnostic: diagnostic_control.map(RenderDiagnostic::new),
            connector_filters: None,
        };
        let mut next = 0;
        // Iterate the borrowed plan so the context remains mutable while IDs
        // are assigned. No fragment-order Vec or distribution clone exists.
        for fragment_id in fragment_order(plan) {
            out.observe()?;
            if let Some(fragment) = plan.fragments().get(&fragment_id) {
                assign_display_ids(
                    &mut context.display_ids,
                    fragment.id(),
                    fragment.root(),
                    &mut next,
                    &|node| fragment.nodes().get(&node).map(|node| node.inputs.as_ref()),
                    path,
                    out,
                )?;
            }
        }
        Ok(context)
    }

    fn display_id(&self, fragment: FragmentId, node: NodeId) -> usize {
        self.display_ids
            .binary_search_by_key(&(fragment, node), |entry| entry.key)
            .ok()
            .map(|index| self.display_ids[index].display)
            .filter(|id| *id != usize::MAX)
            .unwrap_or(node.get() as usize)
    }

    const fn detailed(&self) -> bool {
        !matches!(self.level, ExplainLevel::Normal)
    }

    /// Levels that describe how a node will be executed.
    const fn verbose(&self) -> bool {
        matches!(
            self.level,
            ExplainLevel::Verbose | ExplainLevel::Analyze { .. }
        )
    }

    /// The fragment that delivers the statement's rows first, then the rest.
    ///
    /// A reader follows the plan from what it answers back to what it reads,
    /// and the numbering is the reader's, not the plan's.
    fn fragment_order(&self) -> impl Iterator<Item = FragmentId> + '_ {
        fragment_order(self.plan)
    }

    fn node_annotation(&self, fragment: FragmentId, node: NodeId, key: &str) -> Option<&'a str> {
        let index = self
            .node_annotations
            .partition_point(|a| annotation_key(a) < (fragment, node.get()));
        self.node_annotations[index..]
            .iter()
            .take_while(|a| annotation_key(a) == (fragment, node.get()))
            .find(|a| a.key.as_ref() == key)
            .map(|a| a.value.as_ref())
    }

    fn value_name(&self, fragment: FragmentId, value: ValueId) -> ValueName<'a> {
        let end = self
            .value_names
            .partition_point(|a| annotation_key(a) <= (fragment, value.get()));
        let name = end
            .checked_sub(1)
            .and_then(|index| self.value_names.get(index))
            .filter(|a| annotation_key(a) == (fragment, value.get()))
            .map(|a| a.value.as_ref());
        ValueName { name, value }
    }

    /// Render each channel's purpose and the producer and consumer expressions
    /// that connect it to the operator tree.
    fn render_runtime_filters(&self, out: &mut ExplainRenderOutput) -> Result<(), SqlCompileError> {
        use novarocks_physical_plan::RuntimeFilterDomain;

        if !self.detailed() || self.plan.runtime_filters().is_empty() {
            return Ok(());
        }
        out.push(format_args!("RUNTIME FILTER GRAPH"))?;
        for filter in self.plan.runtime_filters().values() {
            out.push(format_args!(
                "  {} channel {}",
                super::runtime_filter_purpose(filter),
                filter.id.get(),
            ))?;
            if let RuntimeFilterDomain::Ordered { key, inclusive, .. } = &filter.domain {
                out.push(format_args!(
                    "    domain = OrderedBound(key={} {} NULLS {}, inclusive={inclusive})",
                    key.ty.data_type(),
                    match key.direction {
                        novarocks_physical_plan::SortDirection::Ascending => "ASC",
                        novarocks_physical_plan::SortDirection::Descending => "DESC",
                    },
                    match key.null_ordering {
                        novarocks_physical_plan::NullOrdering::First => "FIRST",
                        novarocks_physical_plan::NullOrdering::Last => "LAST",
                    }
                ))?;
            }
            let producer = &filter.producer;
            out.push(format_args!(
                "    producer binding {}, fragment = {}, node = {}, expr = ({})",
                filter.id.get(),
                producer.endpoint.fragment.get(),
                self.display_id(producer.endpoint.fragment, producer.endpoint.node),
                self.endpoint_text(&producer.endpoint)
            ))?;
            for consumer in filter.consumers.iter() {
                out.push(format_args!(
                    "    consumer binding {}, fragment = {}, node = {}, expr = ({}), activation = {}",
                    filter.id.get(),
                    consumer.endpoint.fragment.get(),
                    self.display_id(consumer.endpoint.fragment, consumer.endpoint.node),
                    self.endpoint_text(&consumer.endpoint),
                    activation_text(&consumer.activation)
                ))?;
            }
        }
        Ok(())
    }

    /// The values one end of a filter is bound to, streamed into its line.
    fn endpoint_text<'b>(
        &'b self,
        endpoint: &'b novarocks_physical_plan::RuntimeFilterEndpoint,
    ) -> impl Display + 'b {
        joined(&endpoint.values, ", ", move |value, f| {
            self.value_name(endpoint.fragment, *value).fmt(f)
        })
    }

    fn render_sink(
        &self,
        fragment: &Fragment,
        out: &mut ExplainRenderOutput,
    ) -> Result<(), SqlCompileError> {
        match fragment.sink() {
            FragmentSink::Stream { edge } => self.render_edge_sink(*edge, out)?,
            FragmentSink::Multicast { edges } => {
                for edge in edges.iter() {
                    self.render_edge_sink(*edge, out)?;
                }
            }
            FragmentSink::Router { routes, .. } => {
                for route in routes.iter() {
                    self.render_edge_sink(route.edge, out)?;
                }
            }
            FragmentSink::Result | FragmentSink::RootResult(_) | FragmentSink::Noop => {}
        }
        for summary in fragment.summaries() {
            self.render_edge_sink(summary.edge, out)?;
        }
        Ok(())
    }

    fn render_edge_sink(
        &self,
        edge: novarocks_physical_plan::EdgeId,
        out: &mut ExplainRenderOutput,
    ) -> Result<(), SqlCompileError> {
        let Some(edge) = self.plan.edges().get(&edge) else {
            return Ok(());
        };
        out.push(format_args!("  STREAM DATA SINK"))?;
        match edge.role {
            novarocks_physical_plan::OutputRole::Relational => {}
            novarocks_physical_plan::OutputRole::ConnectorRoute { target } => {
                out.push(format_args!(
                    "    ROLE: connector-route(target={})",
                    target.get()
                ))?;
            }
            novarocks_physical_plan::OutputRole::PositionShards { target, .. } => {
                out.push(format_args!(
                    "    ROLE: position-shards(target={})",
                    target.get()
                ))?;
            }
            novarocks_physical_plan::OutputRole::Summary(kind) => {
                out.push(format_args!(
                    "    ROLE: summary({}: {})",
                    kind,
                    joined(kind.fields(), ", ", |field, f| f.write_str(field.name()))
                ))?;
            }
            novarocks_physical_plan::OutputRole::WriterResults => {
                out.push(format_args!(
                    "    ROLE: writer-results(physical-received-rows, commit-fragments)"
                ))?;
            }
        }
        out.push(format_args!(
            "    EXCHANGE ID: {}",
            self.display_id(edge.destination.fragment, edge.destination.node)
        ))?;
        out.push(format_args!(
            "    PARTITION: {}",
            self.distribution_label(edge.destination.fragment, &edge.partitioning.destination)
        ))?;
        Ok(())
    }

    fn render_fragment(
        &self,
        fragment: &'a Fragment,
        path: &mut Vec<TreeFrame<'a>>,
        out: &mut ExplainRenderOutput,
    ) -> Result<(), SqlCompileError> {
        walk_tree(
            fragment.root(),
            path,
            &|node| fragment.nodes().get(&node).map(|node| node.inputs.as_ref()),
            |visit| {
                let TreeVisit::Enter { node, depth } = visit else {
                    return Ok(false);
                };
                out.ensure_prefix_fits(depth * 2)?;
                let pad = Indent(depth);
                let Some(definition) = fragment.nodes().get(&node) else {
                    out.push(format_args!("{pad}{}:UNKNOWN", node.get()))?;
                    return Ok(false);
                };
                self.render_node_lines(fragment, definition, pad, out)?;
                Ok(true)
            },
        )
    }

    /// A node's own line, then what the optimizer estimated for it.
    fn node_line(
        &self,
        fragment: &Fragment,
        node: &PhysicalNode,
        pad: Indent,
        out: &mut ExplainRenderOutput,
        text: fmt::Arguments<'_>,
    ) -> Result<(), SqlCompileError> {
        out.push(format_args!(
            "{pad}{}:{text}",
            self.display_id(fragment.id(), node.id)
        ))?;
        super::estimates::render_estimates(
            self.level,
            |key| self.node_annotation(fragment.id(), node.id, key),
            pad,
            out,
        )
    }
}

/// The relation a scan reads, without the alias the statement gave it.
///
/// The header prints the name as the statement wrote it, alias and all; the
/// line below names the relation itself, which is what a reader checks
/// against the catalog.
/// Whether this scan's shape admits min/max pruning.
///
/// Two things have to hold: the scan reads data, not a metadata relation --
/// a metadata relation's rows describe the table rather than being it -- and
/// every column it projects is one whose type a reader can state bounds for.
/// This is a property of the shape, not evidence that bounds exist.
fn scan_admits_min_max_stats(
    fragment: &Fragment,
    relation: &Relation,
    node: &PhysicalNode,
) -> bool {
    if !matches!(relation, Relation::Data(_)) {
        return false;
    }
    node.output.columns.iter().all(|value| {
        fragment
            .values()
            .get(value)
            .is_some_and(|definition| type_states_bounds(definition.ty.data_type()))
    })
}

/// Whether a reader can state a min and a max for this type.
fn type_states_bounds(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
            | DataType::Date32
            | DataType::Timestamp(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_)
    )
}

fn relation_table(relation: &str) -> &str {
    relation
        .split_once(" (alias=")
        .map_or(relation, |(table, _)| table)
}

impl TreeContext<'_> {
    fn distribution_label<'b>(
        &'b self,
        fragment: FragmentId,
        distribution: &'b Distribution,
    ) -> impl Display + 'b {
        text(move |f| match distribution {
            Distribution::Singleton | Distribution::Unconstrained => f.write_str("UNPARTITIONED"),
            Distribution::RoundRobin => f.write_str("RANDOM"),
            Distribution::Broadcast => f.write_str("BROADCAST"),
            Distribution::ConditionalKey { applies, keys, .. } => {
                write!(
                    f,
                    "CONDITIONAL_KEY (WHEN {} IS TRUE HASH (",
                    self.value_name(fragment, *applies)
                )?;
                joined(keys, ", ", |value, f| {
                    self.value_name(fragment, *value).fmt(f)
                })
                .fmt(f)?;
                f.write_str(") ELSE ROUND_ROBIN)")
            }
            Distribution::Hash { keys, .. } | Distribution::BucketShuffle { keys, .. } => {
                f.write_str(if matches!(distribution, Distribution::Hash { .. }) {
                    "HASH_PARTITIONED ("
                } else {
                    "BUCKET_SHUFFLE_HASH_PARTITIONED ("
                })?;
                joined(keys, ", ", |value, f| {
                    self.value_name(fragment, *value).fmt(f)
                })
                .fmt(f)?;
                f.write_str(")")
            }
        })
    }
}

/// One expression, written out the way the statement wrote it.
///
/// The contract dump names each expression and refers to it by that name;
/// here every operand is written where it stands, because an operator tree is
/// read top to bottom and nothing above defines what `e12` was.
struct ExprText<'a> {
    context: &'a TreeContext<'a>,
    fragment: &'a Fragment,
    unit: Option<&'a BoundExprSet>,
    expr: Option<ExprId>,
}

impl std::fmt::Display for ExprText<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.write(formatter, self.expr.ok_or(fmt::Error)?, false, false)
    }
}

impl ExprText<'_> {
    fn nested(&self, expr: ExprId) -> Self {
        Self {
            context: self.context,
            fragment: self.fragment,
            unit: self.unit,
            expr: Some(expr),
        }
    }

    #[recursive::recursive]
    fn write(
        &self,
        formatter: &mut std::fmt::Formatter<'_>,
        expr: ExprId,
        nested: bool,
        operator_operand: bool,
    ) -> std::fmt::Result {
        let node = self
            .unit
            .and_then(|unit| unit.definition(expr))
            .ok_or(fmt::Error)?;
        let inner = |expr: ExprId| NestedExprText {
            text: self.nested(expr),
            operator_operand: false,
        };
        let operand = |expr| NestedExprText {
            operator_operand: true,
            ..inner(expr)
        };
        let grouped = operator_operand && needs_operand_group(&node.kind);
        if grouped {
            formatter.write_str("(")?;
        }
        match &node.kind {
            ExprKind::Value(novarocks_expression_types::ValueAddress::Input(value)) => self
                .context
                .value_name(self.fragment.id(), *value)
                .fmt(formatter),
            ExprKind::Value(novarocks_expression_types::ValueAddress::Local(binder)) => {
                write!(formatter, "local{}", binder.get())
            }
            ExprKind::Let { value, body } => write!(
                formatter,
                "let(local{} = {}, {})",
                node.id.get(),
                inner(*value),
                inner(*body)
            ),
            ExprKind::Constant(reference) => match &self.context.diagnostic {
                Some(diagnostic) => {
                    diagnostic.plan_constant(self.context.plan, *reference, &node.ty, formatter)
                }
                None => write!(
                    formatter,
                    "constant-reference(pool={}, ordinal={})",
                    reference.pool.get(),
                    reference.ordinal
                ),
            },
            ExprKind::LambdaParameter { ordinal, .. } => write!(formatter, "arg{ordinal}"),
            ExprKind::Lambda { body, .. } => write!(formatter, "-> {}", inner(*body)),

            ExprKind::Conjunction { args } => {
                write_joined(formatter, args, " AND ", |arg| inner(*arg))
            }
            // An OR is parenthesized where something binding tighter is
            // reading it, and written plainly where it is the whole thing.
            ExprKind::Disjunction { args } => {
                if nested {
                    write!(formatter, "(")?;
                }
                write_joined(formatter, args, " OR ", |arg| inner(*arg))?;
                if nested {
                    write!(formatter, ")")?;
                }
                Ok(())
            }
            ExprKind::IsNull { expr, negated } => write!(
                formatter,
                "{} IS {}NULL",
                operand(*expr),
                if *negated { "NOT " } else { "" }
            ),
            ExprKind::Cast { expr, target, .. } => {
                write!(formatter, "CAST({} AS {target})", inner(*expr))
            }
            ExprKind::Case {
                operand,
                when_then,
                else_expr,
                ..
            } => {
                formatter.write_str("CASE")?;
                if let Some(operand) = operand {
                    write!(formatter, " {}", inner(*operand))?;
                }
                for (when, then) in when_then.iter() {
                    write!(formatter, " WHEN {} THEN {}", inner(*when), inner(*then))?;
                }
                if let Some(otherwise) = else_expr {
                    write!(formatter, " ELSE {}", inner(*otherwise))?;
                }
                formatter.write_str(" END")
            }
            ExprKind::FunctionCall { function, args } if is_negation(&function.function_id) => {
                let [operand] = args.as_ref() else {
                    return Err(fmt::Error);
                };
                let operand_kind = &self
                    .unit
                    .and_then(|unit| unit.definition(*operand))
                    .ok_or(fmt::Error)?
                    .kind;
                let position = match operand_kind {
                    ExprKind::Lambda { .. } => NegatedOperand::Grouped,
                    ExprKind::FunctionCall { function, .. }
                        if is_negation(&function.function_id) =>
                    {
                        NegatedOperand::Grouped
                    }
                    kind if needs_operand_group(kind) => NegatedOperand::Grouped,
                    ExprKind::Value(_) | ExprKind::Constant(_) => NegatedOperand::Leaf,
                    _ => NegatedOperand::Prefixed,
                };
                write_negation(formatter, position, |out| {
                    write!(out, "{}", inner(*operand))
                })
            }
            ExprKind::FunctionCall { function, args }
                if crate::common::negation::is_boolean_not(&function.function_id) =>
            {
                let [argument] = args.as_ref() else {
                    return Err(fmt::Error);
                };
                write!(formatter, "NOT ({})", inner(*argument))
            }
            ExprKind::FunctionCall { function, args }
                if novarocks_scalar_types::OperatorFunction::from_function_id(
                    &function.function_id,
                ) == Some(novarocks_scalar_types::OperatorFunction::Like) =>
            {
                match args.as_ref() {
                    [input, pattern] => {
                        write!(formatter, "{} LIKE {}", operand(*input), operand(*pattern))
                    }
                    [input, pattern, escape] => write!(
                        formatter,
                        "{} LIKE {} ESCAPE {}",
                        operand(*input),
                        operand(*pattern),
                        operand(*escape),
                    ),
                    _ => Err(fmt::Error),
                }
            }
            ExprKind::FunctionCall { function, args }
                if novarocks_scalar_types::OperatorFunction::from_function_id(
                    &function.function_id,
                ) == Some(novarocks_scalar_types::OperatorFunction::InList) =>
            {
                let Some((probe, candidates)) = args.split_first() else {
                    return Err(fmt::Error);
                };
                write!(formatter, "{} IN (", operand(*probe))?;
                write_joined(formatter, candidates, ", ", |candidate| inner(*candidate))?;
                write!(formatter, ")")
            }
            ExprKind::FunctionCall { function, args }
                if novarocks_scalar_types::OperatorFunction::from_function_id(
                    &function.function_id,
                )
                .is_some_and(|operator| operator.is_infix()) =>
            {
                let [left, right] = args.as_ref() else {
                    return Err(fmt::Error);
                };
                let operator = novarocks_scalar_types::OperatorFunction::from_function_id(
                    &function.function_id,
                )
                .ok_or(fmt::Error)?;
                write!(
                    formatter,
                    "{} {} {}",
                    operand(*left),
                    operator.sql(),
                    operand(*right)
                )
            }
            ExprKind::FunctionCall { function, args } => {
                write!(formatter, "{}(", function_text(&function.function_id))?;
                write_joined(formatter, args, ", ", |arg| inner(*arg))?;
                write!(formatter, ")")
            }
        }?;
        if grouped {
            formatter.write_str(")")?;
        }
        Ok(())
    }
}

fn needs_operand_group(kind: &ExprKind) -> bool {
    use novarocks_scalar_types::OperatorFunction;

    match kind {
        ExprKind::FunctionCall { function, .. } => {
            OperatorFunction::from_function_id(&function.function_id).is_some_and(|operator| {
                operator.arithmetic().is_some()
                    || operator.comparison().is_some()
                    || operator.is_null_safe_comparison()
            })
        }

        ExprKind::Conjunction { .. } | ExprKind::IsNull { .. } => true,
        // Disjunction already groups at non-root rendering depth.
        _ => false,
    }
}

/// One expression written inside another, where an OR needs parentheses.
struct NestedExprText<'a> {
    text: ExprText<'a>,
    operator_operand: bool,
}

impl std::fmt::Display for NestedExprText<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.text.write(
            formatter,
            self.text.expr.ok_or(fmt::Error)?,
            true,
            self.operator_operand,
        )
    }
}

fn write_joined<T, D: std::fmt::Display>(
    formatter: &mut std::fmt::Formatter<'_>,
    items: &[T],
    separator: &str,
    display: impl Fn(&T) -> D,
) -> std::fmt::Result {
    for (index, item) in items.iter().enumerate() {
        if index > 0 {
            formatter.write_str(separator)?;
        }
        display(item).fmt(formatter)?;
    }
    Ok(())
}

fn function_text(function: &novarocks_physical_plan::FunctionId) -> &str {
    // A function is registered as `builtin.scalar/coalesce/v1`; a statement
    // wrote the middle part and that is what names it here.
    let id = function.as_str();
    id.split('/').nth(1).unwrap_or(id)
}

fn sort_items_text<'a>(
    context: &'a TreeContext<'a>,
    fragment: &'a Fragment,
    node: NodeId,
    items: &'a [SortExpr],
) -> impl Display + 'a {
    sort_items_pair(context, fragment, node, items, &[])
}
fn sort_items_pair<'a>(
    context: &'a TreeContext<'a>,
    fragment: &'a Fragment,
    node: NodeId,
    first: &'a [SortExpr],
    second: &'a [SortExpr],
) -> impl Display + 'a {
    text(move |f| {
        for (index, item) in first.iter().chain(second).enumerate() {
            if index > 0 {
                f.write_str(", ")?;
            }
            write!(
                f,
                "{} {} NULLS {}",
                context.expr(fragment, node, item.expr),
                match item.direction {
                    novarocks_physical_plan::SortDirection::Ascending => "ASC",
                    novarocks_physical_plan::SortDirection::Descending => "DESC",
                },
                match item.null_ordering {
                    novarocks_physical_plan::NullOrdering::First => "FIRST",
                    novarocks_physical_plan::NullOrdering::Last => "LAST",
                }
            )?;
        }
        Ok(())
    })
}

impl TreeContext<'_> {
    fn expr<'a>(&'a self, fragment: &'a Fragment, node: NodeId, root: RootOrdinal) -> ExprText<'a> {
        let unit = fragment.unit(node);
        ExprText {
            context: self,
            fragment,
            unit,
            expr: unit
                .and_then(|unit| unit.root(root))
                .map(|root| root.definition),
        }
    }

    fn expressions<'a>(
        &'a self,
        fragment: &'a Fragment,
        node: NodeId,
        expressions: &'a [RootOrdinal],
        separator: &'static str,
    ) -> impl Display + 'a {
        joined(expressions, separator, move |expr, f| {
            self.expr(fragment, node, *expr).fmt(f)
        })
    }

    #[allow(clippy::too_many_lines)]
    fn render_node_lines(
        &self,
        fragment: &Fragment,
        node: &PhysicalNode,
        pad: Indent,
        out: &mut ExplainRenderOutput,
    ) -> Result<(), SqlCompileError> {
        use novarocks_physical_plan::NodeKind;

        // Every kind states its own line through here, before its details.
        let line = |out: &mut ExplainRenderOutput, text: fmt::Arguments<'_>| {
            self.node_line(fragment, node, pad, out, text)
        };
        match &node.kind {
            NodeKind::Scan {
                occurrence,
                relation: frozen,
                residuals,
                ..
            } => {
                let relation = self
                    .node_annotation(fragment.id(), node.id, "sql.relation")
                    .unwrap_or("relation");
                line(out, format_args!("SCAN {relation}"))?;
                out.push(format_args!(
                    "{pad}     TABLE: {}",
                    relation_table(relation)
                ))?;
                if let Some(samples) =
                    self.node_annotation(fragment.id(), node.id, "sql.split_samples")
                {
                    out.push(format_args!("{pad}     sample: {samples}"))?;
                }
                super::completed::render_connector_filter(
                    self.connector_filters,
                    *occurrence,
                    format_args!("{pad}     "),
                    out,
                )?;
                if let Some(mv) =
                    self.node_annotation(fragment.id(), node.id, "sql.mv_rewritten_from")
                {
                    out.push(format_args!("{pad}     rewritten with mv: {mv}"))?;
                }
                if let Some(provenance) =
                    self.node_annotation(fragment.id(), node.id, "sql.mv_rewrite_provenance")
                {
                    out.push(format_args!(
                        "{pad}     mv rewrite provenance: {provenance}"
                    ))?;
                }
                if self.detailed() && !node.output.columns.is_empty() {
                    let columns = joined(&node.output.columns, ", ", |value, f| {
                        self.value_name(fragment.id(), *value).column().fmt(f)
                    });
                    out.push(format_args!("{pad}     columns: {columns}"))?;
                }
                // Whether this scan's shape admits min/max pruning at all:
                // it reads data rather than metadata, and every column it
                // projects is one a reader can state bounds for. It says
                // nothing about whether bounds have been collected.
                if self.verbose() && scan_admits_min_max_stats(fragment, frozen, node) {
                    out.push(format_args!("{pad}     min-max stats"))?;
                }
                if !residuals.is_empty() {
                    out.push(format_args!(
                        "{pad}     predicates: {}",
                        self.expressions(fragment, node.id, residuals, " AND ")
                    ))?;
                }
            }
            NodeKind::Filter { predicates } => {
                line(out, format_args!("FILTER"))?;
                out.push(format_args!(
                    "{pad}  predicate: {}",
                    self.expressions(fragment, node.id, predicates, " AND ")
                ))?;
            }
            NodeKind::Project { expressions } => {
                let items = joined(expressions, ", ", |(expression, value), f| {
                    let expression = self.expr(fragment, node.id, *expression);
                    let name = self.value_name(fragment.id(), *value);
                    ProjectExpressionDisplay { expression, name }.fmt(f)
                });
                line(out, format_args!("PROJECT [{items}]"))?;
            }
            NodeKind::Aggregate {
                group_by,
                calls,
                grouping,
                ..
            } => {
                let groups = text(|f| {
                    if !group_by.is_empty() {
                        write!(
                            f,
                            ", group by: [{}]",
                            joined(group_by, ", ", |(expression, _), f| self
                                .expr(fragment, node.id, *expression)
                                .fmt(f))
                        )?;
                    }
                    Ok(())
                });
                line(
                    out,
                    format_args!(
                        "HASH AGGREGATE ({}{groups})",
                        super::completed::aggregate_phase_label(calls, *grouping)
                    ),
                )?;
                if !calls.is_empty() {
                    let aggregates = joined(calls, ", ", |call, f| {
                        if !call.binding.phase.consumes_logical_arguments() {
                            return self.value_name(fragment.id(), call.output).fmt(f);
                        }
                        write!(
                            f,
                            "{}({}{})",
                            function_text(&call.binding.function.function_id),
                            if call.distinct { "DISTINCT " } else { "" },
                            self.expressions(fragment, node.id, &call.arguments, ", ")
                        )?;
                        if let Some(predicate) = call.filter_root {
                            write!(
                                f,
                                " FILTER (WHERE {})",
                                self.expr(fragment, node.id, predicate)
                            )?;
                        }
                        Ok(())
                    });
                    out.push(format_args!("{pad}  aggregations: {aggregates}"))?;
                }
            }
            NodeKind::HashJoin {
                kind,
                condition,
                distribution,
                ..
            } => {
                let keys = condition.keys();
                let residual = condition.residual();
                let equalities = joined(keys, ", ", |key, f| {
                    write!(
                        f,
                        "{} {} {}",
                        self.expr(fragment, node.id, key.left),
                        if key.null_safe { "<=>" } else { "=" },
                        self.expr(fragment, node.id, key.right)
                    )
                });
                line(
                    out,
                    format_args!(
                        "HASH JOIN ({}, {}, eq: [{}])",
                        join_distribution_text(*distribution),
                        join_kind_text(*kind, condition.is_null_aware()),
                        equalities
                    ),
                )?;
                if let Some(residual) = residual {
                    out.push(format_args!(
                        "{pad}  other: {}",
                        self.expr(fragment, node.id, *residual)
                    ))?;
                }
                if let novarocks_physical_plan::HashJoinCondition::NullAwareEqual {
                    member_relation,
                    ..
                } = condition
                {
                    out.push(format_args!("{pad}  membership: {member_relation:?}"))?;
                }
                if let Some(scope) = condition.scope_keys() {
                    let equalities = joined(scope, ", ", |key, f| {
                        write!(
                            f,
                            "{} {} {}",
                            self.expr(fragment, node.id, key.left),
                            if key.null_safe { "<=>" } else { "=" },
                            self.expr(fragment, node.id, key.right)
                        )
                    });
                    out.push(format_args!("{pad}  scope: [{equalities}]"))?;
                }
            }
            NodeKind::NestLoopJoin {
                kind,
                member,
                predicate,
                ..
            } => {
                line(
                    out,
                    format_args!(
                        "NEST LOOP JOIN ({})",
                        join_kind_text(*kind, member.is_some())
                    ),
                )?;
                if let Some(member) = member {
                    out.push(format_args!(
                        "{pad}  membership: {:?}({}, {})",
                        member.member_relation,
                        self.expr(fragment, node.id, member.probe),
                        self.expr(fragment, node.id, member.build)
                    ))?;
                }
                if let Some(predicate) = predicate {
                    out.push(format_args!(
                        "{pad}  on: {}",
                        self.expr(fragment, node.id, *predicate)
                    ))?;
                }
            }
            NodeKind::Sort { order_by, mode } => {
                let partitions = match mode {
                    novarocks_physical_plan::SortMode::Global
                    | novarocks_physical_plan::SortMode::Lanes => &[][..],
                    novarocks_physical_plan::SortMode::Analytic { partition_by, .. }
                    | novarocks_physical_plan::SortMode::PartitionTopN { partition_by, .. } => {
                        partition_by.as_ref()
                    }
                };
                let suffix = text(|f| {
                    if *mode == novarocks_physical_plan::SortMode::Lanes {
                        f.write_str(" scope=Lane")?;
                    }
                    if let novarocks_physical_plan::SortMode::Analytic { known_prefix, .. } = mode {
                        write!(
                            f,
                            " mode={} prefix={known_prefix}",
                            if *known_prefix > 0 {
                                "Incremental"
                            } else {
                                "Full"
                            }
                        )?;
                    }
                    if let novarocks_physical_plan::SortMode::PartitionTopN {
                        limit, kind, ..
                    } = mode
                    {
                        write!(
                            f,
                            " partition_limit={limit} topn_type={}",
                            partition_topn_text(*kind)
                        )?;
                    }
                    Ok(())
                });
                line(
                    out,
                    format_args!(
                        "SORT BY [{}]{suffix}",
                        sort_items_pair(self, fragment, node.id, partitions, order_by)
                    ),
                )?;
            }
            NodeKind::TopN {
                order_by,
                limit,
                offset,
                phase,
                reduction,
            } => {
                let ties = match reduction {
                    novarocks_physical_plan::TopNReduction::RowsWithTies => ", with ties",
                    _ => "",
                };
                let label = match phase {
                    novarocks_physical_plan::TopNPhase::Partial => "LOCAL TOP-N",
                    _ => "TOP-N",
                };
                // Both bounds, always: a top-N that skips nothing says so
                // rather than leaving a reader to infer it.
                line(
                    out,
                    format_args!(
                        "{label} (limit={limit}, offset={offset}{ties}) [{}]",
                        sort_items_text(self, fragment, node.id, order_by)
                    ),
                )?;
            }
            NodeKind::Limit {
                limit,
                offset,
                phase,
            } => {
                let label = match phase {
                    novarocks_physical_plan::LimitPhase::Partial { .. } => "LOCAL LIMIT",
                    _ => "LIMIT",
                };
                let parts = text(|f| {
                    if let Some(limit) = limit {
                        write!(f, "limit={limit}")?;
                    }
                    if *offset > 0
                        || matches!(phase, novarocks_physical_plan::LimitPhase::OrderedFinal)
                    {
                        if limit.is_some() {
                            f.write_str(", ")?;
                        }
                        write!(f, "offset={offset}")?;
                    }
                    Ok(())
                });
                line(out, format_args!("{label} ({parts})"))?;
            }
            NodeKind::LocalExchange(action) => {
                line(
                    out,
                    format_args!(
                        "LOCAL EXCHANGE {}",
                        super::completed::ExchangeDisplay(action)
                    ),
                )?;
            }
            NodeKind::Window(spec)
            | NodeKind::RowNumber(novarocks_physical_plan::RowNumberSpec {
                window: spec, ..
            }) => {
                let functions = joined(&spec.calls, "; ", |call, f| {
                    write!(
                        f,
                        "{}({}",
                        function_text(&call.binding.function_id),
                        if call.distinct { "DISTINCT " } else { "" }
                    )?;
                    joined(&call.arguments, ", ", |root, f| {
                        NestedExprText {
                            text: self.expr(fragment, node.id, *root),
                            operator_operand: false,
                        }
                        .fmt(f)
                    })
                    .fmt(f)?;
                    f.write_str(")")
                });
                let label = if matches!(node.kind, NodeKind::RowNumber(_)) {
                    "ROW NUMBER"
                } else {
                    "WINDOW"
                };
                line(out, format_args!("{label} [{functions}]"))?;
                if let Some(layout) =
                    self.node_annotation(fragment.id(), node.id, super::completed::WINDOW_INPUT_KEY)
                {
                    out.push(format_args!("{pad}  {layout}"))?;
                }
                if !spec.partition_by.is_empty() {
                    out.push(format_args!(
                        "{pad}  partition by: [{}]",
                        sort_items_text(self, fragment, node.id, &spec.partition_by)
                    ))?;
                }
                if !spec.order_by.is_empty() {
                    out.push(format_args!(
                        "{pad}  order by: [{}]",
                        sort_items_text(self, fragment, node.id, &spec.order_by)
                    ))?;
                }
            }
            NodeKind::RowPattern(spec) => {
                let pattern = super::row_pattern::pattern_text(&spec.pattern, &spec.labels);
                line(out, format_args!("ROW PATTERN {pattern}"))?;
                if let Some(layout) =
                    self.node_annotation(fragment.id(), node.id, super::completed::WINDOW_INPUT_KEY)
                {
                    out.push(format_args!("{pad}  {layout}"))?;
                }
                let name = |value: &ValueId| self.value_name(fragment.id(), *value);
                if !spec.partition_by.is_empty() {
                    let keys = joined(&spec.partition_by, ", ", |key, f| name(key).fmt(f));
                    out.push(format_args!("{pad}  partition by: [{keys}]"))?;
                }
                if !spec.order_by.is_empty() {
                    let keys = joined(&spec.order_by, ", ", |key, f| {
                        write!(
                            f,
                            "{} {} NULLS {}",
                            name(&key.value),
                            super::completed::sort_direction(key.direction),
                            super::completed::null_ordering(key.null_ordering)
                        )
                    });
                    out.push(format_args!("{pad}  order by: [{keys}]"))?;
                }
                let sections = [
                    ("rows", &spec.rows),
                    ("reads", &spec.reads),
                    ("measures", &spec.measures),
                ];
                for (label, reads) in sections {
                    if !reads.is_empty() {
                        let reads = joined(reads, ", ", |read, f| {
                            let input = read.source.input();
                            let source = super::row_pattern::ReadText(
                                read,
                                &spec.labels,
                                input.as_ref().map(name),
                            );
                            write!(f, "{source} AS {}", name(&read.output))
                        });
                        out.push(format_args!("{pad}  {label}: [{reads}]"))?;
                    }
                }
                if !spec.calls.is_empty() {
                    let calls = spec.calls.iter().zip(&spec.folds).collect::<Vec<_>>();
                    let calls = joined(&calls, ", ", |(call, fold), f| {
                        let arguments = self.expressions(fragment, node.id, &call.arguments, ", ");
                        let name = function_text(&call.binding.function.function_id);
                        let text = format!("{name}({arguments})");
                        let text = super::row_pattern::FoldText(fold, &spec.labels, text);
                        write!(
                            f,
                            "{text} AS {}",
                            self.value_name(fragment.id(), call.output)
                        )
                    });
                    out.push(format_args!("{pad}  aggregates: [{calls}]"))?;
                }
                let skip = super::row_pattern::skip_text(&spec.skip, &spec.labels);
                let output = super::row_pattern::output_text(spec.output);
                out.push(format_args!("{pad}  {output} {skip}"))?;
                let conditions = joined(&spec.definitions, ", ", |(label, condition), f| {
                    let condition = self.expr(fragment, node.id, *condition);
                    write!(f, "{} AS {condition}", spec.labels[label.index()])
                });
                out.push(format_args!("{pad}  define: [{conditions}]"))?;
            }
            NodeKind::SetOp { kind, .. } => {
                line(
                    out,
                    format_args!(
                        "{}",
                        match kind {
                            novarocks_physical_plan::SetOperationKind::UnionAll => "UNION ALL",
                            novarocks_physical_plan::SetOperationKind::Intersect => "INTERSECT",
                            novarocks_physical_plan::SetOperationKind::IntersectAll =>
                                "INTERSECT ALL",
                            novarocks_physical_plan::SetOperationKind::Except => "EXCEPT",
                            novarocks_physical_plan::SetOperationKind::ExceptAll => "EXCEPT ALL",
                        }
                    ),
                )?;
            }
            NodeKind::SystemRelation { data, .. } => {
                let relation = self
                    .node_annotation(fragment.id(), node.id, "sql.relation")
                    .unwrap_or("system relation");
                line(out, format_args!("SYSTEM RELATION {relation}"))?;
                for (key, label) in [
                    ("sql.system.required_columns", "required columns"),
                    ("sql.system.key_constraint", "key constraint"),
                ] {
                    if let Some(value) = self.node_annotation(fragment.id(), node.id, key) {
                        out.push(format_args!("{pad}  {label}: {value}"))?;
                    }
                }
                match data {
                    novarocks_physical_plan::SystemRelationData::Deferred => {
                        out.push(format_args!("{pad}     data deferred"))?
                    }
                    novarocks_physical_plan::SystemRelationData::Batches { batches, .. } => out
                        .push(format_args!(
                            "{pad}     snapshot batches: {}",
                            batches.len()
                        ))?,
                }
            }
            NodeKind::Values { rows } => {
                line(out, format_args!("VALUES ({} rows)", rows.len()))?;
            }
            NodeKind::Repeat { grouping_sets, .. } => {
                line(
                    out,
                    format_args!("REPEAT ({} grouping sets)", grouping_sets.len()),
                )?;
            }

            NodeKind::GenerateSeries { start, stop, step } => {
                let step = text(|f| match step {
                    None => f.write_str("1"),
                    Some(expression) => self.expr(fragment, node.id, *expression).fmt(f),
                });
                line(
                    out,
                    format_args!(
                        "GENERATE_SERIES({}, {}, {step})",
                        self.expr(fragment, node.id, *start),
                        self.expr(fragment, node.id, *stop)
                    ),
                )?;
            }
            NodeKind::TableFunction {
                function,
                left_outer,
                outputs,
                ..
            } => {
                let position = match outputs.last() {
                    Some(novarocks_physical_plan::TableFunctionOutput::Ordinality(_)) => {
                        " WITH ORDINALITY"
                    }
                    _ => "",
                };
                line(
                    out,
                    format_args!(
                        "TABLE_FUNCTION [{} {}{position}]",
                        if *left_outer { "LEFT" } else { "CROSS" },
                        Uppercase(function_text(&function.function_id))
                    ),
                )?;
                if self.verbose() {
                    out.push(format_args!(
                        "{pad}     outputs: [{}]",
                        super::completed::format_table_function_outputs(outputs)
                    ))?;
                }
            }
            NodeKind::AssertOneRow(_) => {
                line(out, format_args!("ASSERT ONE ROW"))?;
            }
            NodeKind::WriteLayoutKey { .. } => {
                line(out, format_args!("WRITE_LAYOUT_KEY"))?;
            }
            NodeKind::PersistentGroupingHash { algorithm, .. } => {
                line(
                    out,
                    format_args!("PERSISTENT_GROUPING_HASH({})", algorithm.stable_name()),
                )?;
            }
            NodeKind::ContentApply(spec) => {
                line(
                    out,
                    format_args!(
                        "CONTENT_APPLY(content={}, route-keys={})",
                        spec.weighted_content.len(),
                        spec.route_keys.len(),
                    ),
                )?;
            }
            NodeKind::PositionShard(spec) => {
                line(
                    out,
                    format_args!("POSITION_SHARD_AGGREGATION(routes={})", spec.inputs.len(),),
                )?;
            }
            NodeKind::ChangeEventExpand { events, .. } => {
                line(
                    out,
                    format_args!("CHANGE_EVENT_EXPAND(events={})", events.len()),
                )?;
            }
            NodeKind::ExchangeSource { edge, .. } => {
                let merge = self
                    .plan
                    .edges()
                    .get(edge)
                    .and_then(|edge| edge.merge_keys.as_ref());
                let label = self.plan.edges().get(edge).map_or("EXCHANGE", |edge| {
                    match edge.partitioning.destination {
                        Distribution::Hash { .. } | Distribution::BucketShuffle { .. } => {
                            "HASH EXCHANGE"
                        }
                        Distribution::ConditionalKey { .. } => "CONDITIONAL KEY EXCHANGE",
                        Distribution::Broadcast => "BROADCAST EXCHANGE",
                        Distribution::RoundRobin => "RANDOM EXCHANGE",
                        Distribution::Singleton | Distribution::Unconstrained
                            if merge.is_some() =>
                        {
                            "MERGING-EXCHANGE"
                        }
                        Distribution::Singleton | Distribution::Unconstrained => "GATHER",
                    }
                });
                if let Some(keys) = merge {
                    let order = text(|f| {
                        for (i, key) in keys.destination.iter().enumerate() {
                            if i != 0 {
                                f.write_str(", ")?;
                            }
                            write!(
                                f,
                                "{} {} NULLS {}",
                                self.value_name(fragment.id(), key.value).column(),
                                super::completed::sort_direction(key.direction),
                                super::completed::null_ordering(key.null_ordering)
                            )?;
                        }
                        Ok(())
                    });
                    line(out, format_args!("{label} [{order}]"))?;
                } else {
                    line(out, format_args!("{label}"))?;
                }
            }
            NodeKind::TableWriter { .. } => {
                line(out, format_args!("TABLE WRITER"))?;
            }
            NodeKind::TableFinish(spec) => {
                line(out, format_args!("TABLE FINISH"))?;
                out.push(format_args!(
                    "{pad}  count mode: {}",
                    super::completed::finish_count_mode_name(spec.count_mode)
                ))?;
            }
        }
        Ok(())
    }
}

/// When a consumer starts reading through a filter.
fn activation_text(
    activation: &novarocks_physical_plan::RuntimeFilterConsumerActivation,
) -> impl Display + '_ {
    use novarocks_physical_plan::{LateApplyGranularity, RuntimeFilterConsumerActivation};
    text(move |f| match activation {
        RuntimeFilterConsumerActivation::BlockingSnapshot => f.write_str("BlockingSnapshot"),
        RuntimeFilterConsumerActivation::NonBlockingLive { late_apply }
        | RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete { late_apply } => {
            let granularity = match late_apply {
                LateApplyGranularity::Row => "Row",
                LateApplyGranularity::Batch => "Batch",
                LateApplyGranularity::RowGroup => "RowGroup",
                LateApplyGranularity::Split => "Split",
                LateApplyGranularity::File => "File",
            };
            write!(f, "NonBlockingLive({granularity})")
        }
    })
}

fn join_kind_text(kind: novarocks_physical_plan::JoinKind, membership: bool) -> &'static str {
    use novarocks_physical_plan::JoinKind;
    match kind {
        JoinKind::Inner => "INNER",
        JoinKind::LeftOuter => "LEFT OUTER",
        JoinKind::RightOuter => "RIGHT OUTER",
        JoinKind::FullOuter => "FULL OUTER",
        JoinKind::LeftSemi => "LEFT SEMI",
        JoinKind::RightSemi => "RIGHT SEMI",
        JoinKind::LeftAnti => "LEFT ANTI",
        JoinKind::RightAnti => "RIGHT ANTI",
        JoinKind::LeftMark if membership => "NULL AWARE LEFT MARK",
        JoinKind::LeftMark => "LEFT MARK",
        JoinKind::NullAwareLeftAnti => "NULL AWARE LEFT ANTI",
        JoinKind::Cross => "CROSS",
    }
}

fn join_distribution_text(distribution: novarocks_physical_plan::JoinDistribution) -> &'static str {
    use novarocks_physical_plan::JoinDistribution;
    match distribution {
        JoinDistribution::BroadcastBuild => "BROADCAST",
        JoinDistribution::Partitioned => "PARTITIONED",
        JoinDistribution::Colocated => "COLOCATE",
        JoinDistribution::Singleton => "SINGLETON",
    }
}

fn partition_topn_text(kind: novarocks_physical_plan::PartitionTopNType) -> &'static str {
    use novarocks_physical_plan::PartitionTopNType;
    match kind {
        PartitionTopNType::RowNumber => "ROW_NUMBER",
        PartitionTopNType::Rank => "RANK",
        PartitionTopNType::DenseRank => "DENSE_RANK",
    }
}

#[cfg(test)]
mod tests;

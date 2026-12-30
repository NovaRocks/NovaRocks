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

//! Select local window inputs on the winner. The descending requests do not
//! reorder calls. Only properties of the actual child can eliminate work.

use std::num::NonZeroU64;

use novarocks_physical_plan::{PipelineDopDomain, PipelineWidth};
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};

use super::{
    PhysicalPlanKind as Kind, PhysicalPlanNode, PhysicalPlanStats, PlanSetOpKind,
    PlannerCostEstimate,
};
use crate::analysis::{ExprKind, OutputColumn, SortItem, TypedExpr};
use crate::column_id::ColumnId;
use crate::compiler::SqlCompileError;
use crate::optimizer::statistics::{KnownCosts, finite_non_negative_dimension};
use crate::planner::optimizer_bridge::property::typed_expr_to_column_id as column;
use crate::planner::payload::{PlanProjectNode, PlanSortNode, PlanWindowNode, WindowExpr};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum LocalExchange {
    Gather,
    HashToLanes(Vec<ColumnId>),
}

#[derive(Clone, Debug)]
pub(crate) struct LocalSort {
    pub sort: PlanSortNode,
    pub known_prefix: u32,
    pub cost: PlannerCostEstimate,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RowNumberPlan {
    pub limit: Option<NonZeroU64>,
}

#[derive(Clone, Debug)]
pub(crate) struct LocalWindowPlan {
    pub width: PipelineWidth,
    pub effective_keys: Vec<ColumnId>,
    /// Empty only when the consumer receives one real stream.
    pub hash_keys: Vec<ColumnId>,
    pub exchange: Option<LocalExchange>,
    pub exchange_cost: Option<PlannerCostEstimate>,
    pub sort: Option<LocalSort>,
    pub row_number: Option<RowNumberPlan>,
    /// Actual order at the consumer, including a stronger shared suffix.
    #[cfg(test)]
    pub ordering: Vec<SortItem>,
    pub known_prefix: u32,
}

/// Run once after materialization and statement-specific rewrites, before
/// runtime filter placement and fragment slicing.
pub(crate) fn plan_local_windows(
    root: &mut PhysicalPlanNode,
    requested: u32,
    domain: PipelineDopDomain,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    let (width, _) = domain.freeze_width(requested)?;
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    visit(root, width, &mut Vec::new(), &mut work)?;
    work.finish()?;
    Ok(())
}

#[derive(Default)]
struct Streams {
    // An instance can run several producers. Only a final limit needs
    // both facts to keep its input order across possible remote slicing.
    singleton_instance: bool,
    single: bool,
    hash: Vec<ColumnId>,
    ordering: Vec<SortItem>,
}

impl Streams {
    fn singleton(ordering: Vec<SortItem>) -> Self {
        Self {
            singleton_instance: true,
            single: true,
            hash: Vec::new(),
            ordering,
        }
    }

    fn colocate(
        &mut self,
        width: PipelineWidth,
        keys: &[ColumnId],
        above: &[Request],
    ) -> Option<LocalExchange> {
        let exchange = if width == PipelineWidth::One || keys.is_empty() {
            if self.single {
                None
            } else {
                self.single = true;
                self.hash.clear();
                self.ordering.clear();
                Some(LocalExchange::Gather)
            }
        } else if !self.hash.is_empty() && self.hash.iter().all(|key| keys.contains(key)) {
            None
        } else {
            let hash = common_keys(keys, above);
            if !self.single {
                self.ordering.clear();
            }
            self.single = false;
            self.hash.clone_from(&hash);
            Some(LocalExchange::HashToLanes(hash))
        };
        // An empty effective key set required a single instance in the search.
        self.singleton_instance |= keys.is_empty();
        exchange
    }

    fn remap(&mut self, outputs: &[OutputColumn], project: Option<&PlanProjectNode>) {
        let find = |input: ColumnId| {
            let id = if let Some(project) = project {
                project
                    .items
                    .iter()
                    .filter(|item| column(&item.expr) == Some(input))
                    .map(|item| item.output_column_id)
                    .min_by_key(|&id| (id != input, id))?
            } else {
                input
            };
            outputs.iter().find(|output| output.column_id == id)
        };
        self.hash = self
            .hash
            .iter()
            .map(|key| find(*key).map(|output| output.column_id))
            .collect::<Option<Vec<_>>>()
            .unwrap_or_default();
        self.ordering = self
            .ordering
            .iter()
            .map_while(|item| {
                let output = find(column(&item.expr)?)?;
                if output.value_type != item.expr.value_type {
                    return None;
                }
                Some(SortItem {
                    expr: TypedExpr {
                        kind: ExprKind::ColumnRef {
                            column_id: output.column_id,
                            qualifier: None,
                            column: output.name.clone(),
                        },
                        value_type: output.value_type.clone(),
                    },
                    asc: item.asc,
                    nulls_first: item.nulls_first,
                })
            })
            .collect();
    }
}

/// Requirements above the current operator, nearest last. Keep each group
/// separate: a later incompatible group must not erase an earlier intersection.
struct Request {
    keys: Vec<ColumnId>,
    ordinary: Option<OrdinaryOrder>,
    row_number: Option<RowNumberPlan>,
}

struct OrdinaryOrder {
    layer: ColumnId,
    partition: Vec<TypedExpr>,
    order: Vec<SortItem>,
}

impl Request {
    fn new(window: &PlanWindowNode, call: &WindowExpr, ranked: bool) -> Self {
        let ordinary = window
            .planning
            .layer
            .filter(|_| !ranked && !window.planning.unordered_row_number)
            .map(|layer| OrdinaryOrder {
                layer,
                partition: call.partition_by.clone(),
                order: call.order_by.clone(),
            });
        Self {
            keys: window.planning.effective_keys.clone(),
            row_number: window
                .planning
                .unordered_row_number
                .then_some(RowNumberPlan {
                    limit: window.planning.row_number_limit,
                }),
            ordinary,
        }
    }

    fn through_project(&self, project: &PlanProjectNode) -> Self {
        let source = |id| {
            project
                .items
                .iter()
                .find(|item| item.output_column_id == id)
                .and_then(|item| column(&item.expr))
        };
        Self {
            keys: self.keys.iter().filter_map(|&id| source(id)).collect(),
            row_number: self.row_number,
            // Sharing an extended order is limited to keys already available
            // in this SELECT. A new computed value cannot be pulled below it.
            ordinary: self.ordinary.as_ref().and_then(|order| {
                let direct = |expr: &TypedExpr| {
                    let id = column(expr)?;
                    let item = project
                        .items
                        .iter()
                        .find(|item| item.output_column_id == id)?;
                    column(&item.expr)?;
                    (item.expr.value_type == expr.value_type).then(|| item.expr.clone())
                };
                Some(OrdinaryOrder {
                    layer: order.layer,
                    partition: order.partition.iter().map(direct).collect::<Option<_>>()?,
                    order: order
                        .order
                        .iter()
                        .map(|key| {
                            Some(SortItem {
                                expr: direct(&key.expr)?,
                                asc: key.asc,
                                nulls_first: key.nulls_first,
                            })
                        })
                        .collect::<Option<_>>()?,
                })
            }),
        }
    }
}

#[recursive::recursive]
fn visit(
    node: &mut PhysicalPlanNode,
    width: PipelineWidth,
    above: &mut Vec<Request>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Streams, SqlCompileError> {
    work.step()?;
    if let Kind::Window(window) = &mut node.kind {
        let [child] = node.children.as_mut_slice() else {
            return Err("Window requires one input".into());
        };
        let Some(call) = window.window_exprs.first() else {
            return Err("Window requires a call".into());
        };
        // PartitionTopN remains a blocking, exact operation. Move it inside
        // the action so that the local exchange precedes candidate selection.
        let ranking = take_analytic_sort(child)?;
        let request = Request::new(window, call, ranking.is_some());
        above.push(request);
        let mut streams = visit(child, width, above, work)?;
        let current = above.pop().expect("pushed window request");
        let plan = select(
            &call.partition_by,
            &call.order_by,
            ranking,
            &current,
            above,
            &mut streams,
            child,
            width,
        )?;
        window.local = Some(Box::new(plan));
        streams.remap(&node.output_columns, None);
        return Ok(streams);
    }
    if let Kind::RowPattern(pattern) = &mut node.kind {
        let [child] = node.children.as_mut_slice() else {
            return Err("A row pattern requires one input".into());
        };
        above.push(Request {
            keys: pattern.effective_keys.clone(),
            ordinary: None,
            row_number: None,
        });
        let mut streams = visit(child, width, above, work)?;
        let current = above.pop().expect("pushed pattern request");
        let spec = &pattern.spec;
        let plan = select(
            &spec.partition_by,
            &spec.order_by,
            None,
            &current,
            above,
            &mut streams,
            child,
            width,
        )?;
        pattern.local = Some(Box::new(plan));
        streams.remap(&node.output_columns, None);
        // The operator does not claim an output order.
        streams.ordering.clear();
        return Ok(streams);
    }
    if let [child] = node.children.as_mut_slice() {
        match &node.kind {
            Kind::Project(project) => {
                let mut requests = above.iter().map(|r| r.through_project(project)).collect();
                let mut streams = visit(child, width, &mut requests, work)?;
                streams.remap(&node.output_columns, Some(project));
                return Ok(streams);
            }
            Kind::Filter(_) | Kind::TableFunction(_) | Kind::PersistentGroupingHash(_) => {
                let mut streams = visit(child, width, above, work)?;
                streams.remap(&node.output_columns, None);
                return Ok(streams);
            }
            Kind::Limit(_) => {
                // A final limit may insert a remote gather during slicing.
                // Only a local, already-single ordered result survives it.
                let streams = visit(child, width, &mut Vec::new(), work)?;
                return Ok(Streams::singleton(
                    if streams.single && streams.singleton_instance {
                        streams.ordering
                    } else {
                        Vec::new()
                    },
                ));
            }
            _ => {}
        }
    }
    if let Kind::CTEAnchor(_) = &node.kind
        && let [producer, body] = node.children.as_mut_slice()
    {
        visit(producer, width, &mut Vec::new(), work)?;
        return visit(body, width, above, work);
    }
    // Exchanges (including fused CTE consumers), aggregates, joins and set
    // mixtures do not expose the senders' local routing or order.
    for child in &mut node.children {
        visit(child, width, &mut Vec::new(), work)?;
    }
    Ok(match &node.kind {
        Kind::Sort(sort) if sort.analytic_partition_by.is_empty() => {
            Streams::singleton(sort.items.clone())
        }
        Kind::TopN(top) if top.phase == super::TopNPhase::Final => {
            Streams::singleton(top.items.clone())
        }
        Kind::Redistribute(exchange) => Streams {
            singleton_instance: exchange.mode == super::RedistributeMode::Gather,
            single: width == PipelineWidth::One,
            ..Default::default()
        },
        // GenerateSeries is a leaf. Local compilation supplies only its
        // one-row parameter Values, never a parallel relation.
        Kind::Values(_) | Kind::GenerateSeries(_) | Kind::SystemTable(_) => {
            Streams::singleton(Vec::new())
        }
        Kind::SetOp(set) if set.kind == PlanSetOpKind::UnionAll => Streams {
            single: true,
            ..Default::default()
        },
        // These sources and exchanges use the Task DOP. The aggregate
        // and join builders either preserve this bound or gather further.
        // None of their private buckets are a reusable window layout.
        Kind::Scan(_)
        | Kind::TopN(_)
        | Kind::CTEConsume(_)
        | Kind::HashAggregate(_)
        | Kind::HashJoin(_)
        | Kind::NestLoopJoin(_)
        | Kind::AssertOneRow(_)
        | Kind::SetOp(_)
        | Kind::Repeat(_)
        | Kind::ChangeEventExpand(_) => Streams {
            single: width == PipelineWidth::One,
            ..Default::default()
        },
        _ => Streams::default(),
    })
}

fn take_analytic_sort(node: &mut PhysicalPlanNode) -> Result<Option<LocalSort>, SqlCompileError> {
    if !matches!(&node.kind, Kind::Sort(sort) if sort.for_window) {
        return Ok(None);
    }
    if node.children.len() != 1 {
        return Err("Analytic sort requires one input".into());
    }
    let input = node.children.remove(0);
    let old = std::mem::replace(node, input);
    let Kind::Sort(sort) = old.kind else {
        unreachable!()
    };
    if sort.partition_limit.is_none() && sort.topn_type.is_none() {
        return Ok(None);
    }
    Ok(Some(LocalSort {
        sort,
        known_prefix: 0,
        cost: old
            .stats
            .cost_estimate
            .unwrap_or_else(|| local_sort_cost(&node.stats, &[])),
    }))
}

fn select(
    partition_by: &[TypedExpr],
    order_by: &[SortItem],
    ranking: Option<LocalSort>,
    current: &Request,
    above: &[Request],
    streams: &mut Streams,
    child: &PhysicalPlanNode,
    width: PipelineWidth,
) -> Result<LocalWindowPlan, SqlCompileError> {
    let keys = &current.keys;
    let exchange = streams.colocate(width, keys, above);
    let exchange_cost = exchange
        .as_ref()
        .map(|action| local_exchange_cost(&child.stats, action));
    let row_number = current.row_number;
    let mut known_prefix = 0;
    let sort = if let Some(ranking) = ranking {
        streams.ordering.clone_from(&ranking.sort.items);
        Some(ranking)
    } else if row_number.is_some() {
        None
    } else {
        let (mut items, prefix) = fit_order(partition_by, order_by, streams);
        known_prefix = u32::try_from(prefix).map_err(|_| "Window sort prefix exceeds u32")?;
        if prefix == items.len() {
            None
        } else {
            // A longer O is useful only if these bound columns can be
            // read here. Neither the frame nor the call's own O changes.
            if let Some(order) = &current.ordinary {
                let extension = shared_suffix(order, above, &child.output_columns);
                items.extend_from_slice(extension);
            }
            streams.ordering.clone_from(&items);
            Some(LocalSort {
                cost: local_sort_cost(&child.stats, &items[..prefix]),
                known_prefix,
                sort: PlanSortNode {
                    for_window: true,
                    items,
                    analytic_partition_by: partition_by.to_vec(),
                    output_columns: child.output_columns.clone(),
                    offset: None,
                    partition_limit: None,
                    topn_type: None,
                },
            })
        }
    };
    Ok(LocalWindowPlan {
        width,
        effective_keys: keys.clone(),
        hash_keys: streams.hash.clone(),
        exchange,
        exchange_cost,
        sort,
        row_number,
        #[cfg(test)]
        ordering: streams.ordering.clone(),
        known_prefix,
    })
}

fn common_keys(current: &[ColumnId], above: &[Request]) -> Vec<ColumnId> {
    let mut keys = current.to_vec();
    for request in above.iter().rev() {
        if !keys.iter().any(|key| request.keys.contains(key)) {
            break;
        }
        keys.retain(|key| request.keys.contains(key));
    }
    keys
}

fn same_value(left: &TypedExpr, right: &TypedExpr) -> bool {
    left.value_type == right.value_type && column(left).is_some_and(|id| Some(id) == column(right))
}

fn same_order(left: &SortItem, right: &SortItem) -> bool {
    left.asc == right.asc
        && left.nulls_first == right.nulls_first
        && same_value(&left.expr, &right.expr)
}

/// Preserve an existing permutation (including duplicates) and its real
/// directions. Only a completely new order leads with H. An H alone never
/// proves that any value is contiguous.
fn fit_order(
    partition: &[TypedExpr],
    order: &[SortItem],
    streams: &Streams,
) -> (Vec<SortItem>, usize) {
    let mut remaining = partition.to_vec();
    let mut items = Vec::with_capacity(partition.len() + order.len());
    for item in &streams.ordering {
        let Some(index) = remaining.iter().position(|key| same_value(key, &item.expr)) else {
            break;
        };
        remaining.remove(index);
        items.push(item.clone());
    }
    let mut prefix = items.len();
    if remaining.is_empty() {
        prefix += order
            .iter()
            .zip(&streams.ordering[prefix..])
            .take_while(|(required, actual)| same_order(required, actual))
            .count();
    }
    let ascending = |expr| SortItem {
        expr,
        asc: true,
        nulls_first: true,
    };
    if prefix == 0 {
        for &key in &streams.hash {
            if let Some(index) = remaining.iter().position(|expr| column(expr) == Some(key)) {
                items.push(ascending(remaining.remove(index)));
            }
        }
    }
    items.extend(remaining.into_iter().map(ascending));
    items.extend_from_slice(order);
    (items, prefix)
}

fn shared_suffix<'a>(
    current: &OrdinaryOrder,
    above: &'a [Request],
    outputs: &[OutputColumn],
) -> &'a [SortItem] {
    let mut extra: &[SortItem] = &[];
    for next in above.iter().rev() {
        let Some(order) = &next.ordinary else { break };
        if order.layer != current.layer
            || order.partition.len() != current.partition.len()
            || !order
                .partition
                .iter()
                .zip(&current.partition)
                .all(|(a, b)| same_value(a, b))
            || order.order.len() <= current.order.len() + extra.len()
            || !order
                .order
                .iter()
                .zip(current.order.iter().chain(extra))
                .all(|(a, b)| same_order(a, b))
        {
            break;
        }
        let suffix = &order.order[current.order.len()..];
        if !suffix.iter().all(|item| {
            outputs.iter().any(|output| {
                column(&item.expr) == Some(output.column_id)
                    && output.value_type == item.expr.value_type
            })
        }) {
            break;
        }
        extra = suffix;
    }
    extra
}

fn local_cost(cpu: Option<f64>, memory: Option<f64>) -> PlannerCostEstimate {
    // EXPLAIN consults each known bit before exposing the numeric slot.
    PlannerCostEstimate {
        cpu_cost: cpu.map_or(0.0, finite_non_negative_dimension),
        memory_cost: memory.map_or(0.0, finite_non_negative_dimension),
        network_cost: 0.0,
        known: KnownCosts {
            cpu: cpu.is_some(),
            memory: memory.is_some(),
            network: true,
        },
    }
}

fn local_exchange_cost(input: &PhysicalPlanStats, action: &LocalExchange) -> PlannerCostEstimate {
    let hashes = match action {
        LocalExchange::Gather => 0,
        LocalExchange::HashToLanes(keys) => keys.len(),
    };
    // One local movement of the payload plus one hash per row and key.
    local_cost(
        input
            .output_size_bytes
            .map(|bytes| bytes + input.output_row_count * hashes as f64),
        input.output_size_bytes,
    )
}

fn local_sort_cost(input: &PhysicalPlanStats, prefix: &[SortItem]) -> PlannerCostEstimate {
    let rows = input.output_row_count.max(1.0);
    // The largest known prefix NDV is a lower bound on distinct tuples;
    // never multiply possibly correlated columns. Without evidence charge
    // the full range, as for an ordinary sort.
    let groups = prefix
        .iter()
        .filter_map(|item| input.column_statistics.get(&column(&item.expr)?)?.ndv)
        .fold(1.0_f64, f64::max)
        .min(rows);
    let range = rows / groups;
    local_cost(
        input.rows_known.then(|| rows * range.log2().max(1.0)),
        input.output_size_bytes.map(|bytes| bytes / groups),
    )
}

#[cfg(test)]
mod tests;
